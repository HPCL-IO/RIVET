use bytes::{Bytes, BytesMut};
use rivet_kv::{
    kernel::{Item, Operation, Value},
    rvt2::{self, Command, Request},
};
use std::{
    env,
    io::{self, Read, Write},
    net::TcpStream,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Protocol {
    Resp,
    V1,
    V2,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Work {
    Get,
    Put,
}

struct Dataset {
    keys: Vec<Bytes>,
    values: [Vec<Bytes>; 3],
}

impl Dataset {
    fn new(count: usize, size: usize) -> Self {
        let keys = (0..count)
            .map(|i| Bytes::from(format!("bench:{i:08x}")))
            .collect();
        let values = std::array::from_fn(|generation| {
            (0..count)
                .map(|key| {
                    let mut value: Vec<u8> = (0..size)
                        .map(|i| (key ^ i.wrapping_mul(31)) as u8)
                        .collect();
                    value[..8].copy_from_slice(&(key as u64).to_le_bytes());
                    value[8] = generation as u8;
                    value.into()
                })
                .collect()
        });
        Self { keys, values }
    }
}

struct Batch {
    id: u64,
    first: usize,
    generation: usize,
    request: Vec<u8>,
    legacy_reply: Vec<u8>,
}

fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

fn batches(
    p: Protocol,
    work: Work,
    depth: usize,
    generations: &[usize],
    data: &Dataset,
) -> io::Result<Vec<Batch>> {
    let mut batches = Vec::new();
    for &generation in generations {
        for first in (0..data.keys.len()).step_by(depth) {
            let id = 1 + (generation * data.keys.len() + first) as u64;
            let mut request = Vec::new();
            let mut legacy_reply = Vec::new();
            let mut items = Vec::new();
            for index in first..first + depth {
                let key = &data.keys[index];
                let value = &data.values[generation][index];
                let opcode: &[u8] = if work == Work::Put { b"SET" } else { b"GET" };
                match p {
                    Protocol::V2 => {
                        let op = if work == Work::Put {
                            Operation::Put(value.clone())
                        } else {
                            Operation::Get
                        };
                        items.push(Item {
                            key: key.clone(),
                            expected: None,
                            op,
                        });
                    }
                    Protocol::Resp => {
                        let args = [opcode, key.as_ref(), value.as_ref()];
                        let argc = if work == Work::Put { 3 } else { 2 };
                        write!(request, "*{argc}\r\n")?;
                        for arg in &args[..argc] {
                            write!(request, "${}\r\n", arg.len())?;
                            request.extend_from_slice(arg);
                            request.extend_from_slice(b"\r\n");
                        }
                        if work == Work::Put {
                            legacy_reply.extend_from_slice(b"+OK\r\n");
                        } else {
                            write!(legacy_reply, "${}\r\n", value.len())?;
                            legacy_reply.extend_from_slice(value);
                            legacy_reply.extend_from_slice(b"\r\n");
                        }
                    }
                    Protocol::V1 => {
                        let args = [key.as_ref(), value.as_ref()];
                        let (op, argc) = if work == Work::Put { (3, 2) } else { (2, 1) };
                        request.extend_from_slice(&[op, 0, argc as u8]);
                        for arg in &args[..argc] {
                            request.extend_from_slice(&(arg.len() as u32).to_be_bytes());
                            request.extend_from_slice(arg);
                        }
                        if work == Work::Put {
                            legacy_reply.extend_from_slice(b"\x01\0\0\0\x02OK");
                        } else {
                            legacy_reply.push(4);
                            legacy_reply.extend_from_slice(&(value.len() as u32).to_be_bytes());
                            legacy_reply.extend_from_slice(value);
                        }
                    }
                }
            }
            if p == Protocol::V2 {
                let command = Command::Batch {
                    epoch: Bytes::new(),
                    items,
                };
                rvt2::encode_request(
                    &Request {
                        id,
                        database: 0,
                        command,
                    },
                    &mut request,
                )?;
            }
            batches.push(Batch {
                id,
                first,
                generation,
                request,
                legacy_reply,
            });
        }
    }
    Ok(batches)
}

struct Verifier {
    epoch: Option<Bytes>,
    revisions: Vec<u64>,
}

impl Verifier {
    fn check(
        &mut self,
        raw: &[u8],
        batch: &Batch,
        work: Work,
        depth: usize,
        data: &Dataset,
    ) -> io::Result<()> {
        if !batch.legacy_reply.is_empty() {
            return if raw == batch.legacy_reply {
                Ok(())
            } else {
                Err(invalid("legacy reply mismatch"))
            };
        }
        let mut bytes = BytesMut::from(raw);
        let response =
            rvt2::decode_response(&mut bytes)?.ok_or_else(|| invalid("incomplete RVT/2 reply"))?;
        if !bytes.is_empty() || response.id != batch.id || response.epoch.is_empty() {
            return Err(invalid("unexpected RVT/2 frame, request ID or epoch"));
        }
        if let Some(epoch) = &self.epoch {
            if epoch != &response.epoch {
                return Err(invalid("server epoch changed during the sample"));
            }
        } else {
            self.epoch = Some(response.epoch);
        }
        let outcomes = response
            .result
            .map_err(|e| invalid(format!("RVT/2 batch failed: {e:?}")))?;
        if outcomes.len() != depth {
            return Err(invalid("RVT/2 returned the wrong operation count"));
        }
        for (offset, outcome) in outcomes.iter().enumerate() {
            let key = batch.first + offset;
            let revision = &mut self.revisions[key];
            match (&outcome.value, work) {
                (Value::Written, Work::Put) if outcome.revision > *revision => {
                    *revision = outcome.revision
                }
                (Value::Bytes(value), Work::Get)
                    if value == &data.values[batch.generation][key]
                        && outcome.revision == *revision => {}
                _ => return Err(invalid(format!("wrong value or revision for key {key}"))),
            }
        }
        Ok(())
    }
}

fn exchange(socket: &mut TcpStream, batch: &Batch) -> io::Result<Vec<u8>> {
    socket.write_all(&batch.request)?;
    if !batch.legacy_reply.is_empty() {
        let mut raw = vec![0; batch.legacy_reply.len()];
        socket.read_exact(&mut raw)?;
        return Ok(raw);
    }
    let mut head = [0; 4];
    socket.read_exact(&mut head)?;
    let len = u32::from_be_bytes(head) as usize;
    if !(16..=16 * 1024 * 1024).contains(&len) {
        return Err(invalid("invalid RVT/2 frame length"));
    }
    let mut raw = vec![0; len];
    raw[..4].copy_from_slice(&head);
    socket.read_exact(&mut raw[4..])?;
    Ok(raw)
}

fn untimed(
    socket: &mut TcpStream,
    frames: &[Batch],
    count: usize,
    work: Work,
    depth: usize,
    data: &Dataset,
    verifier: &mut Verifier,
) -> io::Result<usize> {
    let mut reply_len = 0;
    for batch in frames.iter().cycle().take(count / depth) {
        let raw = exchange(socket, batch)?;
        verifier.check(&raw, batch, work, depth, data)?;
        if reply_len != 0 && raw.len() != reply_len {
            return Err(invalid(
                "fixed-size workload returned variable frame lengths",
            ));
        }
        reply_len = raw.len();
    }
    Ok(reply_len)
}

fn ticks(pid: u32) -> io::Result<[u64; 2]> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields = stat
        .rsplit_once(')')
        .ok_or_else(|| invalid("invalid process stat"))?
        .1;
    let mut values = fields.split_whitespace().skip(11);
    let mut next = || {
        values
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| invalid("missing CPU ticks"))
    };
    Ok([next()?, next()?])
}

fn number(s: &str) -> io::Result<usize> {
    s.parse()
        .map_err(|_| invalid("expected a nonnegative integer"))
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [
        protocol,
        addr,
        work,
        depth,
        keys,
        size,
        warmup,
        count,
        server_pid,
    ] = args.as_slice()
    else {
        return Err(invalid(
            "usage: protocol_compare resp|rvt1|rvt2 ADDRESS get|set DEPTH KEYS VALUE_BYTES WARMUP_OPS MEASURED_OPS LINUX_SERVER_PID",
        ));
    };
    let protocol = match protocol.as_str() {
        "resp" => Protocol::Resp,
        "rvt1" => Protocol::V1,
        "rvt2" => Protocol::V2,
        _ => return Err(invalid("unknown protocol")),
    };
    let work = match work.as_str() {
        "get" => Work::Get,
        "set" => Work::Put,
        _ => return Err(invalid("unknown operation")),
    };
    let (depth, keys, size, warmup, count) = (
        number(depth)?,
        number(keys)?,
        number(size)?,
        number(warmup)?,
        number(count)?,
    );
    let server_pid = server_pid
        .parse()
        .map_err(|_| invalid("invalid server PID"))?;
    if depth == 0
        || depth > 64
        || keys == 0
        || keys > 65536
        || !(9..=4096).contains(&size)
        || !keys.is_multiple_of(depth)
        || warmup < keys
        || !warmup.is_multiple_of(keys)
        || count < keys
        || !count.is_multiple_of(keys)
    {
        return Err(invalid(
            "use complete passes over the keys at a supported depth and size",
        ));
    }
    let data = Dataset::new(keys, size);
    let initial = batches(protocol, Work::Put, depth, &[2], &data)?;
    let generations: &[usize] = if work == Work::Put { &[0, 1] } else { &[2] };
    let frames = batches(protocol, work, depth, generations, &data)?;
    let mut socket = TcpStream::connect(addr)?;
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(Duration::from_secs(10)))?;
    socket.set_write_timeout(Some(Duration::from_secs(10)))?;
    match protocol {
        Protocol::Resp => {}
        Protocol::V1 => socket.write_all(b"RVT\x01")?,
        Protocol::V2 => socket.write_all(rvt2::MAGIC)?,
    }
    let mut verifier = Verifier {
        epoch: None,
        revisions: vec![0; keys],
    };
    untimed(
        &mut socket,
        &initial,
        keys,
        Work::Put,
        depth,
        &data,
        &mut verifier,
    )?;
    let reply_len = untimed(
        &mut socket,
        &frames,
        warmup,
        work,
        depth,
        &data,
        &mut verifier,
    )?;
    if work == Work::Put {
        untimed(
            &mut socket,
            &initial,
            keys,
            Work::Put,
            depth,
            &data,
            &mut verifier,
        )?;
    }
    let batches_count = count / depth;
    let capture_size = reply_len
        .checked_mul(batches_count)
        .filter(|n| *n <= 512 * 1024 * 1024)
        .ok_or_else(|| invalid("reply capture exceeds 512 MiB"))?;
    let mut replies = vec![0xa5; capture_size];
    let mut samples = vec![0u64; batches_count];
    let before_server = ticks(server_pid)?;
    let before_client = ticks(std::process::id())?;
    let start = Instant::now();
    for ((batch, reply), time) in frames
        .iter()
        .cycle()
        .zip(replies.chunks_exact_mut(reply_len))
        .zip(&mut samples)
    {
        let begin = Instant::now();
        socket.write_all(&batch.request)?;
        socket.read_exact(reply)?;
        *time = begin.elapsed().as_nanos() as u64;
    }
    let elapsed = start.elapsed();
    let after_client = ticks(std::process::id())?;
    let after_server = ticks(server_pid)?;
    for (batch, reply) in frames.iter().cycle().zip(replies.chunks_exact(reply_len)) {
        verifier.check(reply, batch, work, depth, &data)?;
    }
    let last_generation = if work == Work::Put {
        (count / keys - 1) % 2
    } else {
        2
    };
    let readback = batches(protocol, Work::Get, depth, &[last_generation], &data)?;
    untimed(
        &mut socket,
        &readback,
        keys,
        Work::Get,
        depth,
        &data,
        &mut verifier,
    )?;
    let request_bytes: usize = frames
        .iter()
        .cycle()
        .take(batches_count)
        .map(|b| b.request.len())
        .sum();
    samples.sort_unstable();
    let percentile = |q: usize| samples[(samples.len() * q).div_ceil(100) - 1];
    let cpu = |a: [u64; 2], b: [u64; 2]| [b[0] - a[0], b[1] - a[1]];
    println!(
        concat!(
            "{{\"verified_ops\":{},\"verified_final_keys\":{},\"batches\":{},\"elapsed_ns\":{},",
            "\"throughput_ops_s\":{:.3},\"p50_batch_ns\":{},\"p99_batch_ns\":{},",
            "\"sent_bytes\":{},\"received_bytes\":{},\"server_cpu_ticks\":{:?},\"client_cpu_ticks\":{:?}}}"
        ),
        count,
        keys,
        batches_count,
        elapsed.as_nanos(),
        count as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(99),
        request_bytes,
        capture_size,
        cpu(before_server, after_server),
        cpu(before_client, after_client)
    );
    Ok(())
}
