#[cfg(feature = "client")]
fn main() -> std::io::Result<()> {
    use rivet_kv::{
        client::encode_request,
        protocol::{self, Op},
    };
    use std::{
        env,
        io::{Read, Write},
        net::TcpStream,
        time::{Duration, Instant},
    };
    let mut args = env::args().skip(1);
    let redis = args.next().unwrap_or_else(|| "127.0.0.1:6379".into());
    let native = args.next().unwrap_or_else(|| "127.0.0.1:6380".into());
    let keys: Vec<_> = (0..1024).map(|i| format!("rivet:wirebench:{i}")).collect();
    let value = [0x5a; 64];
    fn resp(op: Op, args: &[&[u8]], out: &mut Vec<u8>) {
        write!(out, "*{}\r\n", args.len() + 1).unwrap();
        for a in std::iter::once(op.name().as_bytes()).chain(args.iter().copied()) {
            write!(out, "${}\r\n", a.len()).unwrap();
            out.extend_from_slice(a);
            out.extend_from_slice(b"\r\n");
        }
    }
    let run = |binary: bool, op: Op, depth: usize, n: usize| -> std::io::Result<(f64, f64)> {
        let mut sock = TcpStream::connect(if binary { &native } else { &redis })?;
        sock.set_nodelay(true)?;
        sock.set_read_timeout(Some(Duration::from_secs(5)))?;
        if binary {
            sock.write_all(protocol::MAGIC)?;
        }
        let mut batches = Vec::new();
        for chunk in keys.chunks(depth) {
            let mut frame = Vec::new();
            for key in chunk {
                let args = &[key.as_bytes(), value.as_slice()];
                let args = if op == Op::Get { &args[..1] } else { &args[..] };
                if binary {
                    encode_request(op, args, &mut frame)?;
                } else {
                    resp(op, args, &mut frame);
                }
            }
            batches.push(frame);
        }
        let mut one = Vec::new();
        match (binary, op) {
            (true, Op::Get) => {
                one.extend_from_slice(&[4, 0, 0, 0, 64]);
                one.extend_from_slice(&value);
            }
            (false, Op::Get) => {
                one.extend_from_slice(b"$64\r\n");
                one.extend_from_slice(&value);
                one.extend_from_slice(b"\r\n");
            }
            (true, _) => one.extend_from_slice(b"\x01\0\0\0\x02OK"),
            _ => one.extend_from_slice(b"+OK\r\n"),
        }
        let expected = one.repeat(depth);
        let mut answer = vec![0; expected.len()];
        let mut samples = Vec::new();
        let start = Instant::now();
        for i in 0..n / depth {
            let tick = Instant::now();
            sock.write_all(&batches[i % batches.len()])?;
            sock.read_exact(&mut answer)?;
            samples.push(tick.elapsed());
            if answer != expected {
                return Err(std::io::Error::other("unexpected reply"));
            }
        }
        let rate = n as f64 / start.elapsed().as_secs_f64();
        samples.sort_unstable();
        let p99 = samples[(samples.len() - 1) * 99 / 100].as_secs_f64() * 1e6;
        Ok((rate, p99))
    };
    run(false, Op::Set, 64, 1024)?;
    println!("operation,depth,protocol,median_ops_s,median_p99_batch_us");
    for op in [Op::Set, Op::Get] {
        for depth in [1, 64] {
            let n = if depth == 1 { 4096 } else { 131072 };
            let mut samples = [Vec::new(), Vec::new()];
            for pass in 0..5 {
                for idx in 0..2 {
                    let native = (pass + idx) % 2 == 1;
                    samples[native as usize].push(run(native, op, depth, n)?);
                }
            }
            for (i, group) in samples.iter().enumerate() {
                let mut rates: Vec<_> = group.iter().map(|s| s.0).collect();
                rates.sort_by(f64::total_cmp);
                let mut tails: Vec<_> = group.iter().map(|s| s.1).collect();
                tails.sort_by(f64::total_cmp);
                println!(
                    "{},{},{},{:.0},{:.1}",
                    op.name(),
                    depth,
                    if i == 1 { "RVT/1" } else { "RESP2" },
                    rates[2],
                    tails[2]
                );
            }
        }
    }
    Ok(())
}
#[cfg(not(feature = "client"))]
fn main() {
    eprintln!("enable --features client");
    std::process::exit(1)
}
