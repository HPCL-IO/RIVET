use crate::protocol::{self, Op, Reply};
use bytes::{BufMut, Bytes};
use std::{
    io::{self, BufReader, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

fn invalid(s: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
pub fn encode_request(op: Op, args: &[&[u8]], out: &mut Vec<u8>) -> io::Result<()> {
    if op == Op::Unknown || args.len() > protocol::MAX_ARGS {
        return Err(invalid("invalid opcode or argument count"));
    }
    let size = args
        .iter()
        .try_fold(3usize, |n, b| n.checked_add(4)?.checked_add(b.len()))
        .filter(|n| *n <= protocol::MAX_FRAME)
        .ok_or_else(|| invalid("request too large"))?;
    out.reserve(size);
    out.push(op as u8);
    out.put_u16(args.len() as u16);
    for arg in args {
        out.put_u32(arg.len() as u32);
        out.extend_from_slice(arg);
    }
    Ok(())
}
fn length(r: &mut impl Read) -> io::Result<usize> {
    let mut b = [0; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_be_bytes(b) as usize)
}
fn decode(r: &mut impl Read, depth: usize, limit: &mut usize) -> io::Result<Reply> {
    if depth > 32 || *limit == 0 {
        return Err(invalid("reply limit exceeded"));
    }
    *limit -= 1;
    let mut tag = [0];
    r.read_exact(&mut tag)?;
    match tag[0] {
        0 => Ok(Reply::Null),
        n @ (1 | 2 | 4) => {
            let len = length(r)?;
            *limit = limit
                .checked_sub(len)
                .ok_or_else(|| invalid("reply too large"))?;
            let mut b = vec![0; len];
            r.read_exact(&mut b)?;
            Ok(if n == 4 {
                Reply::Bulk(Bytes::from(b))
            } else {
                let s = String::from_utf8_lossy(&b).into_owned();
                if n == 1 {
                    Reply::Status(s)
                } else {
                    Reply::Error(s)
                }
            })
        }
        3 => {
            let mut b = [0; 8];
            r.read_exact(&mut b)?;
            Ok(Reply::Int(i64::from_be_bytes(b)))
        }
        n @ 5..=8 => {
            let len = length(r)?;
            if len > *limit || len > 1_048_576 {
                return Err(invalid("too many reply items"));
            }
            if n == 6 {
                let mut pairs = Vec::new();
                for _ in 0..len {
                    pairs.push((decode(r, depth + 1, limit)?, decode(r, depth + 1, limit)?));
                }
                return Ok(Reply::Map(pairs));
            }
            let mut vals = Vec::new();
            for _ in 0..len {
                vals.push(decode(r, depth + 1, limit)?);
            }
            Ok(match n {
                5 => Reply::Array(vals),
                7 => Reply::Set(vals),
                _ => Reply::Push(vals),
            })
        }
        _ => Err(invalid("invalid reply tag")),
    }
}
pub struct NativeClient {
    io: BufReader<TcpStream>,
    scratch: Vec<u8>,
}
impl NativeClient {
    pub fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let mut socket = TcpStream::connect(addr)?;
        socket.set_nodelay(true)?;
        socket.write_all(protocol::MAGIC)?;
        Ok(Self {
            io: BufReader::with_capacity(32768, socket),
            scratch: Vec::with_capacity(8192),
        })
    }
    pub fn set_timeout(&self, t: Option<Duration>) -> io::Result<()> {
        self.io.get_ref().set_read_timeout(t)?;
        self.io.get_ref().set_write_timeout(t)
    }
    pub fn receive(&mut self) -> io::Result<Reply> {
        decode(&mut self.io, 0, &mut (64 * 1024 * 1024))
    }
    pub fn send(&mut self, op: Op, args: &[&[u8]]) -> io::Result<()> {
        self.scratch.clear();
        encode_request(op, args, &mut self.scratch)?;
        self.io.get_mut().write_all(&self.scratch)
    }
    pub fn call(&mut self, op: Op, args: &[&[u8]]) -> io::Result<Reply> {
        self.send(op, args)?;
        self.receive()
    }
    pub fn pipeline(&mut self, commands: &[(Op, &[&[u8]])]) -> io::Result<Vec<Reply>> {
        self.scratch.clear();
        for (op, args) in commands {
            if matches!(
                op,
                Op::Subscribe | Op::Unsubscribe | Op::Psubscribe | Op::Punsubscribe | Op::Quit
            ) {
                return Err(invalid(
                    "use a dedicated connection for subscriptions or QUIT",
                ));
            }
            encode_request(*op, args, &mut self.scratch)?;
            if self.scratch.len() > protocol::MAX_FRAME {
                return Err(invalid("batch too large"));
            }
        }
        self.io.get_mut().write_all(&self.scratch)?;
        (0..commands.len()).map(|_| self.receive()).collect()
    }
}
