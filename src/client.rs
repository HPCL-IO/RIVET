use crate::protocol::{self, Op, Reply};
use bytes::{BufMut, Bytes};
use std::{
    io::{self, BufRead, BufReader, Read, Write},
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
    let fixed = u8::try_from(op as u16).ok();
    let head_len = if fixed.is_some() {
        3
    } else {
        7 + op.name().len()
    };
    let size = args
        .iter()
        .try_fold(head_len, |n, b| n.checked_add(4)?.checked_add(b.len()))
        .filter(|n| *n <= protocol::MAX_FRAME)
        .ok_or_else(|| invalid("request too large"))?;
    out.reserve(size);
    out.push(fixed.unwrap_or(0));
    out.put_u16((args.len() + usize::from(fixed.is_none())) as u16);
    if fixed.is_none() {
        out.put_u32(op.name().len() as u32);
        out.extend_from_slice(op.name().as_bytes());
    }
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
fn text_reply(tag: u8, text: String) -> Reply {
    if tag == 1 {
        Reply::Status(text)
    } else {
        Reply::Error(text)
    }
}
fn decode(r: &mut BufReader<impl Read>, depth: usize, limit: &mut usize) -> io::Result<Reply> {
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
            if let Some(bytes) = r.buffer().get(..len) {
                let reply = if n == 4 {
                    Reply::Bulk(Bytes::copy_from_slice(bytes))
                } else {
                    text_reply(n, String::from_utf8_lossy(bytes).into_owned())
                };
                r.consume(len);
                return Ok(reply);
            }
            let mut bytes = Vec::with_capacity(len);
            bytes.extend_from_slice(r.buffer());
            r.consume(bytes.len());
            let from = bytes.len();
            bytes.resize(len, 0);
            if len >= 32768 {
                r.get_mut().read_exact(&mut bytes[from..])?;
            } else {
                r.read_exact(&mut bytes[from..])?;
            }
            Ok(if n == 4 {
                Reply::Bulk(Bytes::from(bytes))
            } else {
                let text = String::from_utf8(bytes)
                    .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned());
                text_reply(n, text)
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
                let mut pairs = Vec::with_capacity(len.min(32));
                for _ in 0..len {
                    pairs.push((decode(r, depth + 1, limit)?, decode(r, depth + 1, limit)?));
                }
                return Ok(Reply::Map(pairs));
            }
            let mut vals = Vec::with_capacity(len.min(32));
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
pub struct NativeClient<S = TcpStream> {
    io: BufReader<S>,
    scratch: Vec<u8>,
}
impl NativeClient {
    pub fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let socket = TcpStream::connect(addr)?;
        socket.set_nodelay(true)?;
        Self::open(socket)
    }
    pub fn set_timeout(&self, t: Option<Duration>) -> io::Result<()> {
        self.io.get_ref().set_read_timeout(t)?;
        self.io.get_ref().set_write_timeout(t)
    }
}

/// Connects a TCP socket configured for server authentication and optional mutual TLS.
/// The caller chooses the application protocol before writing its first bytes.
pub fn tls_stream(
    addr: impl ToSocketAddrs,
    server_name: &str,
    ca: &std::path::Path,
    identity: Option<&crate::tls::Identity>,
) -> io::Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    use crate::tls::{certificates, private_key, roots};
    use rustls::{
        ClientConfig, ClientConnection, StreamOwned, crypto::aws_lc_rs, pki_types::ServerName,
    };
    use std::{fs, sync::Arc};
    use zeroize::Zeroizing;

    let builder = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots(&fs::read(ca)?)?);
    let config = if let Some(identity) = identity {
        let key = Zeroizing::new(fs::read(&identity.private_key)?);
        builder
            .with_client_auth_cert(
                certificates(&fs::read(&identity.certificate)?)?,
                private_key(&key)?,
            )
            .map_err(io::Error::other)?
    } else {
        builder.with_no_client_auth()
    };
    let name = ServerName::try_from(server_name.to_owned()).map_err(io::Error::other)?;
    let connection = ClientConnection::new(Arc::new(config), name).map_err(io::Error::other)?;
    let socket = TcpStream::connect(addr)?;
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    socket.set_write_timeout(Some(Duration::from_secs(5)))?;
    Ok(StreamOwned::new(connection, socket))
}

impl NativeClient<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    pub fn connect_tls(
        addr: impl ToSocketAddrs,
        server_name: &str,
        ca: &std::path::Path,
        identity: Option<&crate::tls::Identity>,
    ) -> io::Result<Self> {
        let socket = tls_stream(addr, server_name, ca, identity)?;
        let client = Self::open(socket)?;
        client.set_timeout(None)?;
        Ok(client)
    }

    pub fn set_timeout(&self, t: Option<Duration>) -> io::Result<()> {
        let socket = self.io.get_ref().get_ref();
        socket.set_read_timeout(t)?;
        socket.set_write_timeout(t)
    }
}

impl<S: Read + Write> NativeClient<S> {
    fn open(mut socket: S) -> io::Result<Self> {
        socket.write_all(protocol::MAGIC)?;
        socket.flush()?;
        Ok(Self {
            io: BufReader::with_capacity(32768, socket),
            scratch: Vec::with_capacity(8192),
        })
    }
    pub fn receive(&mut self) -> io::Result<Reply> {
        decode(&mut self.io, 0, &mut (64 * 1024 * 1024))
    }
    pub fn send(&mut self, op: Op, args: &[&[u8]]) -> io::Result<()> {
        self.scratch.clear();
        encode_request(op, args, &mut self.scratch)?;
        self.io.get_mut().write_all(&self.scratch)?;
        self.io.get_mut().flush()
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
        self.io.get_mut().flush()?;
        let mut replies = Vec::with_capacity(commands.len().min(1024));
        for _ in commands {
            replies.push(self.receive()?);
        }
        Ok(replies)
    }
}

#[cfg(test)]
mod tests;
