use crate::tls::{certificates, roots};
use bytes::Bytes;
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    sync::Arc,
    time::Duration,
};

trait Stream: Read + Write {}
impl<S: Read + Write> Stream for S {}

pub(super) struct Peer(BufReader<Box<dyn Stream>>);

pub(super) enum Value {
    Bytes(Bytes),
    Status(Vec<u8>),
    Number(i64),
    Array(Vec<Value>),
    Null,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid replication response")
}

impl Value {
    pub(super) fn bytes(&self) -> io::Result<&Bytes> {
        match self {
            Self::Bytes(b) => Ok(b),
            _ => Err(invalid()),
        }
    }
    pub(super) fn number(&self) -> io::Result<u64> {
        match self {
            Self::Number(n) => u64::try_from(*n).map_err(io::Error::other),
            _ => Err(invalid()),
        }
    }
}

fn line(reader: &mut impl BufRead) -> io::Result<Vec<u8>> {
    let mut data = Vec::new();
    reader.take(4096).read_until(b'\n', &mut data)?;
    if !data.ends_with(b"\r\n") {
        return Err(invalid());
    }
    data.truncate(data.len() - 2);
    Ok(data)
}

fn number(reader: &mut impl BufRead) -> io::Result<i64> {
    std::str::from_utf8(&line(reader)?)
        .map_err(io::Error::other)?
        .parse()
        .map_err(io::Error::other)
}

fn parse(reader: &mut impl BufRead, depth: u8) -> io::Result<Value> {
    let mut tag = [0];
    reader.read_exact(&mut tag)?;
    match tag[0] {
        b'-' => {
            let reason = line(reader)?;
            let unknown = reason.to_ascii_lowercase();
            if unknown.starts_with(b"err unknown command 'rvrepl'")
                || unknown.starts_with(b"err unknown command 'psync'")
            {
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "primary does not implement requested replication protocol",
                ))
            } else {
                Err(io::Error::other("primary rejected replication request"))
            }
        }
        b'+' => Ok(Value::Status(line(reader)?)),
        b':' => Ok(Value::Number(number(reader)?)),
        b'$' => {
            let len = number(reader)?;
            if len == -1 {
                return Ok(Value::Null);
            }
            if !(0..=1024 * 1024).contains(&len) {
                return Err(invalid());
            }
            let mut data = vec![0; len as usize];
            reader.read_exact(&mut data)?;
            let mut end = [0; 2];
            reader.read_exact(&mut end)?;
            if &end != b"\r\n" {
                return Err(invalid());
            }
            Ok(Value::Bytes(data.into()))
        }
        b'*' if depth < 2 => {
            let count = number(reader)?;
            if !(0..=64).contains(&count) {
                return Err(invalid());
            }
            (0..count)
                .map(|_| parse(reader, depth + 1))
                .collect::<io::Result<Vec<_>>>()
                .map(Value::Array)
        }
        _ => Err(invalid()),
    }
}

impl Peer {
    pub(super) fn connect(
        host: &str,
        port: u16,
        cfg: &super::ReplicaConfig,
        key_pass: Option<&[u8]>,
    ) -> io::Result<Self> {
        let mut failure = io::Error::other("primary address unavailable");
        let mut connected = None;
        for addr in (host, port).to_socket_addrs()? {
            match TcpStream::connect_timeout(&addr, Duration::from_secs(2)) {
                Ok(s) => {
                    connected = Some(s);
                    break;
                }
                Err(e) => failure = e,
            }
        }
        let socket = connected.ok_or(failure)?;
        socket.set_read_timeout(Some(Duration::from_secs(4)))?;
        socket.set_write_timeout(Some(Duration::from_secs(4)))?;
        socket.set_nodelay(true)?;
        let stream: Box<dyn Stream> = if let Some(ca) = &cfg.tls_ca {
            let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_root_certificates(roots(&fs::read(ca)?)?);
            let config = if let Some(identity) = &cfg.identity {
                builder
                    .with_client_auth_cert(
                        certificates(&fs::read(&identity.certificate)?)?,
                        crate::tls::load_key(&identity.private_key, key_pass)?,
                    )
                    .map_err(io::Error::other)?
            } else {
                builder.with_no_client_auth()
            };
            let name = cfg
                .tls_name
                .as_deref()
                .unwrap_or(host)
                .to_owned()
                .try_into()
                .map_err(io::Error::other)?;
            let tls =
                rustls::ClientConnection::new(Arc::new(config), name).map_err(io::Error::other)?;
            Box::new(rustls::StreamOwned::new(tls, socket))
        } else {
            Box::new(socket)
        };
        let mut peer = Self(BufReader::new(stream));
        if let Some(password) = &cfg.password {
            let mut args: Vec<&[u8]> = vec![b"AUTH"];
            if let Some(user) = &cfg.username {
                args.push(user)
            }
            args.push(password);
            match peer.call(&args)? {
                Value::Status(s) if s == b"OK" => {}
                _ => return Err(invalid()),
            }
        }
        Ok(peer)
    }

    pub(super) fn reader(&mut self) -> &mut impl BufRead {
        &mut self.0
    }

    pub(super) fn call(&mut self, args: &[&[u8]]) -> io::Result<Value> {
        self.send(args)?;
        parse(&mut self.0, 0)
    }

    pub(super) fn send(&mut self, args: &[&[u8]]) -> io::Result<()> {
        let mut request = Vec::new();
        write!(request, "*{}\r\n", args.len())?;
        for arg in args {
            write!(request, "${}\r\n", arg.len())?;
            request.extend_from_slice(arg);
            request.extend_from_slice(b"\r\n");
        }
        self.0.get_mut().write_all(&request)?;
        self.0.get_mut().flush()
    }
}
