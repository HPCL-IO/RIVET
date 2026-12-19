use crate::tls::{self, Connector, Stream};
use bytes::Bytes;
use std::{future::Future, io, pin::Pin, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream};

pub const MAGIC: &[u8] = b"RVT\x01";
pub const MAX_FRAME: usize = 16 << 20;
pub const MAX_ARGS: usize = 4096;
const MAX_REPLY: usize = 64 << 20;
const MAX_ITEMS: usize = 1 << 20;
const MAX_DEPTH: usize = 32;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Status(String),
    Error(String),
    Int(i64),
    Bulk(Bytes),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Set(Vec<Value>),
    Push(Vec<Value>),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn bulk(&self) -> Option<&Bytes> {
        match self {
            Self::Bulk(b) => Some(b),
            _ => None,
        }
    }

    pub fn into_bulk(self) -> Option<Bytes> {
        match self {
            Self::Bulk(b) => Some(b),
            _ => None,
        }
    }

    pub fn text(&self) -> Option<&[u8]> {
        match self {
            Self::Bulk(b) => Some(b),
            Self::Status(s) => Some(s.as_bytes()),
            _ => None,
        }
    }

    pub fn int(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            _ => None,
        }
    }

    pub fn items(&self) -> Option<&[Value]> {
        match self {
            Self::Array(v) | Self::Set(v) | Self::Push(v) => Some(v),
            _ => None,
        }
    }

    pub fn into_items(self) -> Option<Vec<Value>> {
        match self {
            Self::Array(v) | Self::Set(v) | Self::Push(v) => Some(v),
            _ => None,
        }
    }

    pub fn pairs(&self) -> Option<&[(Value, Value)]> {
        match self {
            Self::Map(v) => Some(v),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("{0}")]
    Server(String),
    #[error("{0}")]
    Lagged(String),
}

impl Error {
    pub fn server_message(&self) -> Option<&str> {
        match self {
            Self::Server(s) | Self::Lagged(s) => Some(s),
            Self::Io(_) => None,
        }
    }

    pub fn is_io(&self) -> bool {
        matches!(self, Self::Io(_))
    }
}

pub type Result<T> = std::result::Result<T, Error>;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}

fn protocol(message: &str) -> Error {
    Error::Io(invalid(message))
}

#[derive(Clone)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
    pub tls: Option<Connector>,
    pub timeout: Option<Duration>,
}

impl Endpoint {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            tls: None,
            timeout: Some(Duration::from_secs(10)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Cursor {
    pub epoch: Bytes,
    pub revision: u64,
}

pub struct Client {
    io: BufStream<Box<dyn Stream>>,
    timeout: Option<Duration>,
    broken: bool,
    frame: Vec<u8>,
}

pub fn encode(opcode: u8, name: Option<&[u8]>, args: &[&[u8]], out: &mut Vec<u8>) -> Result<()> {
    let count = args.len() + usize::from(name.is_some());
    if (opcode == 0) != name.is_some() || count > MAX_ARGS + usize::from(opcode == 0) {
        return Err(protocol("invalid opcode or argument count"));
    }
    out.clear();
    out.push(opcode);
    out.extend_from_slice(&(count as u16).to_be_bytes());
    for arg in name.into_iter().chain(args.iter().copied()) {
        if out.len() + 4 + arg.len() > MAX_FRAME {
            return Err(protocol("frame too large"));
        }
        out.extend_from_slice(&(arg.len() as u32).to_be_bytes());
        out.extend_from_slice(arg);
    }
    Ok(())
}

impl Client {
    pub async fn connect(endpoint: &Endpoint) -> io::Result<Self> {
        let stream = tls::connect(
            &endpoint.host,
            endpoint.port,
            endpoint.tls.as_ref(),
            endpoint.timeout,
        )
        .await?;
        Self::open(stream, endpoint.timeout).await
    }

    pub async fn open(stream: Box<dyn Stream>, timeout: Option<Duration>) -> io::Result<Self> {
        let mut client = Self {
            io: BufStream::with_capacity(32 << 10, 32 << 10, stream),
            timeout,
            broken: false,
            frame: Vec::with_capacity(4096),
        };
        let io = &mut client.io;
        bounded(timeout, async {
            io.write_all(MAGIC).await?;
            io.flush().await
        })
        .await?;
        Ok(client)
    }

    pub fn set_timeout(&mut self, timeout: Option<Duration>) {
        self.timeout = timeout;
    }

    pub fn is_broken(&self) -> bool {
        self.broken
    }

    pub async fn call(&mut self, name: &str, args: &[&[u8]]) -> Result<Value> {
        let mut frame = std::mem::take(&mut self.frame);
        let encoded = encode(0, Some(name.as_bytes()), args, &mut frame);
        let reply = match encoded {
            Ok(()) => self.exchange(&frame).await,
            Err(error) => Err(error),
        };
        self.frame = frame;
        reply
    }

    pub async fn call_code(&mut self, opcode: u8, args: &[&[u8]]) -> Result<Value> {
        if opcode == 0 {
            return Err(protocol("opcode zero requires a command name"));
        }
        let mut frame = std::mem::take(&mut self.frame);
        let encoded = encode(opcode, None, args, &mut frame);
        let reply = match encoded {
            Ok(()) => self.exchange(&frame).await,
            Err(error) => Err(error),
        };
        self.frame = frame;
        reply
    }

    async fn exchange(&mut self, frame: &[u8]) -> Result<Value> {
        if self.broken {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::NotConnected,
                "connection closed",
            )));
        }
        let timeout = self.timeout;
        let io = &mut self.io;
        let outcome = bounded(timeout, async {
            io.write_all(frame).await?;
            io.flush().await?;
            let mut left = MAX_REPLY;
            item(io, 0, &mut left).await
        })
        .await;
        match outcome {
            Ok(Value::Error(text)) => Err(if text.starts_with("LAGGED ") {
                Error::Lagged(text)
            } else {
                Error::Server(text)
            }),
            Ok(value) => Ok(value),
            Err(error) => {
                self.broken = true;
                Err(Error::Io(error))
            }
        }
    }

    pub async fn cursor(&mut self) -> Result<Cursor> {
        let reply = self.call_code(65, &[]).await?;
        cursor_of(reply.items())
    }

    pub async fn snapshot(&mut self) -> Result<(Cursor, Value)> {
        let reply = self.call_code(82, &[]).await?;
        let mut items = reply
            .into_items()
            .filter(|v| v.len() == 3)
            .ok_or_else(|| protocol("invalid snapshot reply"))?;
        let values = items.pop().unwrap_or(Value::Null);
        let cursor = cursor_of(Some(&items))?;
        Ok((cursor, values))
    }

    pub async fn changes(
        &mut self,
        cursor: &Cursor,
        limit: usize,
        pattern: Option<&[u8]>,
    ) -> Result<(Cursor, Vec<Value>)> {
        let mut epoch = cursor.epoch.clone();
        let revision = cursor.revision.to_string();
        let limit = limit.to_string();
        for _ in 0..33 {
            let mut args: Vec<&[u8]> = vec![&epoch, revision.as_bytes(), limit.as_bytes()];
            if let Some(pattern) = pattern {
                args.push(b"MATCH");
                args.push(pattern);
            }
            let response = match self.call_code(66, &args).await {
                Ok(response) => response,
                Err(Error::Server(text)) => {
                    let parts: Vec<&str> = text.split_whitespace().collect();
                    if parts.len() == 3 && parts[0] == "HISTORY" && parts[2] == revision {
                        epoch = Bytes::copy_from_slice(parts[1].as_bytes());
                        continue;
                    }
                    return Err(Error::Server(text));
                }
                Err(error) => return Err(error),
            };
            let (next, rows) = if pattern.is_none() {
                let rows = response
                    .into_items()
                    .ok_or_else(|| protocol("invalid change reply"))?;
                let next = match rows.last() {
                    Some(row) => row
                        .items()
                        .and_then(|r| r.first())
                        .and_then(Value::int)
                        .and_then(|n| u64::try_from(n).ok())
                        .ok_or_else(|| protocol("invalid change revision"))?,
                    None => cursor.revision,
                };
                (next, rows)
            } else {
                let mut parts = response
                    .into_items()
                    .filter(|v| v.len() == 2)
                    .ok_or_else(|| protocol("invalid filtered change reply"))?;
                let rows = parts
                    .pop()
                    .and_then(Value::into_items)
                    .ok_or_else(|| protocol("invalid filtered change rows"))?;
                let next = parts[0]
                    .int()
                    .and_then(|n| u64::try_from(n).ok())
                    .ok_or_else(|| protocol("invalid filtered change revision"))?;
                (next, rows)
            };
            return Ok((
                Cursor {
                    epoch,
                    revision: next,
                },
                rows,
            ));
        }
        Err(Error::Lagged("LAGGED too many database promotions".into()))
    }
}

fn cursor_of(items: Option<&[Value]>) -> Result<Cursor> {
    match items {
        Some([epoch, Value::Int(revision), ..]) => Ok(Cursor {
            epoch: epoch
                .text()
                .map(Bytes::copy_from_slice)
                .ok_or_else(|| protocol("invalid cursor epoch"))?,
            revision: u64::try_from(*revision).map_err(|_| protocol("invalid cursor revision"))?,
        }),
        _ => Err(protocol("invalid cursor reply")),
    }
}

async fn bounded<T>(
    timeout: Option<Duration>,
    work: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    match timeout {
        Some(limit) => tokio::time::timeout(limit, work)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "upstream timed out"))?,
        None => work.await,
    }
}

fn charge(left: &mut usize, size: usize) -> io::Result<()> {
    if size > *left {
        return Err(invalid("reply too large"));
    }
    *left -= size;
    Ok(())
}

async fn take(
    io: &mut BufStream<Box<dyn Stream>>,
    size: usize,
    left: &mut usize,
) -> io::Result<Vec<u8>> {
    charge(left, size)?;
    let mut data = vec![0; size];
    io.read_exact(&mut data).await?;
    Ok(data)
}

fn item<'a>(
    io: &'a mut BufStream<Box<dyn Stream>>,
    depth: usize,
    left: &'a mut usize,
) -> Pin<Box<dyn Future<Output = io::Result<Value>> + Send + 'a>> {
    Box::pin(async move {
        if depth > MAX_DEPTH {
            return Err(invalid("reply too deep"));
        }
        charge(left, 1)?;
        let tag = io.read_u8().await?;
        match tag {
            0 => Ok(Value::Null),
            3 => {
                charge(left, 8)?;
                Ok(Value::Int(io.read_i64().await?))
            }
            1 | 2 | 4 => {
                charge(left, 4)?;
                let size = io.read_u32().await? as usize;
                let data = take(io, size, left).await?;
                Ok(match tag {
                    4 => Value::Bulk(Bytes::from(data)),
                    1 => Value::Status(String::from_utf8_lossy(&data).into_owned()),
                    _ => Value::Error(String::from_utf8_lossy(&data).into_owned()),
                })
            }
            5..=8 => {
                charge(left, 4)?;
                let count = io.read_u32().await? as usize;
                if count > (*left).min(MAX_ITEMS) {
                    return Err(invalid("too many reply items"));
                }
                if tag == 6 {
                    let mut pairs = Vec::with_capacity(count.min(64));
                    for _ in 0..count {
                        let key = item(io, depth + 1, left).await?;
                        let value = item(io, depth + 1, left).await?;
                        pairs.push((key, value));
                    }
                    return Ok(Value::Map(pairs));
                }
                let mut values = Vec::with_capacity(count.min(64));
                for _ in 0..count {
                    values.push(item(io, depth + 1, left).await?);
                }
                Ok(match tag {
                    5 => Value::Array(values),
                    7 => Value::Set(values),
                    _ => Value::Push(values),
                })
            }
            _ => Err(invalid("unknown reply tag")),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_named_commands() {
        let mut out = Vec::new();
        encode(0, Some(b"GET"), &[b"key"], &mut out).unwrap();
        assert_eq!(out, b"\x00\x00\x02\x00\x00\x00\x03GET\x00\x00\x00\x03key");
        assert!(encode(0, None, &[], &mut out).is_err());
        assert!(encode(65, Some(b"X"), &[], &mut out).is_err());
    }
}
