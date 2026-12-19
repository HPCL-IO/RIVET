use crate::{
    rvt1::{Endpoint, Error, Result, Value},
    tls::{self, Stream},
};
use bytes::Bytes;
use std::{future::Future, io, pin::Pin, time::Duration};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufStream};

pub const LIMIT: usize = 1 << 20;
pub const MAX_ARGS: usize = 4096;
const LINE: usize = 18;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}

fn length(line: &[u8], tag: u8, limit: usize) -> io::Result<usize> {
    if line.first() != Some(&tag) || !line.ends_with(b"\r\n") {
        return Err(invalid("invalid RESP request"));
    }
    let digits = &line[1..line.len() - 2];
    if digits.is_empty() || digits.len() > 10 || !digits.iter().all(u8::is_ascii_digit) {
        return Err(invalid("request too large"));
    }
    let n: usize = std::str::from_utf8(digits)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("request too large"))?;
    if n > limit {
        return Err(invalid("request too large"));
    }
    Ok(n)
}

async fn line<R: AsyncBufRead + Unpin>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(LINE);
    while out.len() < LINE {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            break;
        }
        let room = LINE - out.len();
        let window = &available[..available.len().min(room)];
        if let Some(end) = window.iter().position(|b| *b == b'\n') {
            out.extend_from_slice(&window[..=end]);
            reader.consume(end + 1);
            break;
        }
        let used = window.len();
        out.extend_from_slice(window);
        reader.consume(used);
    }
    Ok(out)
}

pub async fn read_command<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_args: usize,
    max_bytes: usize,
) -> io::Result<Option<Vec<Bytes>>> {
    let header = line(reader).await?;
    if header.is_empty() {
        return Ok(None);
    }
    let argc = length(&header, b'*', max_args)?;
    if argc == 0 {
        return Err(invalid("empty command"));
    }
    let mut args = Vec::with_capacity(argc.min(64));
    let mut remaining = max_bytes;
    for _ in 0..argc {
        let size = length(&line(reader).await?, b'$', remaining)?;
        let mut data = vec![0; size + 2];
        reader
            .read_exact(&mut data)
            .await
            .map_err(|_| invalid("short RESP frame"))?;
        if !data.ends_with(b"\r\n") {
            return Err(invalid("short RESP frame"));
        }
        data.truncate(size);
        remaining -= size;
        args.push(Bytes::from(data));
    }
    Ok(Some(args))
}

pub fn parse_commands(mut data: &[u8]) -> io::Result<Vec<Vec<Bytes>>> {
    fn take_line(data: &mut &[u8]) -> Vec<u8> {
        let window = &data[..data.len().min(LINE)];
        let end = window
            .iter()
            .position(|b| *b == b'\n')
            .map_or(window.len(), |n| n + 1);
        let out = data[..end].to_vec();
        *data = &data[end..];
        out
    }
    let mut commands = Vec::new();
    while !data.is_empty() {
        let argc = length(&take_line(&mut data), b'*', MAX_ARGS)?;
        if argc == 0 {
            return Err(invalid("empty command"));
        }
        let mut args = Vec::with_capacity(argc.min(64));
        let mut remaining = LIMIT;
        for _ in 0..argc {
            let size = length(&take_line(&mut data), b'$', remaining)?;
            if data.len() < size + 2 || &data[size..size + 2] != b"\r\n" {
                return Err(invalid("short RESP frame"));
            }
            args.push(Bytes::copy_from_slice(&data[..size]));
            data = &data[size + 2..];
            remaining -= size;
        }
        commands.push(args);
    }
    Ok(commands)
}

pub fn bulk_into(out: &mut Vec<u8>, value: &[u8]) {
    out.push(b'$');
    out.extend_from_slice(value.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
}

pub fn bulk(value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.len() + 16);
    bulk_into(&mut out, value);
    out
}

pub fn command<A: AsRef<[u8]>>(args: &[A]) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(16 + args.iter().map(|a| a.as_ref().len() + 16).sum::<usize>());
    out.push(b'*');
    out.extend_from_slice(args.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for arg in args {
        bulk_into(&mut out, arg.as_ref());
    }
    out
}

pub fn simple(text: &str) -> Vec<u8> {
    format!("+{text}\r\n").into_bytes()
}

pub fn integer(n: i64) -> Vec<u8> {
    format!(":{n}\r\n").into_bytes()
}

pub fn error(message: &str) -> Vec<u8> {
    let clean: String = message
        .chars()
        .map(|c| if c == '\r' || c == '\n' { ' ' } else { c })
        .collect();
    format!("-{clean}\r\n").into_bytes()
}

#[derive(Clone, Debug, PartialEq)]
pub enum Resp {
    Nil,
    Bulk(Bytes),
    Int(i64),
    Array(Vec<Resp>),
    Simple(String),
    Error(String),
    Raw(Bytes),
}

impl Resp {
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Nil => out.extend_from_slice(b"$-1\r\n"),
            Self::Bulk(b) => bulk_into(out, b),
            Self::Int(n) => out.extend_from_slice(&integer(*n)),
            Self::Simple(s) => out.extend_from_slice(&simple(s)),
            Self::Error(s) => out.extend_from_slice(&error(s)),
            Self::Raw(b) => out.extend_from_slice(b),
            Self::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
        }
    }

    pub fn to_vec(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode(&mut out);
        out
    }
}

impl From<&str> for Resp {
    fn from(s: &str) -> Self {
        Self::Bulk(Bytes::copy_from_slice(s.as_bytes()))
    }
}

impl From<String> for Resp {
    fn from(s: String) -> Self {
        Self::Bulk(Bytes::from(s))
    }
}

impl From<&[u8]> for Resp {
    fn from(b: &[u8]) -> Self {
        Self::Bulk(Bytes::copy_from_slice(b))
    }
}

impl From<Vec<u8>> for Resp {
    fn from(b: Vec<u8>) -> Self {
        Self::Bulk(Bytes::from(b))
    }
}

impl From<Bytes> for Resp {
    fn from(b: Bytes) -> Self {
        Self::Bulk(b)
    }
}

impl From<i64> for Resp {
    fn from(n: i64) -> Self {
        Self::Int(n)
    }
}

impl From<u64> for Resp {
    fn from(n: u64) -> Self {
        Self::Int(n as i64)
    }
}

impl From<usize> for Resp {
    fn from(n: usize) -> Self {
        Self::Int(n as i64)
    }
}

impl<T: Into<Resp>> From<Option<T>> for Resp {
    fn from(v: Option<T>) -> Self {
        v.map_or(Self::Nil, Into::into)
    }
}

impl<T: Into<Resp>> From<Vec<T>> for Resp {
    fn from(v: Vec<T>) -> Self {
        Self::Array(v.into_iter().map(Into::into).collect())
    }
}

impl From<Value> for Resp {
    fn from(v: Value) -> Self {
        match v {
            Value::Null => Self::Nil,
            Value::Status(s) => Self::Bulk(Bytes::from(s)),
            Value::Error(s) => Self::Error(s),
            Value::Int(n) => Self::Int(n),
            Value::Bulk(b) => Self::Bulk(b),
            Value::Array(items) | Value::Set(items) | Value::Push(items) => {
                Self::Array(items.into_iter().map(Into::into).collect())
            }
            Value::Map(pairs) => Self::Array(
                pairs
                    .into_iter()
                    .flat_map(|(k, v)| [k.into(), v.into()])
                    .collect(),
            ),
        }
    }
}

const REPLY_LINE: usize = 64 << 10;
const REPLY_BYTES: usize = 512 << 20;

pub struct Client {
    io: BufStream<Box<dyn Stream>>,
    timeout: Option<Duration>,
    broken: bool,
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
        Ok(Self::open(stream, endpoint.timeout))
    }

    pub fn open(stream: Box<dyn Stream>, timeout: Option<Duration>) -> Self {
        Self {
            io: BufStream::with_capacity(32 << 10, 32 << 10, stream),
            timeout,
            broken: false,
        }
    }

    pub async fn authenticate(&mut self, user: Option<&[u8]>, password: &[u8]) -> Result<()> {
        match user {
            Some(user) => self.call(&[b"AUTH".as_slice(), user, password]).await?,
            None => self.call(&[b"AUTH".as_slice(), password]).await?,
        };
        Ok(())
    }

    pub fn set_timeout(&mut self, timeout: Option<Duration>) {
        self.timeout = timeout;
    }

    pub fn is_broken(&self) -> bool {
        self.broken
    }

    pub async fn call<A: AsRef<[u8]>>(&mut self, args: &[A]) -> Result<Value> {
        let frame = command(args);
        let mut replies = self.send(&frame, 1).await?;
        replies.pop().unwrap_or(Ok(Value::Null))
    }

    pub async fn pipeline<A: AsRef<[u8]>>(
        &mut self,
        commands: &[Vec<A>],
    ) -> Result<Vec<Result<Value>>> {
        let mut frame = Vec::new();
        for args in commands {
            frame.extend(command(args));
        }
        self.send(&frame, commands.len()).await
    }

    async fn send(&mut self, frame: &[u8], count: usize) -> Result<Vec<Result<Value>>> {
        if self.broken {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::NotConnected,
                "connection closed",
            )));
        }
        let timeout = self.timeout;
        let io = &mut self.io;
        let work = async {
            io.write_all(frame).await?;
            io.flush().await?;
            let mut replies = Vec::with_capacity(count);
            for _ in 0..count {
                let mut left = REPLY_BYTES;
                replies.push(reply(io, 0, &mut left).await?);
            }
            Ok::<_, io::Error>(replies)
        };
        let outcome = match timeout {
            Some(limit) => tokio::time::timeout(limit, work)
                .await
                .unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "peer timed out"))),
            None => work.await,
        };
        match outcome {
            Ok(replies) => Ok(replies
                .into_iter()
                .map(|value| match value {
                    Value::Error(text) => Err(Error::Server(text)),
                    value => Ok(value),
                })
                .collect()),
            Err(error) => {
                self.broken = true;
                Err(Error::Io(error))
            }
        }
    }
}

async fn reply_line(io: &mut BufStream<Box<dyn Stream>>, left: &mut usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(32);
    loop {
        let available = io.fill_buf().await?;
        if available.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed",
            ));
        }
        let (used, done) = match available.iter().position(|b| *b == b'\n') {
            Some(end) => (end + 1, true),
            None => (available.len(), false),
        };
        out.extend_from_slice(&available[..used]);
        io.consume(used);
        if out.len() > REPLY_LINE || out.len() > *left {
            return Err(invalid("reply line too long"));
        }
        if done {
            *left -= out.len();
            if out.len() < 2 || out[out.len() - 2] != b'\r' {
                return Err(invalid("invalid RESP reply"));
            }
            out.truncate(out.len() - 2);
            return Ok(out);
        }
    }
}

fn number(raw: &[u8]) -> io::Result<i64> {
    std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("invalid RESP number"))
}

fn reply<'a>(
    io: &'a mut BufStream<Box<dyn Stream>>,
    depth: usize,
    left: &'a mut usize,
) -> Pin<Box<dyn Future<Output = io::Result<Value>> + Send + 'a>> {
    Box::pin(async move {
        if depth > 32 {
            return Err(invalid("reply too deep"));
        }
        let line = reply_line(io, left).await?;
        let (&tag, body) = line
            .split_first()
            .ok_or_else(|| invalid("empty RESP reply"))?;
        let text = || String::from_utf8_lossy(body).into_owned();
        match tag {
            b'+' => Ok(Value::Status(text())),
            b'-' => Ok(Value::Error(text())),
            b':' => Ok(Value::Int(number(body)?)),
            b'_' => Ok(Value::Null),
            b'#' => Ok(Value::Int(i64::from(body == b"t"))),
            b',' | b'(' => Ok(Value::Bulk(Bytes::copy_from_slice(body))),
            b'$' | b'!' | b'=' => {
                let size = number(body)?;
                if size < 0 {
                    return Ok(Value::Null);
                }
                let size = size as usize;
                if size + 2 > *left {
                    return Err(invalid("reply too large"));
                }
                *left -= size + 2;
                let mut data = vec![0; size + 2];
                io.read_exact(&mut data).await?;
                if !data.ends_with(b"\r\n") {
                    return Err(invalid("invalid RESP bulk"));
                }
                data.truncate(size);
                if tag == b'!' {
                    return Ok(Value::Error(String::from_utf8_lossy(&data).into_owned()));
                }
                if tag == b'=' && data.len() >= 4 {
                    data.drain(..4);
                }
                Ok(Value::Bulk(Bytes::from(data)))
            }
            b'*' | b'~' | b'>' | b'%' | b'|' => {
                let count = number(body)?;
                if count < 0 {
                    return Ok(Value::Null);
                }
                let count = count as usize;
                if count > (*left).min(1 << 24) {
                    return Err(invalid("too many reply items"));
                }
                if tag == b'%' || tag == b'|' {
                    let mut pairs = Vec::with_capacity(count.min(64));
                    for _ in 0..count {
                        let key = reply(io, depth + 1, left).await?;
                        let value = reply(io, depth + 1, left).await?;
                        pairs.push((key, value));
                    }
                    if tag == b'|' {
                        return reply(io, depth, left).await;
                    }
                    return Ok(Value::Map(pairs));
                }
                let mut items = Vec::with_capacity(count.min(64));
                for _ in 0..count {
                    items.push(reply(io, depth + 1, left).await?);
                }
                Ok(match tag {
                    b'*' => Value::Array(items),
                    b'~' => Value::Set(items),
                    _ => Value::Push(items),
                })
            }
            _ => Err(invalid("unknown RESP reply type")),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reads_bounded_commands() {
        let frame = command(&[b"SET".as_slice(), b"k", b"v"]);
        let mut reader = tokio::io::BufReader::new(frame.as_slice());
        let args = read_command(&mut reader, MAX_ARGS, LIMIT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(args, vec!["SET", "k", "v"]);
        assert!(
            read_command(&mut reader, MAX_ARGS, LIMIT)
                .await
                .unwrap()
                .is_none()
        );
        let mut huge = tokio::io::BufReader::new(b"*5000\r\n".as_slice());
        assert!(read_command(&mut huge, MAX_ARGS, LIMIT).await.is_err());
    }

    #[test]
    fn parses_joined_frames() {
        let mut frames = command(&["MULTI"]);
        frames.extend(command(&["INCR", "n"]));
        let parsed = parse_commands(&frames).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[1], vec!["INCR", "n"]);
        assert!(parse_commands(b"*1\r\n$3\r\nGE").is_err());
    }

    #[test]
    fn encodes_values() {
        let v = Resp::from(Value::Map(vec![(Value::Status("a".into()), Value::Int(1))]));
        assert_eq!(v.to_vec(), b"*2\r\n$1\r\na\r\n:1\r\n");
        assert_eq!(error("bad\r\nline"), b"-bad  line\r\n");
    }
}
