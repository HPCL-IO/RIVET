use std::{fmt, io};

use bytes::{Buf, BufMut, Bytes, BytesMut};

pub use crate::kernel::{
    Failure, Fault, Item, MAX_EPOCH, MAX_FRAME, MAX_ITEMS, Operation, Outcome, Value,
};

mod client;
mod reply;

pub use client::{Client, exchange};
pub use reply::{decode_response, write_response};

pub const MAGIC: &[u8; 4] = b"RVT\x02";

const HEADER: usize = 16;
const AUTH: u8 = 1;
const BATCH: u8 = 2;
const CLUSTER_BATCH: u8 = 3;

#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub id: u64,
    pub database: u16,
    pub command: Command,
}

#[derive(Clone, PartialEq)]
pub enum Command {
    Auth {
        user: Bytes,
        password: Bytes,
    },
    Batch {
        epoch: Bytes,
        items: Vec<Item>,
    },
    /// One cluster revision across all participating shards in database zero.
    ClusterBatch {
        epoch: Bytes,
        items: Vec<Item>,
    },
}

impl fmt::Debug for Command {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Auth { user, .. } => fmt
                .debug_struct("Auth")
                .field("user", user)
                .finish_non_exhaustive(),
            Self::Batch { epoch, items } | Self::ClusterBatch { epoch, items } => fmt
                .debug_struct(if matches!(self, Self::ClusterBatch { .. }) {
                    "ClusterBatch"
                } else {
                    "Batch"
                })
                .field("epoch", epoch)
                .field("items", items)
                .finish(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Response {
    pub id: u64,
    pub epoch: Bytes,
    pub result: Result<Vec<Outcome>, Failure>,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid RVT/2 frame")
}

fn invalid_input() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "RVT/2 field or frame exceeds its limit",
    )
}

fn frame_length(input: &[u8]) -> io::Result<Option<usize>> {
    let Some(prefix) = input.first_chunk::<4>() else {
        return Ok(None);
    };
    let len = u32::from_be_bytes(*prefix) as usize;
    if !(HEADER..=MAX_FRAME).contains(&len) {
        return Err(invalid());
    }
    Ok(Some(len))
}

/// Reads the total size and database as soon as a complete fixed request header is available.
pub fn frame_meta(input: &[u8]) -> io::Result<Option<(usize, u16)>> {
    let Some(len) = frame_length(input)? else {
        return Ok(None);
    };
    if input.len() < HEADER {
        return Ok(None);
    }
    let minimum = match input[14] {
        AUTH => HEADER + 8,
        BATCH | CLUSTER_BATCH => HEADER + 4,
        _ => return Err(invalid()),
    };
    if len < minimum || input[15] != 0 {
        return Err(invalid());
    }
    Ok(Some((len, u16::from_be_bytes([input[12], input[13]]))))
}

struct Fields(Bytes);

impl Fields {
    fn byte(&mut self) -> io::Result<u8> {
        self.0.try_get_u8().map_err(|_| invalid())
    }

    fn short(&mut self) -> io::Result<u16> {
        self.0.try_get_u16().map_err(|_| invalid())
    }

    fn word(&mut self) -> io::Result<u32> {
        self.0.try_get_u32().map_err(|_| invalid())
    }

    fn long(&mut self) -> io::Result<u64> {
        self.0.try_get_u64().map_err(|_| invalid())
    }

    fn bytes(&mut self, len: usize) -> io::Result<Bytes> {
        if self.0.len() < len {
            return Err(invalid());
        }
        if len == 0 {
            return Ok(Bytes::new());
        }
        Ok(self.0.split_to(len))
    }

    fn blob(&mut self) -> io::Result<Bytes> {
        let len = self.word()? as usize;
        self.bytes(len)
    }

    fn epoch(&mut self, len: usize) -> io::Result<Bytes> {
        if len > MAX_EPOCH {
            return Err(invalid());
        }
        self.bytes(len)
    }

    fn items(&self, count: usize, minimum: usize) -> io::Result<()> {
        if count > MAX_ITEMS || count > self.0.len() / minimum {
            return Err(invalid());
        }
        Ok(())
    }

    fn finish(&self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(invalid())
        }
    }
}

/// Decodes one request after the connection preface. A partial frame stays in the buffer.
pub fn decode(input: &mut BytesMut) -> io::Result<Option<Request>> {
    let Some((len, database)) = frame_meta(input)? else {
        return Ok(None);
    };
    if input.len() < len {
        return Ok(None);
    }
    let mut fields = Fields(input.split_to(len).freeze());
    let kind = fields.0[14];
    fields.0.advance(4);
    let id = fields.long()?;
    fields.0.advance(4);
    let command = if kind == AUTH {
        Command::Auth {
            user: fields.blob()?,
            password: fields.blob()?,
        }
    } else {
        let epoch_len = fields.short()? as usize;
        let count = fields.short()? as usize;
        let epoch = fields.epoch(epoch_len)?;
        fields.items(count, 6)?;
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            let tag = fields.byte()?;
            let expected = match fields.byte()? {
                0 => None,
                1 => Some(fields.long()?),
                _ => return Err(invalid()),
            };
            let key = fields.blob()?;
            let op = match tag {
                1 => Operation::Get,
                2 => Operation::Put(fields.blob()?),
                3 => Operation::Delete,
                4 => Operation::Add(fields.long()? as i64),
                5 => Operation::Dot(fields.blob()?),
                _ => return Err(invalid()),
            };
            items.push(Item { key, expected, op });
        }
        if kind == CLUSTER_BATCH {
            Command::ClusterBatch { epoch, items }
        } else {
            Command::Batch { epoch, items }
        }
    };
    fields.finish()?;
    Ok(Some(Request {
        id,
        database,
        command,
    }))
}

fn add_size(size: &mut usize, bytes: usize) -> io::Result<()> {
    if bytes > MAX_FRAME - *size {
        return Err(invalid_input());
    }
    *size += bytes;
    Ok(())
}

fn request_size(request: &Request) -> io::Result<usize> {
    let mut size = HEADER;
    match &request.command {
        Command::Auth { user, password } => {
            add_size(&mut size, 8)?;
            add_size(&mut size, user.len())?;
            add_size(&mut size, password.len())?;
        }
        Command::Batch { epoch, items } | Command::ClusterBatch { epoch, items } => {
            if epoch.len() > MAX_EPOCH || items.len() > MAX_ITEMS {
                return Err(invalid_input());
            }
            add_size(&mut size, 4 + epoch.len())?;
            for item in items {
                add_size(&mut size, if item.expected.is_some() { 14 } else { 6 })?;
                add_size(&mut size, item.key.len())?;
                match &item.op {
                    Operation::Put(value) | Operation::Dot(value) => {
                        add_size(&mut size, 4)?;
                        add_size(&mut size, value.len())?;
                    }
                    Operation::Add(_) => add_size(&mut size, 8)?,
                    Operation::Get | Operation::Delete => {}
                }
            }
        }
    }
    Ok(size)
}

fn put_blob(out: &mut Vec<u8>, bytes: &[u8]) {
    out.put_u32(bytes.len() as u32);
    out.extend_from_slice(bytes);
}

/// Appends a frame to the supplied buffer. An invalid request leaves the buffer untouched.
pub fn encode_request(request: &Request, out: &mut Vec<u8>) -> io::Result<()> {
    let size = request_size(request)?;
    append_request(request, size, out);
    Ok(())
}

fn append_request(request: &Request, size: usize, out: &mut Vec<u8>) {
    out.reserve(size);
    out.put_u32(size as u32);
    out.put_u64(request.id);
    out.put_u16(request.database);
    match &request.command {
        Command::Auth { user, password } => {
            out.extend_from_slice(&[AUTH, 0]);
            put_blob(out, user);
            put_blob(out, password);
        }
        Command::Batch { epoch, items } | Command::ClusterBatch { epoch, items } => {
            let tag = if matches!(request.command, Command::ClusterBatch { .. }) {
                CLUSTER_BATCH
            } else {
                BATCH
            };
            out.extend_from_slice(&[tag, 0]);
            out.put_u16(epoch.len() as u16);
            out.put_u16(items.len() as u16);
            out.extend_from_slice(epoch);
            for item in items {
                out.push(match &item.op {
                    Operation::Get => 1,
                    Operation::Put(_) => 2,
                    Operation::Delete => 3,
                    Operation::Add(_) => 4,
                    Operation::Dot(_) => 5,
                });
                out.push(u8::from(item.expected.is_some()));
                if let Some(revision) = item.expected {
                    out.put_u64(revision)
                }
                put_blob(out, &item.key);
                match &item.op {
                    Operation::Put(value) | Operation::Dot(value) => put_blob(out, value),
                    Operation::Add(number) => out.put_i64(*number),
                    Operation::Get | Operation::Delete => {}
                }
            }
        }
    }
}
