use std::io::{self, IoSlice};

use bytes::{Buf, BytesMut};
use smallvec::SmallVec;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::{
    Fields, HEADER, MAX_EPOCH, MAX_ITEMS, Response, add_size, frame_length, invalid, invalid_input,
};
use crate::kernel::{Failure, Fault, Outcome, Value};

const FAULTS: [Fault; 11] = [
    Fault::Invalid,
    Fault::TooLarge,
    Fault::Conflict,
    Fault::WrongType,
    Fault::Overflow,
    Fault::Denied,
    Fault::ReadOnly,
    Fault::Capacity,
    Fault::Unavailable,
    Fault::Auth,
    Fault::Unsupported,
];

pub fn decode_response(input: &mut BytesMut) -> io::Result<Option<Response>> {
    let Some(len) = frame_length(input)? else {
        return Ok(None);
    };
    if input.len() < HEADER {
        return Ok(None);
    }
    let epoch_len = u16::from_be_bytes([input[14], input[15]]) as usize;
    let kind = input[12];
    let valid_length = match kind {
        0 => len >= HEADER + epoch_len + 2,
        1 => len == HEADER + epoch_len + 5,
        _ => false,
    };
    if !valid_length || epoch_len > MAX_EPOCH || input[13] != 0 {
        return Err(invalid());
    }
    if input.len() < len {
        return Ok(None);
    }

    let mut fields = Fields(input.split_to(len).freeze());
    fields.0.advance(4);
    let id = fields.long()?;
    fields.0.advance(4);
    let epoch = fields.bytes(epoch_len)?;
    let result = if kind == 0 {
        let count = fields.short()? as usize;
        fields.items(count, 9)?;
        let mut outcomes = Vec::with_capacity(count);
        for _ in 0..count {
            let revision = fields.long()?;
            let value = match fields.byte()? {
                0 => Value::Missing,
                1 => Value::Bytes(fields.blob()?),
                2 => Value::Written,
                3 => Value::Deleted,
                4 => Value::Integer(fields.long()? as i64),
                5 => {
                    let value = f64::from_bits(fields.long()?);
                    if !value.is_finite() {
                        return Err(invalid());
                    }
                    Value::Float(value)
                }
                _ => return Err(invalid()),
            };
            outcomes.push(Outcome { revision, value });
        }
        Ok(outcomes)
    } else {
        let index = match fields.word()? {
            u32::MAX => usize::MAX,
            index if (index as usize) < MAX_ITEMS => index as usize,
            _ => return Err(invalid()),
        };
        let fault = fields
            .byte()?
            .checked_sub(1)
            .and_then(|i| FAULTS.get(i as usize))
            .cloned()
            .ok_or_else(invalid)?;
        Err(Failure { index, fault })
    };
    fields.finish()?;
    Ok(Some(Response { id, epoch, result }))
}

struct Encoded<'a> {
    inline: SmallVec<[u8; 128]>,
    payloads: SmallVec<[(usize, &'a [u8]); 4]>,
    len: usize,
}

impl<'a> Encoded<'a> {
    fn new(response: &'a Response) -> io::Result<Self> {
        if response.epoch.len() > MAX_EPOCH {
            return Err(invalid_input());
        }
        let count = response.result.as_ref().map_or(0, Vec::len);
        if count > MAX_ITEMS {
            return Err(invalid_input());
        }
        // Reserve once for a homogeneous batch. A large payload goes into
        // the scatter list instead of the contiguous header buffer.
        let stride = match response
            .result
            .as_deref()
            .ok()
            .and_then(|v| v.first())
            .map(|o| &o.value)
        {
            Some(Value::Bytes(b)) if b.len() < 512 => 13 + b.len(),
            Some(Value::Bytes(_)) => 13,
            Some(Value::Float(_) | Value::Integer(_)) => 17,
            _ => 9,
        };
        let mut inline =
            SmallVec::with_capacity(HEADER + response.epoch.len() + 5 + count * stride);
        inline.extend_from_slice(&[0; 4]);
        inline.extend_from_slice(&response.id.to_be_bytes());
        inline.extend_from_slice(&[u8::from(response.result.is_err()), 0]);
        inline.extend_from_slice(&(response.epoch.len() as u16).to_be_bytes());
        inline.extend_from_slice(&response.epoch);
        let mut frame = Self {
            len: inline.len(),
            inline,
            payloads: SmallVec::new(),
        };
        match &response.result {
            Ok(results) => {
                frame.append(&(count as u16).to_be_bytes())?;
                for outcome in results {
                    frame.append(&outcome.revision.to_be_bytes())?;
                    match &outcome.value {
                        Value::Missing => frame.append(&[0])?,
                        Value::Bytes(bytes) => {
                            frame.append(&[1])?;
                            add_size(&mut frame.len, bytes.len())?;
                            frame.append(&(bytes.len() as u32).to_be_bytes())?;
                            if bytes.len() >= 512 {
                                frame.payloads.push((frame.inline.len(), bytes));
                            } else {
                                frame.inline.extend_from_slice(bytes);
                            }
                        }
                        Value::Written => frame.append(&[2])?,
                        Value::Deleted => frame.append(&[3])?,
                        Value::Integer(n) => {
                            frame.append(&[4])?;
                            frame.append(&n.to_be_bytes())?;
                        }
                        Value::Float(n) => {
                            if !n.is_finite() {
                                return Err(invalid_input());
                            }
                            frame.append(&[5])?;
                            frame.append(&n.to_be_bytes())?;
                        }
                    }
                }
            }
            Err(failure) => {
                let index = match failure.index {
                    usize::MAX => u32::MAX,
                    i if i < MAX_ITEMS => i as u32,
                    _ => return Err(invalid_input()),
                };
                let fault = FAULTS
                    .iter()
                    .position(|f| f == &failure.fault)
                    .ok_or_else(invalid_input)?;
                frame.append(&index.to_be_bytes())?;
                frame.append(&[fault as u8 + 1])?;
            }
        }
        frame.inline[..4].copy_from_slice(&(frame.len as u32).to_be_bytes());
        Ok(frame)
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        add_size(&mut self.len, bytes.len())?;
        self.inline.extend_from_slice(bytes);
        Ok(())
    }

    fn pieces(&self) -> impl Iterator<Item = &[u8]> {
        let mut start = 0;
        self.payloads
            .iter()
            .flat_map(move |&(end, bytes)| {
                let header = &self.inline[start..end];
                start = end;
                [header, bytes]
            })
            .chain(std::iter::once(
                &self.inline[self.payloads.last().map_or(0, |p| p.0)..],
            ))
            .filter(|bytes| !bytes.is_empty())
    }
}

fn wrote(result: io::Result<usize>) -> io::Result<usize> {
    match result {
        Ok(0) => Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "RVT/2 writer made no progress",
        )),
        Err(e) if e.kind() == io::ErrorKind::Interrupted => Ok(0),
        other => other,
    }
}

async fn write_piece<W: AsyncWrite + Unpin>(out: &mut W, mut bytes: &[u8]) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = wrote(out.write(bytes).await)?;
        bytes = &bytes[n..];
    }
    Ok(())
}

/// Writes one response. Buffering transports can flush after writing several responses.
pub async fn write_response<W: AsyncWrite + Unpin>(
    out: &mut W,
    response: &Response,
) -> io::Result<()> {
    let frame = Encoded::new(response)?;
    if frame.payloads.is_empty() {
        return write_piece(out, &frame.inline).await;
    }
    let mut pieces = frame.pieces();
    if !out.is_write_vectored() {
        for piece in pieces {
            write_piece(out, piece).await?
        }
        return Ok(());
    }
    let mut slices = [IoSlice::new(&[]); 16];
    loop {
        let mut count = 0;
        for (slot, bytes) in slices.iter_mut().zip(&mut pieces) {
            *slot = IoSlice::new(bytes);
            count += 1;
        }
        if count == 0 {
            return Ok(());
        }
        let mut pending = &mut slices[..count];
        while !pending.is_empty() {
            let n = wrote(out.write_vectored(pending).await)?;
            IoSlice::advance_slices(&mut pending, n);
        }
    }
}
