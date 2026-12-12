use super::{
    Arguments, CommandCase, MAX_ARGS, NamedRequest as Request, Op, Reply, StringFrame, chunk_data,
    double_text, elements, framed, pairs, payload, string_fields,
};
use bytes::{BufMut, Bytes, BytesMut};
use std::{io, ops::Range};

pub(super) const OK: &[u8] = b"\x01\0\0\0\x02OK";

struct BinaryArgs;

impl Arguments for BinaryArgs {
    const MIN_FIELD: usize = 4;

    fn limit(named: bool) -> usize {
        MAX_ARGS + usize::from(named)
    }

    #[inline(always)]
    fn field(buf: &[u8], pos: &mut usize, _: usize) -> io::Result<Option<Range<usize>>> {
        let Some(header) = buf[*pos..].first_chunk::<4>() else {
            return Ok(None);
        };
        *pos += 4;
        payload(
            buf,
            pos,
            u32::from_be_bytes(*header) as usize,
            b"",
            super::MAX_FRAME,
        )
    }
}

#[inline]
pub(super) fn string_frame(input: &[u8]) -> io::Result<Option<StringFrame>> {
    match input.first_chunk::<3>() {
        Some(&[op, 0, 1]) if op == Op::Get as u8 => string_fields::<BinaryArgs>(input, 3, false),
        Some(&[op, 0, 2]) if op == Op::Set as u8 => string_fields::<BinaryArgs>(input, 3, true),
        _ => Ok(None),
    }
}

pub(super) fn request(buf: &mut BytesMut) -> io::Result<Option<Request>> {
    let Some(&[code, high, low]) = buf.first_chunk() else {
        return Ok(None);
    };
    let argc = u16::from_be_bytes([high, low]) as usize;
    let op = Op::ALL
        .get(code.wrapping_sub(1) as usize)
        .copied()
        .unwrap_or(Op::Unknown);
    framed::<BinaryArgs>(
        buf,
        3,
        argc,
        op,
        code == 0,
        CommandCase::UPPER,
        super::MAX_FRAME,
    )
}

pub(super) fn bytes(out: &mut Vec<u8>, tag: u8, data: &[u8]) {
    let [a, b, c, d] = (data.len() as u32).to_be_bytes();
    out.reserve(5 + data.len());
    out.extend_from_slice(&[tag, a, b, c, d]);
    out.extend_from_slice(data);
}

fn header(out: &mut Vec<u8>, tag: u8, size: usize) {
    out.push(tag);
    out.put_u32(size as u32);
}

pub(super) fn encode(reply: &Reply, out: &mut Vec<u8>) {
    use Reply::*;
    match reply {
        Protocol(_, value) | Attributed(_, value) | Streamed(value) => encode(value, out),
        Simple(s) => bytes(out, 1, s.as_bytes()),
        Status(s) => bytes(out, 1, s.as_bytes()),
        Error(s) => bytes(out, 2, s.as_bytes()),
        BlobError(b) => bytes(out, 2, b),
        Null | NullArray => out.push(0),
        Int(n) => {
            out.push(3);
            out.put_i64(*n);
        }
        Bool(b) => encode(&Int(i64::from(*b)), out),
        Double(n) => bytes(out, 4, double_text(*n).as_bytes()),
        Bulk(b) | BigNumber(b) | Verbatim(_, b) => bytes(out, 4, b),
        Chunked(chunks) => {
            header(out, 4, chunks.iter().map(Bytes::len).sum());
            chunk_data(chunks, out);
        }
        Scored(items) => {
            header(out, 5, items.len());
            for (member, score) in items {
                header(out, 5, 2);
                bytes(out, 4, member);
                bytes(out, 4, double_text(*score).as_bytes());
            }
        }
        Map(entries) | Streams(entries) => {
            header(out, 6, entries.len());
            pairs(entries, out, b"", encode);
        }
        Array(items) | Set(items) | Push(items) => {
            let tag = match reply {
                Set(_) => 7,
                Push(_) => 8,
                _ => 5,
            };
            header(out, tag, items.len());
            elements(items, out, encode);
        }
    }
}
