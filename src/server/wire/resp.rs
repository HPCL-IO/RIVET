use super::{
    Arguments, CommandCase, MAX_ARGS, NamedRequest as Request, Op, Reply, StringFrame, bad,
    double_text, elements, framed, invalid, pairs, payload, string_fields,
};
use bytes::{Buf, Bytes, BytesMut};
use std::{io, ops::Range};

#[path = "aggregate.rs"]
mod aggregate;
#[path = "inline.rs"]
mod inline;
#[cfg(feature = "server")]
pub(crate) use inline::split_arguments;

pub(super) const OK: &[u8] = b"+OK\r\n";

#[inline(always)]
fn decimal(buf: &[u8], pos: &mut usize, prefix: u8) -> io::Result<Option<usize>> {
    let Some((&marker, body)) = buf[*pos..].split_first() else {
        return Ok(None);
    };
    if marker != prefix {
        let got = char::from(marker);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected '{}', got '{}'",
                char::from(prefix),
                got.escape_default()
            ),
        ));
    }
    if let Some(&[a, b, c, d, e]) = body.first_chunk() {
        let x = a.wrapping_sub(b'0');
        let y = b.wrapping_sub(b'0');
        let z = c.wrapping_sub(b'0');
        if (x < 10) & (y < 10) & ([c, d] == *b"\r\n") {
            *pos += 5;
            return Ok(Some(usize::from(x * 10 + y)));
        }
        if (x < 10) & ([b, c] == *b"\r\n") {
            *pos += 4;
            return Ok(Some(usize::from(x)));
        }
        if (x < 10) & (y < 10) & (z < 10) & ([d, e] == *b"\r\n") {
            *pos += 6;
            return Ok(Some(usize::from(x) * 100 + usize::from(y * 10 + z)));
        }
    }
    long_decimal(body, pos).map_err(|_| {
        invalid(if prefix == b'*' {
            "invalid multibulk length"
        } else {
            "invalid bulk length"
        })
    })
}

#[cold]
fn long_decimal(body: &[u8], pos: &mut usize) -> io::Result<Option<usize>> {
    let Some(end) = body.iter().take(13).position(|b| *b == b'\r') else {
        return if body.len() > 12 {
            Err(bad())
        } else {
            Ok(None)
        };
    };
    let Some(&lf) = body.get(end + 1) else {
        return Ok(None);
    };
    if lf != b'\n' || end == 0 {
        return Err(bad());
    }
    let mut size = 0u64;
    for &byte in &body[..end] {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return Err(bad());
        }
        size = size * 10 + u64::from(digit);
    }
    *pos += end + 3;
    Ok(Some(usize::try_from(size).map_err(|_| bad())?))
}

struct BulkArgs<const LARGE: bool>;

impl<const LARGE: bool> Arguments for BulkArgs<LARGE> {
    const MIN_FIELD: usize = 6;

    fn limit(_: bool) -> usize {
        1 << 20
    }

    #[inline(always)]
    fn field(buf: &[u8], pos: &mut usize, bulk_limit: usize) -> io::Result<Option<Range<usize>>> {
        let Some(n) = decimal(buf, pos, b'$')? else {
            return Ok(None);
        };
        if LARGE && n > bulk_limit {
            return Err(invalid("invalid bulk length"));
        }
        let limit = if LARGE { 1 << 30 } else { super::MAX_FRAME };
        payload(buf, pos, n, b"\r\n", limit)
    }
}

// Walk field headers only. Never scan the bytes of an incomplete binary payload.
#[cfg(feature = "server")]
pub(crate) fn pending_bulk(buf: &[u8]) -> Option<usize> {
    let mut pos = 0;
    let count = decimal(buf, &mut pos, b'*').ok()??;
    for _ in 0..count {
        let n = decimal(buf, &mut pos, b'$').ok()??;
        let end = pos.checked_add(n)?.checked_add(2)?;
        if end > buf.len() {
            return (n >= 32 * 1024).then_some(end);
        }
        pos = end;
    }
    None
}

#[inline]
pub(super) fn string_frame(input: &[u8]) -> io::Result<Option<StringFrame>> {
    let Some(h) = input.first_chunk::<13>() else {
        return Ok(None);
    };
    let prefix = u64::from_le_bytes(h[..8].try_into().unwrap());
    let case_bits = u64::from_le_bytes([0, 0, 0, 32, 32, 32, 0, 0]);
    let command = u64::from_le_bytes(h[5..].try_into().unwrap()) | case_bits;
    let get = (prefix == u64::from_le_bytes(*b"*2\r\n$3\r\n"))
        & (command == u64::from_le_bytes(*b"3\r\nget\r\n"));
    let set = (prefix == u64::from_le_bytes(*b"*3\r\n$3\r\n"))
        & (command == u64::from_le_bytes(*b"3\r\nset\r\n"));
    if get | set {
        string_fields::<BulkArgs<false>>(input, 13, set)
    } else {
        Ok(None)
    }
}

pub(super) fn request<const LARGE: bool>(
    buf: &mut BytesMut,
    bulk_limit: usize,
) -> io::Result<Option<Request>> {
    if let Some(header) = buf.first_chunk::<13>()
        && matches!(&header[..2], b"*2" | b"*3")
        && &header[2..8] == b"\r\n$3\r\n"
        && &header[11..] == b"\r\n"
    {
        let op = Op::parse(&header[8..11]);
        if op != Op::Unknown {
            let arguments = usize::from(header[1] - b'1');
            let case = CommandCase::capture(&header[8..11]);
            return framed::<BulkArgs<LARGE>>(
                buf,
                header.len(),
                arguments,
                op,
                false,
                case,
                bulk_limit,
            );
        }
    }
    loop {
        match buf.first() {
            None => return Ok(None),
            Some(b'*') => {
                if buf.starts_with(b"*0\r\n") {
                    buf.advance(4);
                } else if buf.starts_with(b"*-") {
                    let Some(end) = buf.iter().take(24).position(|b| *b == b'\n') else {
                        return if buf.len() < 24 {
                            Ok(None)
                        } else {
                            Err(invalid("invalid multibulk length"))
                        };
                    };
                    if end < 4
                        || buf[end - 1] != b'\r'
                        || buf[2] == b'0'
                        || std::str::from_utf8(&buf[1..end - 1])
                            .ok()
                            .is_none_or(|s| s.parse::<i64>().is_err())
                    {
                        return Err(invalid("invalid multibulk length"));
                    }
                    buf.advance(end + 1);
                } else {
                    let mut pos = 0;
                    let Some(argc) = decimal(buf, &mut pos, b'*')? else {
                        return Ok(None);
                    };
                    return framed::<BulkArgs<LARGE>>(
                        buf,
                        pos,
                        argc,
                        Op::Unknown,
                        true,
                        CommandCase::UPPER,
                        bulk_limit,
                    );
                }
            }
            Some(ch) if ch.is_ascii_whitespace() => {
                let before = buf.len();
                inline::skip_empty(buf);
                if buf.len() == before {
                    break;
                }
            }
            _ => break,
        }
    }
    let Some(end) = buf
        .iter()
        .take(inline::MAX_LINE + 1)
        .position(|b| *b == b'\n')
    else {
        return if buf.len() > inline::MAX_LINE {
            Err(bad())
        } else {
            Ok(None)
        };
    };
    let line = buf.split_to(end + 1).freeze();
    inline::parse(line).map(Some)
}
fn named_request(command: Bytes, args: impl Iterator<Item = Bytes>) -> Request {
    let op = Op::parse(&command);
    let case = CommandCase::capture(&command);
    if op == Op::Unknown && command.contains(&b'.') {
        Request {
            op: Op::Rvextension,
            case,
            args: std::iter::once(command).chain(args).collect(),
        }
    } else {
        Request {
            op,
            case,
            args: args.collect(),
        }
    }
}
fn line(out: &mut Vec<u8>, marker: u8, n: i64) {
    if (0..10).contains(&n) {
        out.extend_from_slice(&[marker, b'0' + n as u8, b'\r', b'\n']);
    } else if (10..100).contains(&n) {
        let n = n as u8;
        out.extend_from_slice(&[marker, b'0' + n / 10, b'0' + n % 10, b'\r', b'\n']);
    } else if (100..1000).contains(&n) {
        let n = n as u16;
        out.extend_from_slice(&[
            marker,
            b'0' + (n / 100) as u8,
            b'0' + (n / 10 % 10) as u8,
            b'0' + (n % 10) as u8,
            b'\r',
            b'\n',
        ]);
    } else {
        out.push(marker);
        out.extend_from_slice(itoa::Buffer::new().format(n).as_bytes());
        out.extend_from_slice(b"\r\n");
    }
}
pub(super) fn bulk(out: &mut Vec<u8>, data: &[u8]) {
    out.reserve(data.len() + 15);
    line(out, b'$', data.len() as i64);
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

pub(super) fn encode<const THREE: bool>(reply: &Reply, out: &mut Vec<u8>) {
    use Reply::*;
    match reply {
        Attributed(attrs, value) => {
            if THREE {
                line(out, b'|', attrs.len() as i64);
                pairs(attrs, out, b"", encode::<THREE>);
            }
            encode::<THREE>(value, out);
        }
        BlobError(b) => aggregate::blob_error::<THREE>(b, out),
        Chunked(chunks) => aggregate::chunks::<THREE>(chunks, out),
        Streamed(value) => aggregate::streamed::<THREE>(value, out),
        Protocol(two, three) => encode::<THREE>(if THREE { three } else { two }, out),
        Double(n) => {
            let number = double_text(*n);
            if THREE {
                out.push(b',');
                out.extend_from_slice(number.as_bytes());
                out.extend_from_slice(b"\r\n");
            } else {
                bulk(out, number.as_bytes());
            }
        }
        Scored(items) => {
            line(out, b'*', (items.len() * if THREE { 1 } else { 2 }) as i64);
            for (member, score) in items {
                if THREE {
                    line(out, b'*', 2);
                }
                bulk(out, member);
                encode::<THREE>(&Double(*score), out);
            }
        }
        Bulk(b) => bulk(out, b),
        Bool(b) if THREE => out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" }),
        Bool(b) => line(out, b':', i64::from(*b)),
        BigNumber(value) if THREE => text_line(out, b'(', value),
        Verbatim(tag, value) if THREE => {
            line(out, b'=', (value.len() + 4) as i64);
            out.extend_from_slice(tag);
            out.push(b':');
            out.extend_from_slice(value);
            out.extend_from_slice(b"\r\n");
        }
        BigNumber(value) | Verbatim(_, value) => bulk(out, value),
        Simple(s) => {
            out.push(b'+');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        Status(s) => text_line(out, b'+', s.as_bytes()),
        Error(s) => text_line(out, b'-', s.as_bytes()),
        Int(n) => line(out, b':', *n),
        Null | NullArray => out.extend_from_slice(if THREE {
            b"_\r\n"
        } else if matches!(reply, NullArray) {
            b"*-1\r\n"
        } else {
            b"$-1\r\n"
        }),
        Map(entries) | Streams(entries) => {
            let nested = !THREE && matches!(reply, Streams(_));
            if THREE {
                line(out, b'%', entries.len() as i64);
            } else {
                line(
                    out,
                    b'*',
                    (entries.len() * if nested { 1 } else { 2 }) as i64,
                );
            }
            pairs(
                entries,
                out,
                if nested { b"*2\r\n" } else { b"" },
                encode::<THREE>,
            );
        }
        Array(items) | Set(items) | Push(items) => {
            let marker = match reply {
                Set(_) if THREE => b'~',
                Push(_) if THREE => b'>',
                _ => b'*',
            };
            line(out, marker, items.len() as i64);
            elements(items, out, encode::<THREE>);
        }
    }
}

fn text_line(out: &mut Vec<u8>, marker: u8, value: &[u8]) {
    out.push(marker);
    out.extend(
        value
            .iter()
            .map(|&b| if matches!(b, b'\r' | b'\n') { b' ' } else { b }),
    );
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_short_decimal_prefix_matches_the_checked_reader() {
        let check = |bytes: &[u8]| {
            let (mut actual, mut reference) = (0, 0);
            let fast = decimal(bytes, &mut actual, b'$').map_err(|e| e.kind());
            let full = long_decimal(&bytes[1..], &mut reference).map_err(|e| e.kind());
            assert_eq!((fast, actual), (full, reference), "{bytes:?}");
        };
        for number in 0..=1000 {
            for length in [format!("{number}"), format!("{number:03}")] {
                let field = format!("${length}\r\n$1\r\n");
                for cut in 1..=field.len() {
                    check(&field.as_bytes()[..cut]);
                }
            }
        }
        for sample in [b"$1\r\n\x00\xff", b"$22\r\n\0", b"$333\r\n"] {
            for i in 1..sample.len() {
                for byte in 0..=255 {
                    let mut field = *sample;
                    field[i] = byte;
                    check(&field);
                }
            }
        }
    }
}
