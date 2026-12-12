use super::{MAX_ARGS, Request, bad, named_request};
use bytes::{Buf, Bytes, BytesMut};
use std::io;

pub(super) const MAX_LINE: usize = 64 * 1024;

pub(super) fn skip_empty(buf: &mut BytesMut) {
    let mut discard = 0;
    for (i, &ch) in buf.iter().enumerate() {
        if !ch.is_ascii_whitespace() {
            break;
        }
        if ch == b'\n' {
            discard = i + 1;
        }
    }
    buf.advance(discard);
}

pub(crate) fn split_arguments(line: Bytes) -> io::Result<Vec<Bytes>> {
    let mut args = Vec::new();
    let mut i = 0;
    while i < line.len() {
        if line[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if args.len() == MAX_ARGS {
            return Err(bad());
        }
        let begin = i;
        while i < line.len() && !line[i].is_ascii_whitespace() && !matches!(line[i], b'\'' | b'"') {
            i += 1;
        }
        if i == line.len() || line[i].is_ascii_whitespace() {
            args.push(line.slice(begin..i));
            continue;
        }
        let mut word = line[begin..i].to_vec();
        let quote = line[i];
        i += 1;
        loop {
            let c = *line
                .get(i)
                .ok_or_else(|| super::invalid("unbalanced quotes in request"))?;
            i += 1;
            if c == quote {
                if line.get(i).is_some_and(|b| !b.is_ascii_whitespace()) {
                    return Err(super::invalid("unbalanced quotes in request"));
                }
                break;
            }
            if c != b'\\' {
                word.push(c);
                continue;
            }
            let next = *line
                .get(i)
                .ok_or_else(|| super::invalid("unbalanced quotes in request"))?;
            if quote == b'\'' && next != b'\'' {
                word.push(c);
                continue;
            }
            i += 1;
            if quote == b'"'
                && next == b'x'
                && let Some(hex) = line.get(i..i + 2)
                && hex.iter().all(u8::is_ascii_hexdigit)
            {
                let value = u8::from_str_radix(std::str::from_utf8(hex).unwrap(), 16).unwrap();
                word.push(value);
                i += 2;
            } else {
                word.push(match next {
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'b' => 8,
                    b'a' => 7,
                    v => v,
                });
            }
        }
        args.push(word.into());
    }
    Ok(args)
}

pub(super) fn parse(line: Bytes) -> io::Result<Request> {
    let mut words = split_arguments(line)?.into_iter();
    Ok(named_request(words.next().ok_or_else(bad)?, words))
}
#[cfg(test)]
mod tests {
    use crate::protocol::{Op, request};
    use bytes::{Bytes, BytesMut};
    #[test]
    fn quoted_inline_command_survives_fragmentation_and_empty_frames() {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(b"*0\r\n \t\r\nSET 'key with spaces' \"v\\n\\x00");
        assert!(request(&mut buf, false).unwrap().is_none());
        buf.extend_from_slice(b"x\"\r\nGET 'key with spaces'\r\n");
        let set = request(&mut buf, false).unwrap().unwrap();
        assert_eq!(set.op, Op::Set);
        assert_eq!(
            set.args.as_slice(),
            &[
                Bytes::from_static(b"key with spaces"),
                Bytes::from_static(b"v\n\0x")
            ]
        );
        assert_eq!(request(&mut buf, false).unwrap().unwrap().op, Op::Get);
        assert!(buf.is_empty());
    }
}
