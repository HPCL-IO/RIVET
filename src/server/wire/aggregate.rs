use super::{Format, Reply, encode_reply, line};
use bytes::{BufMut, Bytes};

pub(super) fn chunks(items: &[Bytes], format: Format, out: &mut Vec<u8>) {
    if format == Format::Resp3 {
        out.extend_from_slice(b"$?\r\n");
        for chunk in items.iter().filter(|v| !v.is_empty()) {
            line(out, b';', chunk.len() as i64);
            out.extend_from_slice(chunk);
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b";0\r\n");
        return;
    }
    let len: usize = items.iter().map(Bytes::len).sum();
    if format == Format::Native {
        out.push(4);
        out.put_u32(len as u32);
    } else {
        line(out, b'$', len as i64);
    }
    for chunk in items {
        out.extend_from_slice(chunk);
    }
    if format == Format::Resp2 {
        out.extend_from_slice(b"\r\n");
    }
}

pub(super) fn streamed(value: &Reply, format: Format, out: &mut Vec<u8>) {
    if format != Format::Resp3 {
        return encode_reply(value, format, out);
    }
    match value {
        Reply::Array(items) | Reply::Set(items) => {
            out.extend_from_slice(if matches!(value, Reply::Set(_)) {
                b"~?\r\n"
            } else {
                b"*?\r\n"
            });
            for item in items {
                encode_reply(item, format, out);
            }
        }
        Reply::Map(items) | Reply::Streams(items) => {
            out.extend_from_slice(b"%?\r\n");
            for (key, item) in items {
                encode_reply(key, format, out);
                encode_reply(item, format, out);
            }
        }
        _ => return encode_reply(value, format, out),
    }
    out.extend_from_slice(b".\r\n");
}

pub(super) fn blob_error(bytes: &[u8], format: Format, out: &mut Vec<u8>) {
    if format == Format::Native {
        return super::native_bytes(out, 2, bytes);
    }
    if format == Format::Resp3 {
        line(out, b'!', bytes.len() as i64);
        out.extend_from_slice(bytes);
    } else {
        out.push(b'-');
        out.extend(
            bytes
                .iter()
                .map(|&b| if matches!(b, b'\r' | b'\n') { b' ' } else { b }),
        );
    }
    out.extend_from_slice(b"\r\n");
}
#[cfg(test)]
mod tests {
    use super::super::*;

    fn encoded(reply: &Reply, format: Format) -> Vec<u8> {
        let mut bytes = vec![];
        encode(reply, format, &mut bytes);
        bytes
    }

    #[test]
    fn preserves_binary_errors_and_metadata_in_resp3() {
        let reply = Reply::Attributed(
            vec![(Reply::text("rev"), Reply::Int(7))],
            Box::new(Reply::BlobError(Bytes::from_static(b"ERR a\r\nb"))),
        );
        assert_eq!(
            encoded(&reply, Format::Resp3),
            b"|1\r\n$3\r\nrev\r\n:7\r\n!8\r\nERR a\r\nb\r\n"
        );
        assert_eq!(encoded(&reply, Format::Resp2), b"-ERR a  b\r\n");
        assert!(reply.error_message().is_some());
    }

    #[test]
    fn streamed_aggregates_preserve_their_shape_across_protocols() {
        let chunks = Reply::Chunked(vec![
            Bytes::from_static(b"ab"),
            Bytes::new(),
            Bytes::from_static(b"c"),
        ]);
        let value = Reply::Streamed(Box::new(Reply::Map(vec![(Reply::text("k"), chunks)])));
        assert_eq!(
            encoded(&value, Format::Resp3),
            b"%?\r\n$1\r\nk\r\n$?\r\n;2\r\nab\r\n;1\r\nc\r\n;0\r\n.\r\n"
        );
        assert_eq!(
            encoded(&value, Format::Resp2),
            b"*2\r\n$1\r\nk\r\n$3\r\nabc\r\n"
        );
        assert_eq!(
            encoded(&value, Format::Native),
            b"\x06\0\0\0\x01\x04\0\0\0\x01k\x04\0\0\0\x03abc"
        );
    }
}
