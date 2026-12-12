use super::*;
use std::collections::HashMap;

#[test]
fn command_index_checks_the_complete_case_insensitive_name() {
    let mut known: HashMap<_, _> = Op::ALL
        .iter()
        .map(|op| (op.name().to_ascii_lowercase().into_bytes(), *op))
        .collect();
    known.insert(b"slaveof".to_vec(), Op::Replicaof);
    for (name, op) in &known {
        assert_eq!(Op::parse(name), *op);
        for i in 0..name.len() {
            for ch in [name[i].to_ascii_uppercase(), 0, b'?', b'.', 0xff] {
                let mut candidate = name.clone();
                candidate[i] = ch;
                let expected = known
                    .get(&candidate.to_ascii_lowercase())
                    .copied()
                    .unwrap_or(Op::Unknown);
                assert_eq!(Op::parse(&candidate), expected);
            }
        }
    }
    assert_eq!(Op::parse(&[b'A'; 1000]), Op::Unknown);
}

#[test]
fn framed_lengths_and_binary_arguments_survive_every_fragment_boundary() {
    let resp = b"*000000000003\r\n$3\r\nsEt\r\n$0\r\n\r\n$10\r\n0123\0\r\n789\r\n";
    let native = b"\0\0\x03\0\0\0\x03sEt\0\0\0\0\0\0\0\x0a0123\0\r\n789";
    for (frame, binary) in [(resp.as_slice(), false), (native.as_slice(), true)] {
        for cut in 0..frame.len() {
            let mut input = BytesMut::from(&frame[..cut]);
            assert!(request(&mut input, binary).unwrap().is_none());
            assert_eq!(&input[..], &frame[..cut]);
            input.extend_from_slice(&frame[cut..]);
            input.extend_from_slice(b"next frame");
            let decoded = request(&mut input, binary).unwrap().unwrap();
            assert_eq!(decoded.op, Op::Set);
            assert_eq!(
                decoded.args.iter().map(Bytes::as_ref).collect::<Vec<_>>(),
                [b"".as_slice(), b"0123\0\r\n789"]
            );
            assert_eq!(&input[..], b"next frame");
        }
    }
    for frame in [
        b"*0000000000003\r\n".as_slice(),
        b"*00\r\n",
        b"*2\r\n$1a\r\n",
        b"*2\r\n$3\r\nGET\n\r",
        b"*1\r\n$16777216\r\n",
        b"*4097\r\n",
    ] {
        let mut input = BytesMut::from(frame);
        assert!(request(&mut input, false).is_err());
        assert_eq!(&input[..], frame);
    }
    let mut input = BytesMut::from(b"*1\r\n$5\r\nx.y\xffZ\r\n".as_slice());
    let extension = request(&mut input, false).unwrap().unwrap();
    assert_eq!(extension.op, Op::Rvextension);
    assert_eq!(extension.args[0].as_ref(), b"x.y\xffZ");
}

#[test]
fn bulk_replies_append_the_exact_frame_at_decimal_boundaries() {
    for size in [0, 1, 9, 10, 99, 100, 999, 1000] {
        let data = Bytes::from(vec![0xa5; size]);
        for format in [Format::Resp2, Format::Resp3, Format::Native] {
            let mut actual = vec![0xff];
            let mut expected = actual.clone();
            if format == Format::Native {
                expected.push(4);
                expected.extend_from_slice(&(size as u32).to_be_bytes());
                expected.extend_from_slice(&data);
            } else {
                expected.extend_from_slice(format!("${size}\r\n").as_bytes());
                expected.extend_from_slice(&data);
                expected.extend_from_slice(b"\r\n");
            }
            encode(&Reply::Bulk(data.clone()), format, &mut actual);
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn empty_final_arguments_release_the_receive_allocation() {
    let native = [Op::Echo as u8, 0, 1, 0, 0, 0, 0];
    for (binary, frame) in [
        (true, native.as_slice()),
        (false, b"*2\r\n$4\r\nECHO\r\n$0\r\n\r\n".as_slice()),
    ] {
        let mut input = BytesMut::with_capacity(4096);
        input.extend_from_slice(frame);
        let result = request(&mut input, binary).unwrap().unwrap();
        assert_eq!(result.op, Op::Echo);
        assert!(result.args[0].is_empty());
        assert!(input.try_reclaim(4096));
    }
}
