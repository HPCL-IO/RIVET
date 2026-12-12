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
        b"*1048577\r\n",
    ] {
        let mut input = BytesMut::from(frame);
        assert!(request(&mut input, false).is_err());
        assert_eq!(&input[..], frame);
    }
    let mut partial = BytesMut::from(b"*4097\r\n".as_slice());
    assert!(request(&mut partial, false).unwrap().is_none());
    let mut skipped = BytesMut::from(b"*-16\r\nPING\r\n".as_slice());
    assert_eq!(request(&mut skipped, false).unwrap().unwrap().op, Op::Ping);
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

#[test]
fn string_frames_match_the_general_decoder_at_every_boundary() {
    for (native, frame) in [
        (false, b"*2\r\n$3\r\nGeT\r\n$4\r\nk\0\r\n\r\n".as_slice()),
        (false, b"*3\r\n$3\r\nsET\r\n$0\r\n\r\n$3\r\n\xff\0v\r\n"),
        (true, b"\x02\0\x01\0\0\0\x01k"),
        (true, b"\x03\0\x02\0\0\0\x03a\0b\0\0\0\0"),
    ] {
        for end in 0..frame.len() {
            assert!(string_frame(&frame[..end], native).unwrap().is_none());
            assert!(
                general_request(&mut BytesMut::from(&frame[..end]), native)
                    .unwrap()
                    .is_none()
            );
        }
        let mut input = BytesMut::from(frame);
        input.extend_from_slice(b"next");
        let mut reference = input.clone();
        let bounds = string_frame(&input, native).unwrap().unwrap();
        let actual = bounds.take(&mut input);
        let expected = general_request(&mut reference, native).unwrap().unwrap();
        assert_eq!(actual.op, expected.op);
        assert_eq!(actual.args, expected.args);
        assert_eq!(input, reference);
        assert_eq!(&input[..], b"next");
    }
    for frame in [
        b"*2\r\n$3\r\nGET\r\n$16777216\r\n".as_slice(),
        b"*3\r\n$3\r\nSET\r\n$1\r\nkxx",
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$-2\r\n",
    ] {
        assert!(string_frame(frame, false).is_err());
        assert!(general_request(&mut BytesMut::from(frame), false).is_err());
    }
}

#[test]
fn short_headers_accept_only_exact_case_insensitive_commands() {
    for (prefix, tail) in [
        (b"*2\r\n$3\r\nGeT\r\n", &b"$1\r\nk\r\n"[..]),
        (b"*3\r\n$3\r\nSeT\r\n", &b"$1\r\nk\r\n$1\r\nv\r\n"[..]),
    ] {
        let mut input = [&prefix[..], tail].concat();
        for i in 0..prefix.len() {
            for byte in 0..=255 {
                input[i] = byte;
                let valid = input[..13].eq_ignore_ascii_case(prefix);
                assert_eq!(
                    string_frame(&input, false).unwrap().is_some(),
                    valid,
                    "{input:?}"
                );
            }
            input[i] = prefix[i];
        }
    }
}

#[test]
fn scalar_and_nested_replies_preserve_each_protocols_shape() {
    type Case<'a> = (Reply, &'a [u8], &'a [u8], &'a [u8]);
    let cases: &[Case<'_>] = &[
        (
            Reply::Status("a\rb\n".into()),
            b"+a b \r\n",
            b"+a b \r\n",
            b"\x01\0\0\0\x04a\rb\n",
        ),
        (
            Reply::Protocol(Box::new(Reply::NullArray), Box::new(Reply::Bool(true))),
            b"*-1\r\n",
            b"#t\r\n",
            b"\x03\0\0\0\0\0\0\0\x01",
        ),
        (
            Reply::Verbatim(*b"txt", Bytes::from_static(b"v\r\n")),
            b"$3\r\nv\r\n\r\n",
            b"=7\r\ntxt:v\r\n\r\n",
            b"\x04\0\0\0\x03v\r\n",
        ),
        (
            Reply::Scored(vec![(Bytes::from_static(b"x"), 2.5)]),
            b"*2\r\n$1\r\nx\r\n$3\r\n2.5\r\n",
            b"*1\r\n*2\r\n$1\r\nx\r\n,2.5\r\n",
            b"\x05\0\0\0\x01\x05\0\0\0\x02\x04\0\0\0\x01x\x04\0\0\0\x032.5",
        ),
        (
            Reply::Streams(vec![(Reply::Null, Reply::Push(vec![Reply::Set(vec![])]))]),
            b"*1\r\n*2\r\n$-1\r\n*1\r\n*0\r\n",
            b"%1\r\n_\r\n>1\r\n~0\r\n",
            b"\x06\0\0\0\x01\0\x08\0\0\0\x01\x07\0\0\0\0",
        ),
    ];
    for (reply, two, three, native) in cases {
        for (format, expected) in [
            (Format::Resp2, *two),
            (Format::Resp3, *three),
            (Format::Native, *native),
        ] {
            let mut out = vec![0xff];
            encode(reply, format, &mut out);
            assert_eq!(&out[1..], expected, "{reply:?}");
        }
    }
}
#[cfg(feature = "server")]
#[test]
fn observability_preserves_command_spelling_without_changing_arguments() {
    assert!(Op::ALL.iter().all(|op| op.name().len() <= 64));
    let mut input = BytesMut::from(&b"*2\r\n$3\r\ngEt\r\n$1\r\nk\r\n'SlOwLoG' LEN\r\n"[..]);
    let first = request_named(&mut input, false).unwrap().unwrap();
    assert_eq!(first.case.name(first.op).as_ref(), b"gEt");
    assert_eq!(first.args.as_slice(), &[Bytes::from_static(b"k")]);
    let second = request_named(&mut input, false).unwrap().unwrap();
    assert_eq!(second.case.name(second.op).as_ref(), b"SlOwLoG");
    assert!(input.is_empty());
}
