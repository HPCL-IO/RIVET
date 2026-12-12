#![cfg(all(feature = "client", feature = "server"))]
use bytes::BytesMut;
use rivet_kv::{
    client::encode_request,
    protocol::{Op, request},
};

#[test]
fn incremental_frames_preserve_boundaries_and_binary_bytes() {
    let mut native = Vec::new();
    encode_request(Op::Set, &[b"k\0", b"\xff\r\nv"], &mut native).unwrap();
    let resp = b"*3\r\n$3\r\nSET\r\n$2\r\nk\0\r\n$4\r\n\xff\r\nv\r\n";
    let named = [b"\x00\x00\x03\x00\x00\x00\x03SET".as_slice(), &native[3..]].concat();
    for (wire, mode) in [
        (native.as_slice(), true),
        (named.as_slice(), true),
        (resp.as_slice(), false),
    ] {
        for i in 0..wire.len() {
            let mut b = BytesMut::from(&wire[..i]);
            assert!(request(&mut b, mode).unwrap().is_none());
            assert_eq!(&b[..], &wire[..i]);
            b.extend_from_slice(&wire[i..]);
            b.extend_from_slice(wire);
            for _ in 0..2 {
                let r = request(&mut b, mode).unwrap().unwrap();
                assert_eq!(r.op, Op::Set);
                assert_eq!(&r.args[0][..], b"k\0");
                assert_eq!(&r.args[1][..], b"\xff\r\nv");
            }
            assert!(b.is_empty());
        }
    }
}
#[test]
fn rejects_oversized_requests_before_reading_the_payload() {
    for (frame, native) in [
        (b"*1\r\n$16777217\r\n".as_slice(), false),
        (&[1, 0, 1, 1, 0, 0, 1], true),
    ] {
        assert!(request(&mut BytesMut::from(frame), native).is_err());
    }
}
#[test]
fn native_client_batches_and_decodes_replies() {
    use rivet_kv::{client::NativeClient, protocol::Reply};
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let worker = thread::spawn(move || {
        let (mut c, _) = listener.accept().unwrap();
        let expected = b"RVT\x01\x01\x00\x00\x02\x00\x01\x00\x00\x00\x01k";
        let mut b = vec![0; expected.len()];
        c.read_exact(&mut b).unwrap();
        assert_eq!(b, expected);
        c.write_all(b"\x01\0\0\0\x04PONG\x04\0\0\0\x02\xff\0")
            .unwrap();
    });
    let mut c = NativeClient::connect(addr).unwrap();
    let r = c.pipeline(&[(Op::Ping, &[]), (Op::Get, &[b"k"])]).unwrap();
    assert_eq!(
        r,
        [
            Reply::Status("PONG".into()),
            Reply::Bulk(b"\xff\0".as_slice().into())
        ]
    );
    worker.join().unwrap();
}
