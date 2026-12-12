#![cfg(all(feature = "client", feature = "server"))]
use bytes::BytesMut;
use rivet_kv::{
    client::encode_request,
    protocol::{Op, request},
};

fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn randomized_frames_preserve_arguments_across_fragmentation() {
    let mut state = 0x4f35_290a_6749_2cd1;
    for _ in 0..20_000 {
        let op = Op::ALL[next(&mut state) as usize % Op::ALL.len()];
        let args: Vec<Vec<u8>> = (0..next(&mut state) % 9)
            .map(|_| {
                (0..next(&mut state) % 32)
                    .map(|_| next(&mut state) as u8)
                    .collect()
            })
            .collect();
        let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
        let mut native = Vec::new();
        encode_request(op, &args, &mut native).unwrap();
        let mut resp = format!("*{}\r\n", args.len() + 1).into_bytes();
        for arg in std::iter::once(op.name().as_bytes()).chain(args.iter().copied()) {
            resp.extend(format!("${}\r\n", arg.len()).as_bytes());
            resp.extend(arg);
            resp.extend(b"\r\n");
        }
        for (wire, binary) in [(native, true), (resp, false)] {
            let cut = next(&mut state) as usize % wire.len();
            let mut stream = BytesMut::from(&wire[..cut]);
            assert!(request(&mut stream, binary).unwrap().is_none());
            assert_eq!(&stream[..], &wire[..cut]);
            stream.extend_from_slice(&wire[cut..]);
            let actual = request(&mut stream, binary).unwrap().unwrap();
            assert_eq!(actual.op, op);
            assert!(
                actual
                    .args
                    .iter()
                    .map(|b| b.as_ref())
                    .eq(args.iter().copied())
            );
            assert!(stream.is_empty());

            let mut varied = wire;
            let index = next(&mut state) as usize % varied.len();
            varied[index] ^= next(&mut state) as u8;
            let mut stream = BytesMut::from(varied.as_slice());
            if let Ok(None) = request(&mut stream, binary) {
                assert_eq!(stream.as_ref(), varied);
            }
        }
    }
}
