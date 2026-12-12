#![cfg(feature = "rvt2")]

use std::{
    io::{self, IoSlice, Read, Write},
    net::{TcpListener, TcpStream},
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
    thread,
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use rivet_kv::{kernel::Store, rvt2::*};
use tokio::io::{AsyncReadExt, AsyncWrite};

fn batch(id: u64, items: Vec<Item>) -> Request {
    Request {
        id,
        database: 0xabcd,
        command: Command::Batch {
            epoch: Bytes::new(),
            items,
        },
    }
}

fn request_bytes(request: &Request) -> Vec<u8> {
    let mut out = Vec::new();
    encode_request(request, &mut out).unwrap();
    out
}

fn all_ops() -> Request {
    Request {
        id: u64::MAX,
        database: u16::MAX,
        command: Command::Batch {
            epoch: Bytes::from_static(b"\x00epoch\xff"),
            items: vec![
                Item::new("", Operation::Get),
                Item::new("put", Operation::Put(Bytes::from_static(b"\0\xff"))).at(0),
                Item::new("del", Operation::Delete).at(u64::MAX),
                Item::new("add", Operation::Add(i64::MIN)),
                Item::new("dot", Operation::Dot(Bytes::from_static(&[0, 0, 128, 63]))),
            ],
        },
    }
}

#[test]
fn request_golden_and_incremental_parser() {
    let first = batch(
        0x0102030405060708,
        vec![Item::new(Bytes::from_static(&[255, 0]), Operation::Get)],
    );
    let golden = [
        0, 0, 0, 28, 1, 2, 3, 4, 5, 6, 7, 8, 0xab, 0xcd, 2, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 2, 255, 0,
    ];
    assert_eq!(request_bytes(&first), golden);
    for req in [
        first,
        all_ops(),
        batch(9, Vec::new()),
        Request {
            id: 0,
            database: 3,
            command: Command::Auth {
                user: Bytes::from_static(b"\0"),
                password: Bytes::from_static(b"abc\xff\r\n"),
            },
        },
    ] {
        let encoded = request_bytes(&req);
        for n in 0..encoded.len() {
            let mut buf = BytesMut::from(&encoded[..n]);
            assert_eq!(decode(&mut buf).unwrap(), None);
            assert_eq!(buf.as_ref(), &encoded[..n]);
            let meta = frame_meta(&buf).unwrap();
            assert_eq!(meta, (n >= 16).then_some((encoded.len(), req.database)));
            buf.extend_from_slice(&encoded[n..]);
            buf.extend_from_slice(&encoded);
            assert_eq!(decode(&mut buf).unwrap(), Some(req.clone()));
            assert_eq!(decode(&mut buf).unwrap(), Some(req.clone()));
            assert!(buf.is_empty());
        }
    }
}

#[test]
fn input_fields_share_the_network_buffer() {
    let mut original = BytesMut::from(request_bytes(&all_ops()).as_slice());
    let start = original.as_ptr() as usize;
    let end = start + original.len();
    let req = decode(&mut original).unwrap().unwrap();
    let Command::Batch { epoch, items } = req.command else {
        panic!("batch expected")
    };
    let inside = |bytes: &Bytes| {
        !bytes.is_empty()
            && (start..end).contains(&(bytes.as_ptr() as usize))
            && bytes.as_ptr() as usize + bytes.len() <= end
    };
    assert!(inside(&epoch));
    assert!(inside(&items[1].key));
    let Operation::Put(payload) = &items[1].op else {
        panic!("put expected")
    };
    assert!(inside(payload));
}

fn invalid_request(bytes: &[u8]) {
    assert_eq!(
        decode(&mut BytesMut::from(bytes)).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn request_malformed_fields_and_limits() {
    for len in [0, 15, MAX_FRAME + 1, u32::MAX as usize] {
        invalid_request(&(len as u32).to_be_bytes());
    }
    let base = request_bytes(&batch(0, vec![Item::new("key", Operation::Get)]));
    for (offset, val) in [
        (14, 9),
        (15, 1),
        (16, 1),
        (19, 2),
        (20, 77),
        (21, 2),
        (22, 255),
    ] {
        let mut bad = base.clone();
        bad[offset] = val;
        invalid_request(&bad);
    }
    let mut extra = base.clone();
    extra[3] += 1;
    extra.push(0);
    invalid_request(&extra);
    let too_many = batch(0, vec![Item::new("", Operation::Get); MAX_ITEMS + 1]);
    let mut out = vec![0x44];
    assert_eq!(
        encode_request(&too_many, &mut out).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(out, [0x44]);
    let at_limit = batch(
        0,
        vec![Item::new(
            "",
            Operation::Put(Bytes::from(vec![0x51; MAX_FRAME - 30])),
        )],
    );
    let encoded = request_bytes(&at_limit);
    assert_eq!(encoded.len(), MAX_FRAME);
    let mut input = BytesMut::from(&encoded[..]);
    assert_eq!(decode(&mut input).unwrap().as_ref(), Some(&at_limit));
    let mut too_big = at_limit;
    if let Command::Batch { items, .. } = &mut too_big.command {
        items[0].key = Bytes::from_static(b"k")
    }
    assert!(encode_request(&too_big, &mut out).is_err());
    assert_eq!(out, [0x44]);
}

#[derive(Default)]
struct ShortWriter {
    bytes: Vec<u8>,
    calls: usize,
    vectored: bool,
    vector_calls: usize,
    target: usize,
    borrowed: bool,
    stopped: bool,
}

impl ShortWriter {
    fn write_some(&mut self, cx: &Context<'_>, slices: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        self.calls += 1;
        if self.stopped {
            return Poll::Ready(Ok(0));
        }
        if self.calls % 13 == 1 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if self.calls % 17 == 2 {
            return Poll::Ready(Err(io::ErrorKind::Interrupted.into()));
        }
        let limit = 37;
        let mut written = 0;
        for part in slices {
            self.borrowed |= part.as_ptr() as usize == self.target;
            let count = (limit - written).min(part.len());
            self.bytes.extend_from_slice(&part[..count]);
            written += count;
            if written == limit {
                break;
            }
        }
        Poll::Ready(Ok(written))
    }
}

impl AsyncWrite for ShortWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.write_some(cx, &[IoSlice::new(bytes)])
    }
    fn is_write_vectored(&self) -> bool {
        self.vectored
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slices: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.vector_calls += 1;
        assert!(slices.len() <= 16);
        self.write_some(cx, slices)
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn vectored_and_scalar_handles_short_writes_and_borrows_payloads() {
    let large = Bytes::from(vec![197; 1031]);
    let mut results = vec![
        Outcome {
            revision: 0,
            value: Value::Missing,
        },
        Outcome {
            revision: 1,
            value: Value::Written,
        },
        Outcome {
            revision: 2,
            value: Value::Deleted,
        },
        Outcome {
            revision: 3,
            value: Value::Integer(-17),
        },
        Outcome {
            revision: 4,
            value: Value::Float(-3.75),
        },
        Outcome {
            revision: 5,
            value: Value::Bytes(Bytes::from_static(b"\xff\0")),
        },
    ];
    for i in 0..27 {
        results.push(Outcome {
            revision: i + 6,
            value: Value::Bytes(large.clone()),
        })
    }
    let response = Response {
        id: 52,
        epoch: Bytes::from_static(b"v1"),
        result: Ok(results),
    };
    let mut raw = Vec::new();
    for vectored in [true, false] {
        let mut out = ShortWriter {
            vectored,
            target: large.as_ptr() as usize,
            ..ShortWriter::default()
        };
        write_response(&mut out, &response).await.unwrap();
        assert_eq!(out.vector_calls > 0, vectored);
        assert!(out.borrowed);
        let size = 18 + 2 + 9 * 3 + 17 * 2 + 13 + 2 + 27 * (13 + large.len());
        assert_eq!(
            u32::from_be_bytes(out.bytes[..4].try_into().unwrap()) as usize,
            size
        );
        assert_eq!(out.bytes.len(), size);
        if vectored {
            raw = out.bytes
        } else {
            assert_eq!(out.bytes, raw)
        }
    }
    let mut input = BytesMut::from(raw.as_slice());
    let start = input.as_ptr() as usize;
    assert_eq!(decode_response(&mut input).unwrap(), Some(response.clone()));
    assert!(input.is_empty());
    let mut fragmented = BytesMut::new();
    for chunk in raw[..raw.len() - 1].chunks(67) {
        fragmented.extend_from_slice(chunk);
        assert_eq!(decode_response(&mut fragmented).unwrap(), None);
    }
    fragmented.extend_from_slice(&raw[raw.len() - 1..]);
    fragmented.extend_from_slice(&raw);
    let second_start = fragmented.as_ptr() as usize;
    let decoded = decode_response(&mut fragmented).unwrap().unwrap();
    let Value::Bytes(bytes) = &decoded.result.as_ref().unwrap()[6].value else {
        panic!("blob expected")
    };
    assert!((second_start..second_start + raw.len()).contains(&(bytes.as_ptr() as usize)));
    assert_eq!(
        decode_response(&mut fragmented).unwrap(),
        Some(response.clone())
    );
    assert_ne!(start, 0);
    let mut stopped = ShortWriter {
        stopped: true,
        vectored: true,
        ..ShortWriter::default()
    };
    assert_eq!(
        write_response(&mut stopped, &response)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::WriteZero
    );
}

#[tokio::test]
async fn golden_responses_and_fault_codes() {
    let faults = [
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
    for (i, fault) in faults.into_iter().enumerate() {
        let index = if i % 2 == 0 { usize::MAX } else { i };
        let response = Response {
            id: 0,
            epoch: Bytes::new(),
            result: Err(Failure { index, fault }),
        };
        let mut raw = Vec::new();
        write_response(&mut raw, &response).await.unwrap();
        let mut golden = vec![0, 0, 0, 21, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0];
        golden.extend_from_slice(&(index as u32).to_be_bytes());
        golden.push(i as u8 + 1);
        assert_eq!(raw, golden);
        assert_eq!(
            decode_response(&mut BytesMut::from(&raw[..])).unwrap(),
            Some(response)
        );
    }
    let response = Response {
        id: 0,
        epoch: Bytes::new(),
        result: Ok(vec![Outcome {
            revision: 42,
            value: Value::Float(1.0),
        }]),
    };
    let mut raw = Vec::new();
    write_response(&mut raw, &response).await.unwrap();
    let golden = [
        0, 0, 0, 35, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 42, 5, 63, 240,
        0, 0, 0, 0, 0, 0,
    ];
    assert_eq!(raw, golden);
    for (pos, change) in [(12, 2), (13, 1), (14, 1), (17, 3), (26, 9), (27, 127)] {
        let mut bad = raw.clone();
        bad[pos] = change;
        assert!(decode_response(&mut BytesMut::from(&bad[..])).is_err());
    }
    let mut out = vec![1];
    let too_big = Response {
        id: 0,
        epoch: Bytes::new(),
        result: Ok(vec![Outcome {
            revision: 0,
            value: Value::Bytes(Bytes::from(vec![0; MAX_FRAME - 30])),
        }]),
    };
    assert_eq!(
        write_response(&mut out, &too_big).await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(out, [1]);
}

#[test]
fn client_pipelines_real_atomic_batches_and_drains_large_replies() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket.set_nonblocking(true).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .unwrap()
            .block_on(async {
                let mut socket = tokio::net::TcpStream::from_std(socket).unwrap();
                let mut magic = [0; 4];
                socket.read_exact(&mut magic).await.unwrap();
                assert_eq!(&magic, MAGIC);
                let mut pending = BytesMut::new();
                let mut store = Store::new(
                    NonZeroUsize::new(128).unwrap(),
                    Bytes::from_static(b"epoch"),
                );
                loop {
                    while let Some(req) = decode(&mut pending).unwrap() {
                        let (epoch, result) = match req.command {
                            Command::Auth { user, password } => {
                                assert_eq!(
                                    (&user[..], &password[..]),
                                    (&b"default"[..], &b"secret"[..])
                                );
                                (Bytes::new(), Ok(Vec::new()))
                            }
                            Command::Batch { epoch, items }
                            | Command::ClusterBatch { epoch, items } => {
                                (store.epoch().clone(), store.execute(&epoch, &items))
                            }
                        };
                        write_response(
                            &mut socket,
                            &Response {
                                id: req.id,
                                epoch,
                                result,
                            },
                        )
                        .await
                        .unwrap();
                    }
                    if socket.read_buf(&mut pending).await.unwrap() == 0 {
                        break;
                    }
                }
                assert!(pending.is_empty());
            });
    });
    let socket = TcpStream::connect(addr).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut client = Client::from_stream(socket).unwrap();
    assert!(
        client
            .auth(0, "default", "secret")
            .unwrap()
            .result
            .unwrap()
            .is_empty()
    );
    let epoch = client.batch(0, Bytes::new(), vec![]).unwrap().epoch;
    assert_eq!(epoch, Bytes::from_static(b"epoch"));
    let payloads = (0..24)
        .map(|n| Bytes::from(vec![n; 256 * 1024]))
        .collect::<Vec<_>>();
    let mut requests = payloads
        .iter()
        .enumerate()
        .map(|(i, bytes)| {
            batch(
                i as u64,
                vec![
                    Item::new("key", Operation::Put(bytes.clone())),
                    Item::new("key", Operation::Get),
                ],
            )
        })
        .collect::<Vec<_>>();
    requests.insert(
        5,
        Request {
            id: 9,
            database: 0xabcd,
            command: Command::Batch {
                epoch,
                items: vec![
                    Item::new("untouched", Operation::Put(Bytes::new())),
                    Item::new("key", Operation::Delete).at(9999),
                ],
            },
        },
    );
    let replies = client.pipeline(&requests).unwrap();
    for (i, reply) in replies.into_iter().enumerate() {
        assert_eq!(reply.id, requests[i].id);
        if i == 5 {
            assert_eq!(
                reply.result.unwrap_err(),
                Failure {
                    index: 1,
                    fault: Fault::Conflict
                }
            );
        } else {
            let rows = reply.result.unwrap();
            assert_eq!(rows[0].value, Value::Written);
            assert_eq!(rows[0].revision, rows[1].revision);
            assert_eq!(
                rows[1].value,
                Value::Bytes(payloads[if i > 5 { i - 1 } else { i }].clone())
            );
        }
    }
    assert_eq!(
        client.get(0, "untouched").unwrap().result.unwrap()[0].value,
        Value::Missing
    );
    assert!(client.pipeline(&[]).unwrap().is_empty());
    let mut invalid = batch(0, Vec::new());
    if let Command::Batch { epoch, .. } = &mut invalid.command {
        *epoch = Bytes::from(vec![0; MAX_EPOCH + 1]);
    }
    assert!(
        client
            .pipeline(&[
                batch(
                    1,
                    vec![Item::new("untouched", Operation::Put(Bytes::new()))]
                ),
                invalid
            ])
            .is_err()
    );
    assert_eq!(
        client.get(0, "untouched").unwrap().result.unwrap()[0].value,
        Value::Missing
    );
    drop(client);
    server.join().unwrap();
}

#[test]
fn client_rejects_uncorrelated_or_incomplete_replies_and_closes() {
    for shortened in [false, true] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = [0; 24];
            socket.read_exact(&mut request).unwrap();
            assert_eq!(&request[..4], MAGIC);
            let wrong = [0, 0, 0, 18, 0, 0, 0, 0, 0, 0, 0, 55, 0, 0, 0, 0, 0, 0];
            socket
                .write_all(if shortened { &wrong[..17] } else { &wrong })
                .unwrap();
        });
        let mut client = Client::connect(address).unwrap();
        let req = batch(44, Vec::new());
        let result = client.request(&req).unwrap_err();
        assert_eq!(
            result.kind(),
            if shortened {
                io::ErrorKind::UnexpectedEof
            } else {
                io::ErrorKind::InvalidData
            }
        );
        assert_eq!(
            client.request(&req).unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        peer.join().unwrap();
    }
}

#[test]
fn blocking_exchange_flushes_and_leaves_the_next_response_unread() {
    struct Stream {
        received: std::io::Cursor<Vec<u8>>,
        sent: Vec<u8>,
        flushed: bool,
    }
    impl Read for Stream {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            assert!(self.flushed);
            let n = out.len().min(3);
            Read::read(&mut self.received, &mut out[..n])
        }
    }
    impl Write for Stream {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.flushed = false;
            let n = bytes.len().min(2);
            self.sent.extend_from_slice(&bytes[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.flushed = true;
            Ok(())
        }
    }
    let success = [0, 0, 0, 18, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0];
    let mut stream = Stream {
        received: std::io::Cursor::new(success.repeat(2)),
        sent: Vec::new(),
        flushed: false,
    };
    let request = batch(1, vec![]);
    let expected = request_bytes(&request);
    assert_eq!(exchange(&mut stream, &request).unwrap().result, Ok(vec![]));
    assert_eq!(stream.sent, expected);
    assert_eq!(stream.received.position(), success.len() as u64);
    assert_eq!(
        exchange(&mut stream, &batch(2, vec![])).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn cluster_kind_keeps_the_batch_fields_and_has_a_distinct_tag() {
    let local = batch(0, vec![Item::new("binary", Operation::Get).at(8)]);
    let mut bytes = request_bytes(&local);
    let Command::Batch { epoch, items } = local.command else {
        unreachable!()
    };
    let request = Request {
        command: Command::ClusterBatch { epoch, items },
        ..local
    };
    bytes[14] = 3;
    assert_eq!(request_bytes(&request), bytes);
    assert_eq!(
        decode(&mut BytesMut::from(bytes.as_slice())).unwrap(),
        Some(request)
    );
}
