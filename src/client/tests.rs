use super::*;
use std::{hint::black_box, io::Cursor, time::Instant};

struct Memory<'a> {
    data: Cursor<&'a [u8]>,
    chunk: usize,
    interrupted: bool,
    writes: usize,
}

impl Read for Memory<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if std::mem::take(&mut self.interrupted) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let len = out.len().min(self.chunk);
        self.data.read(&mut out[..len])
    }
}

impl Write for Memory<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.writes += data.len();
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn connection(data: &[u8], chunk: usize) -> NativeClient<Memory<'_>> {
    NativeClient::open(Memory {
        data: Cursor::new(data),
        chunk,
        interrupted: true,
        writes: 0,
    })
    .unwrap()
}

#[test]
fn fragmented_nested_replies_and_lossy_text() {
    let data = [
        5, 0, 0, 0, 3, 6, 0, 0, 0, 1, 1, 0, 0, 0, 2, 79, 75, 4, 0, 0, 0, 3, 0, 255, 1, 7, 0, 0, 0,
        1, 0, 8, 0, 0, 0, 2, 3, 255, 255, 255, 255, 255, 255, 255, 254, 2, 0, 0, 0, 2, 255, 120, 1,
        0, 0, 0, 0,
    ];
    for chunk in 1..=data.len() {
        let mut c = connection(&data, chunk);
        assert_eq!(
            c.receive().unwrap(),
            Reply::Array(vec![
                Reply::Map(vec![(
                    Reply::Status("OK".into()),
                    Reply::Bulk(Bytes::from_static(&[0, 255, 1]))
                )]),
                Reply::Set(vec![Reply::Null]),
                Reply::Push(vec![Reply::Int(-2), Reply::Error("\u{fffd}x".into())]),
            ])
        );
        assert_eq!(c.receive().unwrap(), Reply::Status(String::new()));
        assert_eq!(
            c.receive().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}

#[test]
fn truncated_and_rejected_replies_preserve_stream_position() {
    for &chunk in &[1usize, 2, 4, 32768] {
        let mut c = connection(&[0, 4, 4, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 42], chunk);
        assert_eq!(c.receive().unwrap(), Reply::Null);
        let e = c.receive().unwrap_err();
        assert_eq!(
            (e.kind(), e.to_string()),
            (io::ErrorKind::InvalidData, "reply too large".into())
        );
        assert_eq!(c.receive().unwrap(), Reply::Int(42));
        for data in [
            &[1, 0, 0][..],
            &[4, 0, 1, 0, 0, 1, 2, 3][..],
            &[3, 0, 0][..],
        ] {
            let mut c = connection(data, chunk);
            let e = c.receive().unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
        }
        let mut c = connection(&[250, 0], chunk);
        assert_eq!(c.receive().unwrap_err().to_string(), "invalid reply tag");
        assert_eq!(c.receive().unwrap(), Reply::Null);
    }
}

#[test]
fn large_bulk_does_not_hold_following_replies() {
    let payload: Vec<u8> = (0..65553).map(|n| (n * 31) as u8).collect();
    let mut data = vec![4];
    data.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    data.extend_from_slice(&payload);
    data.extend_from_slice(&[4, 0, 0, 0, 1, 99, 0]);
    for chunk in [7, 32767, 32768, 65536] {
        let mut c = connection(&data, chunk);
        assert_eq!(
            c.receive().unwrap(),
            Reply::Bulk(Bytes::copy_from_slice(&payload))
        );
        let short = c.receive().unwrap();
        assert_eq!(short, Reply::Bulk(Bytes::from_static(b"c")));
        assert_eq!(c.receive().unwrap(), Reply::Null);
        drop(c);
        assert_eq!(short, Reply::Bulk(Bytes::from_static(b"c")));
    }
}

#[test]
fn container_guards_keep_the_original_error() {
    let mut nested = [5, 0, 0, 0, 1].repeat(33);
    nested.push(0);
    let mut c = connection(&nested, 32768);
    assert_eq!(c.receive().unwrap_err().to_string(), "reply limit exceeded");
    assert_eq!(c.receive().unwrap(), Reply::Null);
    for tag in 5..=8 {
        let data = [tag, 0, 16, 0, 1, 0];
        let mut c = connection(&data, 1);
        assert_eq!(c.receive().unwrap_err().to_string(), "too many reply items");
        assert_eq!(c.receive().unwrap(), Reply::Null);
    }
}

#[cfg(windows)]
fn thread_cycles() -> u64 {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentThread() -> *mut std::ffi::c_void;
        fn QueryThreadCycleTime(thread: *mut std::ffi::c_void, cycles: *mut u64) -> i32;
    }
    let mut cycles = 0;
    unsafe {
        assert_ne!(QueryThreadCycleTime(GetCurrentThread(), &mut cycles), 0);
    }
    cycles
}

#[test]
#[ignore]
fn checked_pipeline_measurement() {
    for (case, length, count) in [
        ("status", 2, 131072),
        ("1KiB", 1024, 8192),
        ("64KiB", 65536, 256),
    ] {
        let status = case == "status";
        let frames = if status { 64 } else { 128 };
        let mut data = Vec::with_capacity((length + 5) * frames);
        let mut seed = 17u32;
        for _ in 0..frames {
            data.push(if status { 1 } else { 4 });
            data.extend_from_slice(&(length as u32).to_be_bytes());
            for _ in 0..length {
                seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                let b = (seed >> 24) as u8;
                data.push(if status { b'A' + b % 26 } else { b });
            }
        }
        let full = data.repeat(count / frames);
        let mut c = connection(&full, usize::MAX);
        let args = [b"k".as_slice()];
        let commands = vec![(Op::Get, args.as_slice()); 64];
        let mut elapsed = Duration::ZERO;
        #[cfg(windows)]
        let mut cycles = 0u64;
        for batch in 0..count / 64 {
            #[cfg(windows)]
            let before = thread_cycles();
            let start = Instant::now();
            let result = black_box(c.pipeline(black_box(&commands)).unwrap());
            elapsed += start.elapsed();
            #[cfg(windows)]
            {
                cycles += thread_cycles() - before;
            }
            for (i, reply) in result.iter().enumerate() {
                let first = ((batch * 64 + i) % frames) * (length + 5) + 5;
                let bytes = match (status, reply) {
                    (true, Reply::Status(s)) => s.as_bytes(),
                    (false, Reply::Bulk(b)) => b.as_ref(),
                    _ => panic!("Unexpected reply"),
                };
                assert_eq!(bytes, &data[first..first + length]);
            }
        }
        assert_eq!(c.io.get_ref().writes, 4 + 8 * count);
        println!("checked {case} {count} {}", elapsed.as_nanos());
        #[cfg(windows)]
        println!("cycles {case} {count} {cycles}");
    }
}
