#![allow(dead_code)]

#[path = "baseline/wire.rs"]
mod baseline;
#[path = "candidate/wire.rs"]
mod candidate;

use std::{hint::black_box, time::Instant};

const COUNT: usize = 128;
const REPEAT: usize = 16384;

fn workload(case: &str, native: bool) -> (Vec<u8>, usize) {
    let mut data = Vec::new();
    let mut checksum = 0;
    for i in 0..COUNT {
        let (write, key, value) = match case {
            "set" => (true, 16, 64),
            "get" => (false, 16, 0),
            "set256" => (true, 16, 256),
            "mixed" => (i % 3 != 0, i * 23 % 43, i * 113 % 1101),
            _ => unreachable!(),
        };
        let start = data.len();
        if native {
            data.extend_from_slice(if write { &[3, 0, 2] } else { &[2, 0, 1] });
        } else {
            data.extend_from_slice(if write {
                b"*3\r\n$3\r\nSeT\r\n"
            } else {
                b"*2\r\n$3\r\nGet\r\n"
            });
        }
        for len in [key, value].into_iter().take(1 + usize::from(write)) {
            if native {
                data.extend_from_slice(&(len as u32).to_be_bytes());
            } else {
                data.extend_from_slice(format!("${len}\r\n").as_bytes());
            }
            checksum += data.len() - start;
            data.extend((0..len).map(|pos| (i * 13 + pos) as u8));
            checksum += data.len() - start;
            if !native {
                data.extend_from_slice(b"\r\n");
            }
        }
    }
    (data, checksum)
}

macro_rules! reader {
    ($name:ident) => {
        #[inline(never)]
        fn $name(data: &[u8], native: bool) -> usize {
            let mut check = 0;
            let mut pos = 0;
            while pos < data.len() {
                let frame = $name::string_frame(&data[pos..], native).unwrap().unwrap();
                check +=
                    frame.key.start + frame.key.end + frame.value.map_or(0, |v| v.start + v.end);
                pos += frame.end;
            }
            check
        }
    };
}
reader!(baseline);
reader!(candidate);

fn main() {
    for (case, native) in [
        ("set", false),
        ("get", false),
        ("set256", false),
        ("mixed", false),
        ("mixed", true),
    ] {
        let (data, expected) = workload(case, native);
        for run in 0..=16 {
            for side in [0, 1] {
                let first = (run % 4 == 1) || (run % 4 == 0);
                let new = first == (side == 1);
                let read = if new { candidate } else { baseline };
                let mut total = 0;
                let start = Instant::now();
                for _ in 0..REPEAT {
                    total += black_box(read(black_box(&data), black_box(native)));
                }
                let elapsed = start.elapsed().as_nanos();
                assert_eq!(total, expected * REPEAT);
                if run != 0 {
                    let label = if new { "candidate" } else { "baseline" };
                    let wire = if native { "rvt" } else { "resp" };
                    println!(
                        "{wire} {case} {run} {label} {} {elapsed} {total}",
                        COUNT * REPEAT
                    );
                }
            }
        }
    }
}
