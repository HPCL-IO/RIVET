use super::*;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed},
    time::Instant,
};

struct CountingAllocator;
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicI64 = AtomicI64::new(0);
static REQUESTED: AtomicI64 = AtomicI64::new(0);
static RETAINED: AtomicI64 = AtomicI64::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() && COUNTING.load(Relaxed) {
            ALLOCATIONS.fetch_add(1, Relaxed);
            REQUESTED.fetch_add(layout.size() as i64, Relaxed);
            RETAINED.fetch_add(layout.size() as i64, Relaxed);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        if COUNTING.load(Relaxed) {
            RETAINED.fetch_sub(layout.size() as i64, Relaxed);
        }
        unsafe { System.dealloc(pointer, layout) }
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let resized = unsafe { System.realloc(pointer, layout, size) };
        if !resized.is_null() && COUNTING.load(Relaxed) {
            ALLOCATIONS.fetch_add(1, Relaxed);
            REQUESTED.fetch_add(size as i64, Relaxed);
            RETAINED.fetch_add(size as i64 - layout.size() as i64, Relaxed);
        }
        resized
    }
}
fn allocations(action: impl FnOnce()) -> [i64; 3] {
    ALLOCATIONS.store(0, Relaxed);
    REQUESTED.store(0, Relaxed);
    RETAINED.store(0, Relaxed);
    COUNTING.store(true, Relaxed);
    action();
    COUNTING.store(false, Relaxed);
    [
        ALLOCATIONS.load(Relaxed),
        REQUESTED.load(Relaxed),
        RETAINED.load(Relaxed),
    ]
}

#[cfg(windows)]
fn resident_bytes() -> i64 {
    #[repr(C)]
    #[derive(Default)]
    struct Counters {
        size: u32,
        page_faults: u32,
        peak_working_set: usize,
        working_set: usize,
        remaining: [usize; 6],
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> isize;
        fn K32GetProcessMemoryInfo(process: isize, counters: *mut Counters, size: u32) -> i32;
    }
    let size = size_of::<Counters>() as u32;
    let mut counters = Counters {
        size,
        ..Default::default()
    };
    let success = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, size) };
    assert_ne!(success, 0);
    counters.working_set as i64
}

#[cfg(target_os = "linux")]
fn resident_bytes() -> i64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let kibibytes = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .unwrap();
    kibibytes
        .split_whitespace()
        .next()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        * 1024
}

fn mix(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}
fn key(index: usize) -> Bytes {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&mix(index as u64).to_le_bytes());
    bytes[8..].copy_from_slice(&mix(index as u64 + 8_888_888).to_le_bytes());
    Bytes::copy_from_slice(&bytes)
}
fn exercise(db: &mut Db, keys: &[[Bytes; 2]], op: Op, iterations: usize) {
    for position in 0..iterations {
        let index = (position * 4051 + 31) & (keys.len() - 1);
        let args = &keys[index][..if op == Op::Set { 2 } else { 1 }];
        black_box(db.run(op, args, 17).unwrap());
    }
}
fn ns_per_command(db: &mut Db, keys: &[[Bytes; 2]], op: Op, iterations: usize) -> f64 {
    let start = Instant::now();
    exercise(db, keys, op, iterations);
    start.elapsed().as_nanos() as f64 / iterations as f64
}

#[test]
fn keyspace_sample() {
    let count: usize = std::env::var("RIVET_IDX_KEYS").unwrap().parse().unwrap();
    assert!(count.is_power_of_two());
    let original = Bytes::from_static(&[121; 64]);
    let replacement = Bytes::from_static(&[122; 64]);
    let mut keys: Vec<_> = (0..count)
        .map(|index| [key(index), original.clone()])
        .collect();
    let before_fill = resident_bytes();
    let mut db = Db::new(4096, Bytes::from_static(b"probe"));
    let fill = allocations(|| {
        for args in &keys {
            black_box(db.run(Op::Set, args, 17).unwrap());
        }
    });
    let after_fill = resident_bytes();
    let iterations = 131_072;
    for op in [Op::Get, Op::Set] {
        exercise(&mut db, &keys, op, iterations.min(count));
    }
    let read_ns = ns_per_command(&mut db, &keys, Op::Get, iterations);
    let write_ns = ns_per_command(&mut db, &keys, Op::Set, iterations);
    let read_allocations = allocations(|| exercise(&mut db, &keys, Op::Get, 4096));
    let write_allocations = allocations(|| exercise(&mut db, &keys, Op::Set, 4096));

    let mut snapshot = None;
    let clone = allocations(|| snapshot = Some(db.data.entries.clone()));
    let snapshot = snapshot.unwrap();
    for args in &mut keys {
        args[1] = replacement.clone();
    }
    let before_cow = resident_bytes();
    let first = allocations(|| {
        black_box(db.run(Op::Set, &keys[0], 18).unwrap());
    });
    let changes = count.min(4096);
    let start = Instant::now();
    let snapshot_allocations = allocations(|| {
        for position in 0..changes {
            let index = (position * 4051 + 31) & (count - 1);
            black_box(db.run(Op::Set, &keys[index], 18).unwrap());
        }
    });
    let snapshot_ns = start.elapsed().as_nanos() as f64 / changes as f64;
    let after_cow = resident_bytes();
    assert_eq!(snapshot.len(), count);
    assert!(
        matches!(&snapshot.get(&keys[0][0]).unwrap().value, Object::String(blob) if blob.read().unwrap()==original)
    );
    assert!(
        matches!(&db.data.entries.get(&keys[0][0]).unwrap().value, Object::String(blob) if blob.read().unwrap()==replacement)
    );
    let sample = serde_json::json!({
        "n": count,
        "obj": size_of::<Object>(),
        "list": size_of::<imbl::Vector<crate::server::tier::Blob>>(),
        "sorted": size_of::<sorted::StoredSet>(),
        "hash": size_of::<HashFields>(),
        "settype": size_of::<Members>(),
        "fill": fill,
        "rss_fill": after_fill - before_fill,
        "get_ns": read_ns,
        "set_ns": write_ns,
        "get_alloc": read_allocations,
        "set_alloc": write_allocations,
        "clone": clone,
        "first": first,
        "snap_write": snapshot_allocations,
        "snap_ns": snapshot_ns,
        "rss_cow": after_cow - before_cow
    });
    println!("KEYSPACE {sample}");
}
