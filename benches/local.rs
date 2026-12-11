use rivet_kv::{Bytes, Rivet};
use std::{hint::black_box, num::NonZeroUsize, sync::Arc, time::Instant};

fn report(name: &str, start: Instant, operations: usize) {
    let seconds = start.elapsed().as_secs_f64();
    println!(
        "{name}: {:.2} M ops/s, {:.0} ns/op (mean)",
        operations as f64 / seconds / 1e6,
        seconds * 1e9 / operations as f64
    );
}

fn main() {
    let count = 1_048_576;
    let table = Rivet::new(NonZeroUsize::new(4096).unwrap());
    let keys: Vec<Arc<str>> = (0..1024).map(|i| format!("device-{i}").into()).collect();
    let value = Bytes::from(vec![7; 64]);
    for key in &keys {
        table.put(key.clone(), value.clone());
    }
    let start = Instant::now();
    for i in 0..count {
        black_box(table.get(&keys[i % keys.len()]));
    }
    report("get", start, count);

    let mut readers = [table.subscribe(), table.subscribe()];
    let mut batch = Vec::with_capacity(64);
    let start = Instant::now();
    for i in 0..count {
        table.put(keys[i % keys.len()].clone(), value.clone());
        if i % 64 == 63 {
            for reader in &mut readers {
                assert_eq!(reader.drain_into(&mut batch, 64), Ok(64));
                black_box(&batch);
                batch.clear();
            }
        }
    }
    report("put + two cursor reads, batches of 64", start, count);
}
