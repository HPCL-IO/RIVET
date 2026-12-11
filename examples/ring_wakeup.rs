#[cfg(all(target_os = "linux", feature = "uring"))]
fn main() -> std::io::Result<()> {
    use rivet_kv::{Bytes, Rivet, uring};
    use std::num::NonZeroUsize;
    let db = Rivet::new(NonZeroUsize::new(128).unwrap());
    let mut changes = db.subscribe();
    let (mut sender, mut receiver) = uring::channel()?;
    let consumer = std::thread::spawn(move || -> std::io::Result<()> {
        let latest = receiver.wait()?;
        let mut batch = Vec::new();
        assert_eq!(changes.drain_into(&mut batch, 128), Ok(64));
        for (index, change) in batch.iter().enumerate() {
            assert_eq!(change.revision, index as u64 + 1);
            assert_eq!(change.key.as_ref(), "device");
            assert_eq!(change.value.as_deref(), Some([index as u8].as_slice()));
        }
        assert_eq!(batch.last().unwrap().revision, latest);
        Ok(())
    });
    let mut latest = 0;
    for value in 0..64u8 {
        latest = db.put("device", Bytes::copy_from_slice(&[value]));
    }
    sender.notify(latest)?;
    consumer.join().unwrap()?;
    println!("RIVET MSG_RING OK: one notification, 64 ordered changes");
    Ok(())
}

#[cfg(not(all(target_os = "linux", feature = "uring")))]
fn main() {
    eprintln!("ring_wakeup requires Linux and --features uring");
    std::process::exit(1);
}
