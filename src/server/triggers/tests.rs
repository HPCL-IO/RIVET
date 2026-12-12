use super::*;
use crate::server::{Config, Fsync};

const WRITE_TARGET: &[u8] = b"\0asm\x01\0\0\0\
    \x01\x0b\x02\x60\x03\x7f\x7f\x7f\x00\x60\x00\x01\x7e\
    \x02\x0d\x01\x05rivet\x03set\x00\x00\
    \x03\x02\x01\x01\
    \x05\x03\x01\x00\x01\
    \x07\x10\x02\x06memory\x02\x00\x03run\x00\x01\
    \x0a\x0e\x01\x0c\x00\x41\x01\x41\x00\x41\x00\x10\x00\x42\x00\x0b";

fn metric(target: Option<Bytes>) -> Trigger {
    Trigger {
        db: 0,
        owner: "default".into(),
        pattern: "*".into(),
        module: "write_target".into(),
        target,
        pending: VecDeque::new(),
        completed: 0,
        skipped: 0,
        attempts: 0,
        next_attempt: 0,
        error: None,
    }
}

fn record(engine: &Engine, name: &Bytes) -> Trigger {
    Trigger::read(&engine.dbs[TRIGGER_DB].data.entries[name].value).unwrap()
}

#[test]
fn due_source_and_target_are_queued_before_callback_writes() {
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        journal: Some(dir.path().join("changes.log")),
        journal_fsync: Fsync::Always,
        ..Default::default()
    };
    let mut engine = Engine::new(&config).unwrap();
    let source = Bytes::from_static(b"source");
    let target = Bytes::from_static(b"target");
    let name = Bytes::from_static(b"metric");
    engine
        .wasm_command(&[
            "LOAD".into(),
            "write_target".into(),
            "WRITE".into(),
            Bytes::from_static(WRITE_TARGET),
        ])
        .unwrap();
    let past = engine.now() - 1;
    engine.dbs[0].store(&target, Object::string("old".into()), Some(past));
    engine.commit_journal().unwrap();
    metric(Some(target.clone()))
        .write(&mut engine.dbs[TRIGGER_DB], &name)
        .unwrap();

    engine.dbs[0].store(&source, Object::string("value".into()), Some(past));
    engine.commit_journal().unwrap();
    assert_eq!(record(&engine, &name).pending.len(), 1);
    engine.run_trigger().unwrap();
    let queued = record(&engine, &name);
    assert_eq!(
        (queued.completed, queued.skipped, queued.attempts),
        (1, 0, 0)
    );
    let pending: Vec<_> = queued
        .pending
        .iter()
        .map(|event| (event.key.clone(), event.revision, event.deleted))
        .collect();
    assert_eq!(
        pending,
        [(source.clone(), 3, true), (target.clone(), 4, true)]
    );
    assert!(!engine.dbs[0].data.entries.contains_key(&source));
    assert_eq!(
        engine.dbs[0].data.entries[&target].value.reply(),
        Reply::Bulk(Bytes::new())
    );
    drop(engine);

    let mut restored = Engine::new(&config).unwrap();
    for _ in 0..3 {
        restored.run_trigger().unwrap();
    }
    let state = record(&restored, &name);
    assert_eq!((state.completed, state.skipped, state.attempts), (3, 0, 0));
    assert!(state.pending.is_empty());
}

#[test]
fn a_full_queue_counts_the_expiry_even_when_the_callback_fails() {
    let mut engine = Engine::new(&Config::default()).unwrap();
    let key = Bytes::from_static(b"source");
    let name = Bytes::from_static(b"metric");
    metric(None)
        .write(&mut engine.dbs[TRIGGER_DB], &name)
        .unwrap();
    let past = engine.now() - 1;
    for _ in 0..MAX_PENDING {
        engine.dbs[0].store(&key, Object::string("v".into()), Some(past));
    }
    engine.commit_journal().unwrap();
    assert_eq!(record(&engine, &name).pending.len(), MAX_PENDING);
    engine.run_trigger().unwrap();
    let state = record(&engine, &name);
    assert_eq!(state.pending.len(), MAX_PENDING);
    assert_eq!((state.completed, state.skipped, state.attempts), (0, 1, 1));
    assert_eq!(state.pending[0].revision, 1);
    assert!(state.error.unwrap().contains("not found"));
    assert!(!engine.dbs[0].data.entries.contains_key(&key));
}
