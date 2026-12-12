use super::wire::{Op, Reply};
use super::{Config, Engine, Fsync, recover_journal};
use bytes::Bytes;
use std::fs;
use tempfile::tempdir;

fn run(engine: &mut Engine, db: usize, op: Op, args: &[&'static [u8]]) -> Reply {
    let args = args
        .iter()
        .map(|s| Bytes::from_static(s))
        .collect::<Vec<_>>();
    let now = engine.now();
    engine.dbs[db].run(op, &args, now).unwrap()
}

#[test]
fn runtime_journal_uses_live_state_and_checkpoints_on_disable() {
    let temp = tempdir().unwrap();
    let cfg = Config {
        snapshot: Some(temp.path().join("state")),
        enable_debug: true,
        ..Default::default()
    };
    let mut e = Engine::new(&cfg).unwrap();
    run(&mut e, 0, Op::Set, &[b"a", b"old"]);
    e.save().unwrap();
    run(&mut e, 0, Op::Set, &[b"a", b"live"]);
    e.appendonly(true).unwrap();
    run(&mut e, 1, Op::Set, &[b"b", b"next"]);
    e.commit_journal().unwrap();
    e.debug_loadaof().unwrap();
    assert_eq!(run(&mut e, 0, Op::Get, &[b"a"]), Reply::text("live"));
    drop(e);
    let mut e = Engine::new(&cfg).unwrap();
    assert!(e.journal.is_some());
    assert_eq!(run(&mut e, 1, Op::Get, &[b"b"]), Reply::text("next"));
    e.appendonly(false).unwrap();
    drop(e);
    let mut e = Engine::new(&cfg).unwrap();
    assert!(e.journal.is_none());
    assert_eq!(run(&mut e, 0, Op::Get, &[b"a"]), Reply::text("live"));
    assert_eq!(run(&mut e, 1, Op::Get, &[b"b"]), Reply::text("next"));
}

#[test]
fn a_torn_transaction_recovers_the_previous_commit_at_every_byte_boundary() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("primary.rvlog");
    let cfg = Config {
        journal: Some(path.clone()),
        journal_fsync: Fsync::No,
        ..Default::default()
    };
    let mut engine = Engine::new(&cfg).unwrap();
    run(&mut engine, 0, Op::Set, &[b"old", b"keep"]);
    assert_eq!(engine.commit_journal().unwrap(), Some(1));
    let boundary = fs::metadata(&path).unwrap().len() as usize;
    run(&mut engine, 0, Op::Del, &[b"old"]);
    run(&mut engine, 2, Op::Set, &[b"new", b"complete"]);
    assert_eq!(engine.commit_journal().unwrap(), Some(2));
    drop(engine);
    let full = fs::read(&path).unwrap();
    let copy = temp.path().join("copy.rvlog");
    let copied = Config {
        journal: Some(copy.clone()),
        ..Default::default()
    };
    for cut in boundary..full.len() {
        fs::write(&copy, &full[..cut]).unwrap();
        let mut restored = Engine::new(&copied).unwrap();
        assert_eq!(restored.journal.as_ref().unwrap().revision, 1, "cut {cut}");
        assert_eq!(
            run(&mut restored, 0, Op::Get, &[b"old"]),
            Reply::text("keep")
        );
        assert_eq!(run(&mut restored, 2, Op::Get, &[b"new"]), Reply::Null);
        assert_eq!(fs::metadata(&copy).unwrap().len() as usize, boundary);
        run(&mut restored, 1, Op::Set, &[b"after", b"restart"]);
        assert_eq!(restored.commit_journal().unwrap(), Some(2));
    }
    let mut restored = Engine::new(&cfg).unwrap();
    assert_eq!(run(&mut restored, 0, Op::Get, &[b"old"]), Reply::Null);
    assert_eq!(
        run(&mut restored, 2, Op::Get, &[b"new"]),
        Reply::text("complete")
    );
    let mut damaged = full;
    damaged[boundary + 17] ^= 1;
    fs::write(&copy, &damaged).unwrap();
    assert!(Engine::new(&copied).is_err());
    assert_eq!(fs::read(&copy).unwrap(), damaged);
}

#[test]
fn journal_bootstraps_once_and_exports_a_transaction_boundary() {
    let temp = tempdir().unwrap();
    let snapshot = temp.path().join("old.rvt");
    let path = temp.path().join("primary.rvlog");
    let cfg = Config {
        snapshot: Some(snapshot.clone()),
        ..Default::default()
    };
    let mut start = Engine::new(&cfg).unwrap();
    run(&mut start, 0, Op::Set, &[b"seed", b"old"]);
    start.save().unwrap();
    drop(start);
    let cfg = Config {
        journal: Some(path.clone()),
        journal_fsync: Fsync::Always,
        ..cfg
    };
    let mut engine = Engine::new(&cfg).unwrap();
    assert!(Engine::new(&cfg).is_err());
    run(&mut engine, 0, Op::Del, &[b"seed"]);
    run(&mut engine, 0, Op::Set, &[b"item", b"one"]);
    engine.commit_journal().unwrap();
    run(&mut engine, 0, Op::Set, &[b"item", b"two"]);
    engine.commit_journal().unwrap();
    assert_eq!(engine.journal.as_ref().unwrap().synced, 2);
    drop(engine);
    let mut latest = Engine::new(&cfg).unwrap();
    assert_eq!(run(&mut latest, 0, Op::Get, &[b"seed"]), Reply::Null);
    assert_eq!(run(&mut latest, 0, Op::Get, &[b"item"]), Reply::text("two"));
    drop(latest);
    for (revision, key, expected) in [
        (0, b"seed".as_slice(), "old"),
        (1, b"item", "one"),
        (2, b"item", "two"),
    ] {
        let output = temp.path().join(format!("restored-{revision}.rvt"));
        recover_journal(&path, revision, &output).unwrap();
        assert!(recover_journal(&path, revision, &output).is_err());
        let mut recovered = Engine::new(&Config {
            snapshot: Some(output),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            run(&mut recovered, 0, Op::Get, &[key]),
            Reply::text(expected)
        );
    }
    let missing = temp.path().join("unavailable.rvt");
    assert!(recover_journal(&path, 99, &missing).is_err());
    assert!(!missing.exists());
}

#[test]
fn encrypted_journal_and_snapshots_require_the_original_key() {
    use super::{encrypt_snapshot, recover_with_key};
    let dir = tempdir().unwrap();
    let clear = dir.path().join("legacy.rvt");
    let protected = dir.path().join("protected.rvt");
    let key = dir.path().join("storage.key");
    let mut raw = [0u8; 32];
    getrandom::fill(&mut raw).unwrap();
    fs::write(&key, raw).unwrap();
    let marker = b"private collection record";
    let value = Bytes::from(marker.repeat(7000));
    let mut source = Engine::new(&Config {
        snapshot: Some(clear.clone()),
        ..Default::default()
    })
    .unwrap();
    source.dbs[0].store(
        &Bytes::from_static(marker),
        super::db::Object::string(value.clone()),
        None,
    );
    source.save().unwrap();
    drop(source);
    encrypt_snapshot(&clear, &protected, &key).unwrap();
    let log = dir.path().join("protected.rvlog");
    let cfg = Config {
        storage_key_file: Some(key.clone()),
        snapshot: Some(protected.clone()),
        journal: Some(log.clone()),
        ..Default::default()
    };
    let mut boot = Engine::new(&cfg).unwrap();
    assert_eq!(
        run(&mut boot, 0, Op::Get, &[marker]),
        Reply::Bulk(value.clone())
    );
    run(&mut boot, 2, Op::Set, &[marker, marker]);
    boot.commit_journal().unwrap();
    drop(boot);
    for path in [&protected, &log] {
        assert!(
            !fs::read(path)
                .unwrap()
                .windows(marker.len())
                .any(|b| b == marker)
        );
    }
    let exported = dir.path().join("revision.rvt");
    recover_with_key(&log, 1, &exported, Some(&key)).unwrap();
    let snapshot_config = Config {
        storage_key_file: Some(key.clone()),
        snapshot: Some(exported.clone()),
        ..Default::default()
    };
    let mut restored = Engine::new(&snapshot_config).unwrap();
    assert_eq!(
        run(&mut restored, 0, Op::Get, &[marker]),
        Reply::Bulk(value)
    );
    assert_eq!(
        run(&mut restored, 2, Op::Get, &[marker]),
        Reply::Bulk(Bytes::from_static(marker))
    );
    drop(restored);
    raw[1] ^= 1;
    fs::write(&key, raw).unwrap();
    assert!(Engine::new(&snapshot_config).is_err());
    assert!(Engine::new(&cfg).is_err());
    raw[1] ^= 1;
    fs::write(&key, raw).unwrap();
    let mut bytes = fs::read(&exported).unwrap();
    bytes.pop();
    fs::write(&exported, bytes).unwrap();
    assert!(Engine::new(&snapshot_config).is_err());
    assert!(
        Engine::new(&Config {
            journal: Some(log),
            ..Default::default()
        })
        .is_err()
    );
    assert!(
        Engine::new(&Config {
            snapshot: Some(clear),
            storage_key_file: Some(key),
            ..Default::default()
        })
        .is_err()
    );
}
