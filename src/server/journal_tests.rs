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
