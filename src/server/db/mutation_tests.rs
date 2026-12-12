use super::*;

fn call(db: &mut Db, op: Op, args: &[&'static str], now: i64) -> Reply {
    let args: Vec<_> = args
        .iter()
        .map(|s| Bytes::from_static(s.as_bytes()))
        .collect();
    db.run(op, &args, now).unwrap()
}

#[test]
fn frequency_tracks_existing_keys_once_per_command() {
    use Op::*;
    let mut db = Db::new(16, "epoch".into());
    let key = Bytes::from_static(b"key");
    call(&mut db, Get, &["key"], 1);
    assert!(db.data.entries.is_empty());
    call(&mut db, Set, &["key", "one"], 1);
    call(&mut db, Set, &["key", "two"], 1);
    call(&mut db, Mget, &["key", "key"], 1);
    assert_eq!(call(&mut db, Set, &["key", "three", "NX"], 1), Reply::Null);
    assert_eq!(
        call(&mut db, ObjectInfo, &["FREQ", "key"], 1),
        Reply::Int(4)
    );

    db.begin_transaction();
    call(&mut db, Del, &["key"], 1);
    call(&mut db, Get, &["key"], 1);
    db.end_transaction(false);
    assert_eq!(
        call(&mut db, ObjectInfo, &["FREQ", "key"], 1),
        Reply::Int(5)
    );
    db.begin_transaction();
    call(&mut db, Del, &["key"], 1);
    db.end_transaction(true);
    assert!(db.data.entries.access(&key).is_none());
    call(&mut db, Set, &["key", "new"], 1);
    assert_eq!(
        call(&mut db, ObjectInfo, &["FREQ", "key"], 1),
        Reply::Int(1)
    );
}

#[test]
fn scalar_replacement_preserves_expiration_and_revision_order() {
    use Op::*;
    let mut db = Db::new(8, "epoch".into());
    let key = Bytes::from_static(b"key");
    call(&mut db, Set, &["key", "first", "PXAT", "120"], 100);
    call(&mut db, Set, &["key", "second", "KEEPTTL"], 110);
    assert_eq!(db.due.first(), Some(&(120, key.clone())));
    db.begin_transaction();
    call(&mut db, Set, &["key", "third"], 110);
    assert!(db.deadlines.is_empty() && db.due.is_empty());
    db.end_transaction(false);
    assert_eq!(db.key_revision(&key), 2);
    call(&mut db, Set, &["key", "fourth"], 120);
    assert_eq!(db.key_revision(&key), 4);
    assert!(db.data.events[2].value.is_none());
    call(&mut db, Set, &["key", "past", "PXAT", "110"], 130);
    assert_eq!(db.data.revision, 6);
    assert!(db.data.events[4].value.is_some() && db.data.events[5].value.is_none());
    assert!(db.deadlines.is_empty() && db.due.is_empty() && db.get(&key).is_none());
}

#[test]
fn scalar_changes_retain_field_deadlines_and_element_history_boundaries() {
    use Op::*;
    let mut db = Db::new(3, "epoch".into());
    let key = Bytes::from_static(b"key");
    call(&mut db, Hset, &["key", "field", "value"], 10);
    call(
        &mut db,
        Hpexpireat,
        &["key", "20", "FIELDS", "1", "field"],
        10,
    );
    db.begin_transaction();
    call(&mut db, Set, &["key", "replacement"], 15);
    assert!(db.field_due.is_empty());
    db.end_transaction(false);
    assert_eq!(db.field_due.first(), Some(&(20, key.clone())));
    assert_eq!(call(&mut db, Hlen, &["key"], 19), Reply::Int(1));
    assert_eq!(call(&mut db, Hlen, &["key"], 20), Reply::Int(0));
    assert!(db.field_due.is_empty());
    call(&mut db, Set, &["key", "replacement"], 20);
    call(&mut db, Del, &["key"], 20);
    call(&mut db, Set, &["other", "value"], 20);
    let element_log = call(&mut db, Rvelemchanges, &["key", "epoch", "3", "10"], 20);
    assert_eq!(
        element_log,
        Reply::Array(vec![Reply::Int(6), Reply::Array(vec![])])
    );
}

#[test]
fn borrowed_reads_preserve_heat_and_defer_expiration_before_touching_the_session() {
    let mut db = Db::new(16, "epoch".into());
    let key = Bytes::from_static(b"\0key\xff");
    db.store(&key, Object::string("value".into()), Some(100));
    let start = db.sequence;
    assert_eq!(db.get_borrowed(&key, 99), Some(Reply::text("value")));
    assert_eq!(db.sequence, start + 1);
    assert_eq!(db.get_borrowed(&key, 100), None);
    assert_eq!(db.sequence, start + 1);
    assert_eq!(
        db.run(Op::Get, std::slice::from_ref(&key), 100),
        Ok(Reply::Null)
    );
    assert_eq!(db.get_borrowed(&key, 101), Some(Reply::Null));
    let before = db.sequence;
    db.begin_transaction();
    assert_eq!(db.get_borrowed(&key, 101), None);
    assert_eq!(db.sequence, before);
    db.end_transaction(false);
}

#[test]
fn key_recreation_preserves_transaction_heat_until_commit_or_rollback() {
    use Op::*;
    for commit in [true, false] {
        let mut db = Db::new(16, "epoch".into());
        call(&mut db, Set, &["source", "a"], 1);
        db.begin_transaction();
        call(&mut db, Del, &["source"], 2);
        call(&mut db, Set, &["other", "b"], 3);
        call(&mut db, Get, &["source"], 4);
        call(&mut db, Set, &["source", "c"], 5);
        call(&mut db, Get, &["source"], 6);
        db.end_transaction(commit);
        assert_eq!(
            call(&mut db, ObjectInfo, &["FREQ", "source"], 7),
            Reply::Int(4)
        );
        assert_eq!(
            call(&mut db, ObjectInfo, &["FREQ", "other"], 8),
            if commit { Reply::Int(1) } else { Reply::Null }
        );
        assert_eq!(
            call(&mut db, Get, &["source"], 9),
            Reply::text(if commit { "c" } else { "a" })
        );
    }
}

#[test]
fn replacing_heap_strings_preserves_snapshot_watch_and_history() {
    use Op::*;
    let mut db = Db::new(2, "epoch".into());
    let key = Bytes::from_static(b"key");
    call(&mut db, Set, &["key", "old"], 0);
    let snapshot = db.data.entries.clone();
    let watch = db.watch(&key, 0);
    call(&mut db, Set, &["key", "new"], 1);
    call(&mut db, Set, &["key", "new"], 2);

    assert!(watch.load(Ordering::Relaxed));
    assert_eq!(snapshot.get(&key).unwrap().revision, 1);
    assert_eq!(
        snapshot.get(&key).unwrap().value.reply(),
        Reply::text("old")
    );
    assert_eq!(db.key_revision(&key), 3);
    assert_eq!(db.data.events.len(), 2);
    for (revision, change) in (2..=3).zip(&db.data.events) {
        assert_eq!(change.revision, revision);
        assert_eq!(change.key, key);
        assert_eq!(change.value.as_ref().unwrap().reply(), Reply::text("new"));
    }
    assert_eq!(
        call(&mut db, ObjectInfo, &["FREQ", "key"], 2),
        Reply::Int(3)
    );
}

#[test]
fn borrowed_heap_value_shares_the_stored_bytes_and_records_one_read() {
    let mut db = Db::new(8, "epoch".into());
    let key = Bytes::from_static(b"key");
    let value = Bytes::from(vec![19; 65536]);
    assert!(db.set_plain(&[key.clone(), value.clone()], 1, None).is_ok());
    assert_eq!(
        db.get_heap_string(&key, 2, Instant::now)
            .unwrap()
            .unwrap()
            .as_ptr(),
        value.as_ptr()
    );
    assert_eq!(db.get_heap_string(b"missing", 3, Instant::now), Some(None));
    assert_eq!(
        call(&mut db, Op::ObjectInfo, &["FREQ", "key"], 4),
        Reply::Int(2)
    );
}

#[test]
fn short_string_rewrites_keep_snapshots_and_retained_revisions_independent() {
    let mut db = Db::new(3, "epoch".into());
    for name in ["one", "two", "three", "four"] {
        call(&mut db, Op::Set, &[name, "seed"], 0);
    }
    let key = Bytes::from_static(b"binary\0key");
    let sizes = [32, 32, 17, 256, 0, 2048, 2049, 32];
    let mut snapshots = Vec::new();
    for (version, size) in sizes.into_iter().enumerate() {
        let value = Bytes::from(vec![version as u8; size]);
        db.set_plain(&[key.clone(), value.clone()], 1, None)
            .unwrap();
        snapshots.push((db.data.entries.clone(), value));
        for (snapshot, expected) in &snapshots {
            assert_eq!(
                snapshot.get(&key).unwrap().value.reply(),
                Reply::Bulk(expected.clone())
            );
        }
        for (change, (_, expected)) in db.data.events.iter().rev().zip(snapshots.iter().rev()) {
            assert_eq!(change.key, key);
            assert_eq!(
                change.value.as_ref().unwrap().reply(),
                Reply::Bulk(expected.clone())
            );
        }
    }
}
#[test]
fn key_pattern_nesting_counts_only_nonterminal_star_groups() {
    assert!(super::match_glob::<1>(b"***a*****", b"xxabc"));
    assert!(super::match_glob::<1>(br"*a\*[*]", b"xxa**"));
    assert!(!super::match_glob::<1>(b"*a*b", b"ab"));
    assert!(super::match_glob::<2>(b"*a*b", b"ab"));
    assert!(super::match_glob::<1>(b"*ab?", b"abracadabraab!"));
    assert!(super::match_glob::<0>(b"***", b"anything"));
    assert!(super::glob(b"*a*b", b"ab"));
    assert!(super::redis_glob(b"*b*", b"abc"));
}
