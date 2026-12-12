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
    assert!(db.heat.is_empty());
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
    assert!(!db.heat.contains_key(&key));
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
