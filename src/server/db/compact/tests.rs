use super::*;

#[test]
fn compact_collections_preserve_logical_snapshots_and_shared_reads() {
    let limits = Limits {
        hash_entries: 32,
        set_integers: 32,
        set_entries: 32,
        ..Limits::default()
    };
    let mut hash = HashFields::default();
    let mut set = Members::new();
    for i in 0..80 {
        let key = Bytes::from(i.to_string());
        hash.insert_with(key.clone(), key.clone(), limits);
        set.insert_with(key, limits);
        if !matches!(i, 0 | 31 | 32 | 79) {
            continue;
        }
        let old_hash: HashMap<Bytes, Bytes> =
            bincode::deserialize(&bincode::serialize(&hash).unwrap()).unwrap();
        let old_set: HashSet<Bytes> =
            bincode::deserialize(&bincode::serialize(&set).unwrap()).unwrap();
        let mut restored: HashFields =
            bincode::deserialize(&bincode::serialize(&old_hash).unwrap()).unwrap();
        let mut restored_set: Members =
            bincode::deserialize(&bincode::serialize(&old_set).unwrap()).unwrap();
        restored.prepare(limits);
        restored_set.prepare(limits);
        assert_eq!((old_hash.len(), old_set.len()), (i + 1, i + 1));
        assert_eq!(restored.encoding(), hash.encoding());
        assert_eq!(restored_set.encoding(), set.encoding());
        assert!(restored.iter().all(|(k, v)| hash.get(&k) == Some(v)));
        assert!(restored_set.iter().all(|k| set.contains(&k)));
        let (mut changed_hash, mut changed_set) = (hash.clone(), set.clone());
        assert!(hash.ptr_eq(&changed_hash) && set.ptr_eq(&changed_set));
        let first = Bytes::from_static(b"0");
        changed_hash.remove(&first);
        changed_set.remove(&first);
        assert!(hash.contains_key(&first) && set.contains(&first));
    }
}

#[test]
fn indexed_set_memory_tracks_snapshots_and_set_operations() {
    fn check(s: &Members) {
        assert_eq!(s.encoding(), "hashtable");
        assert_eq!(
            s.memory(),
            64 + s.iter().map(|k| 48 + k.len() as u64).sum::<u64>()
        );
    }
    let limits = Limits {
        set_entries: 0,
        set_integers: 0,
        ..Limits::default()
    };
    let mut left = Members::seeded(b"a", 3, limits);
    for key in ["a", "abcdefgh", "abcdefgh", ""] {
        left.insert_with(key.into(), limits);
        check(&left);
    }
    let old = left.clone();
    left.remove(&Bytes::from_static(b"abcdefgh"));
    check(&left);
    check(&old);
    let mut right = left.union(old, limits);
    right.retain(|k| !k.is_empty());
    check(&right);
    let mut restored: Members = bincode::deserialize(&bincode::serialize(&right).unwrap()).unwrap();
    check(&restored);
    restored.prepare(limits);
    check(&restored);
    assert_eq!(right.memory(), restored.memory());
}

#[test]
fn integers_expand_at_signed_boundaries_and_preserve_binary_members() {
    let mut set = Members::new();
    for (v, width) in [
        (i16::MIN as i64, 2),
        (i16::MAX as i64, 2),
        (i32::MAX as i64, 4),
        (i32::MIN as i64, 4),
        (i64::MIN, 8),
        (i64::MAX, 8),
    ] {
        let value = Bytes::from(v.to_string());
        assert!(set.insert(value.clone()).is_none());
        assert!(set.insert(value).is_some());
        let Members::Int(ref ints) = set else {
            panic!("numeric members must stay packed")
        };
        assert_eq!(ints.raw().len(), 8 + width * ints.len());
        assert!(ints.iter().is_sorted());
    }
    let old = set.clone();
    for value in [b"00".as_slice(), b"-0", b"+1", b"", b"\x00\xff"] {
        assert!(set.insert(Bytes::from_static(value)).is_none());
    }
    assert_eq!(set.encoding(), "listpack");
    assert_eq!(old.encoding(), "intset");
    assert!(old.iter().all(|key| set.contains(&key)));
}

#[test]
fn packed_hash_deadlines_remain_ordered_and_copy_on_write() {
    let mut values = HashFields::default();
    let mut deadlines = HashMap::new();
    for (field, at) in [("a", 90), ("b", 30), ("c", 0), ("d", 50)] {
        values.insert(field.into(), field.into());
        if at != 0 {
            deadlines.insert(field.into(), at);
        }
    }
    let original = values.clone();
    values.sync_expiry(&deadlines);
    assert_eq!(original.encoding(), "listpack");
    let HashFields::Packed(hash) = &values else {
        panic!("expected compact deadline records")
    };
    assert_eq!(
        hash.iter().map(|(_, _, ttl)| ttl).collect::<Vec<_>>(),
        [30, 50, 90, 0]
    );
    let indexed = values.clone();
    values.insert("b".into(), "changed".into());
    deadlines.remove(b"b".as_slice());
    values.sync_expiry(&deadlines);
    assert_eq!(indexed.get(b"b").as_deref(), Some(b"b".as_slice()));
    values.sync_expiry(&HashMap::new());
    assert_eq!(values.encoding(), "listpackex");
    let HashFields::Packed(hash) = values else {
        panic!("expected compact deadline records")
    };
    assert!(hash.iter().all(|(_, _, ttl)| ttl == 0));
}
