use super::*;

#[test]
fn scores_round_at_binary64_boundaries() {
    for (text, expected) in [
        ("0x1.00000000000008p0", 1.0),
        (
            "0x1.000000000000080001p0",
            f64::from_bits(1.0f64.to_bits() + 1),
        ),
        ("0x1.fffffp-1075", f64::from_bits(1)),
        ("0x1.fffffffffffffp1023", f64::MAX),
        ("0x0p999999", 0.0),
        ("-0x1p-1074", -f64::from_bits(1)),
    ] {
        assert_eq!(score(text.as_bytes()).unwrap(), expected, "{text}");
    }
    for text in ["nan", "1e-999", "0x1p-1075", "0x1p1024", "0x...", "0x1p+"] {
        assert!(score(text.as_bytes()).is_err(), "{text}");
    }
}

fn call(db: &mut Db, op: Op, args: &[&'static str]) -> Result<Reply> {
    db.run(
        op,
        &args
            .iter()
            .map(|s| Bytes::from_static(s.as_bytes()))
            .collect::<Vec<_>>(),
        10,
    )
}

#[test]
fn combination_reports_the_command_with_no_sources() {
    let mut db = Db::new(8, "epoch".into());
    for op in [
        Op::Zunion,
        Op::Zinter,
        Op::Zdiff,
        Op::Zintercard,
        Op::Zunionstore,
        Op::Zinterstore,
        Op::Zdiffstore,
    ] {
        for count in ["0", "-1"] {
            let args: &[&str] = if matches!(op, Op::Zunionstore | Op::Zinterstore | Op::Zdiffstore)
            {
                &["dest", count, "key"]
            } else {
                &[count, "key"]
            };
            assert_eq!(
                call(&mut db, op, args).unwrap_err(),
                format!(
                    "ERR at least 1 input key is needed for '{}' command",
                    op.name().to_ascii_lowercase()
                )
            );
        }
    }
}

#[test]
fn random_member_validates_reply_width_before_key_lookup() {
    let mut db = Db::new(8, "epoch".into());
    call(&mut db, Op::Set, &["string", "value"]).unwrap();
    call(&mut db, Op::Zadd, &["sorted", "1", "member"]).unwrap();
    for key in ["missing", "sorted", "string"] {
        for count in ["-4611686018427387904", "4611686018427387904"] {
            assert_eq!(
                call(&mut db, Op::Zrandmember, &[key, count, "WITHSCORES"]).unwrap_err(),
                "ERR value is out of range"
            );
        }
        assert_eq!(
            call(&mut db, Op::Zrandmember, &[key, "-9223372036854775808"]).unwrap_err(),
            "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807"
        );
    }
    for count in ["-4611686018427387903", "4611686018427387903"] {
        assert_eq!(
            call(&mut db, Op::Zrandmember, &["missing", count, "WITHSCORES"]).unwrap(),
            Reply::Array(vec![])
        );
    }
}

#[test]
fn sorted_set_keeps_history_and_updates_both_indices() {
    let mut db = Db::new(128, Bytes::from_static(b"epoch"));
    call(&mut db, Op::Zadd, &["r", "8", "b", "8", "a"]).unwrap();
    let old = db.sorted(&Bytes::from_static(b"r")).unwrap();
    assert_eq!(
        call(&mut db, Op::Zadd, &["r", "CH", "9", "a", "4", "a"]).unwrap(),
        Reply::Int(2)
    );
    let revision = db.data.revision;
    assert!(call(&mut db, Op::Zadd, &["r", "11", "a", "nan", "bad"]).is_err());
    assert_eq!(db.data.revision, revision);
    assert_eq!(
        call(&mut db, Op::Zrank, &["r", "a", "WITHSCORE"]).unwrap(),
        Reply::Array(vec![Reply::Int(0), Reply::Double(4.0)])
    );
    assert_eq!(old.order[0], (Bytes::from_static(b"a"), 8.0));
    assert_eq!(old.order[1], (Bytes::from_static(b"b"), 8.0));
    assert_eq!(
        call(&mut db, Op::Zremrangebyrank, &["r", "-2", "-1"]).unwrap(),
        Reply::Int(2)
    );
    assert_eq!(
        call(&mut db, Op::Type, &["r"]).unwrap(),
        Reply::Simple("none")
    );
}

#[test]
fn store_operations_handle_aliased_sources_and_expiration() {
    let mut db = Db::new(32, Bytes::from_static(b"epoch"));
    call(&mut db, Op::Zadd, &["z", "1", "a", "2", "b"]).unwrap();
    call(&mut db, Op::Sadd, &["s", "b", "c"]).unwrap();
    call(&mut db, Op::Pexpireat, &["z", "3000"]).unwrap();
    assert_eq!(
        call(
            &mut db,
            Op::Zinterstore,
            &["z", "2", "s", "z", "WEIGHTS", "-1", "4"]
        )
        .unwrap(),
        Reply::Int(1)
    );
    assert_eq!(call(&mut db, Op::Pttl, &["z"]).unwrap(), Reply::Int(-1));
    assert_eq!(
        call(&mut db, Op::Zscore, &["z", "b"]).unwrap(),
        Reply::Double(7.0)
    );
    assert_eq!(
        call(
            &mut db,
            Op::Zunion,
            &["3", "z", "z", "s", "AGGREGATE", "COUNT", "WITHSCORES"]
        )
        .unwrap(),
        Reply::Scored(vec![
            (Bytes::from_static(b"c"), 1.0),
            (Bytes::from_static(b"b"), 3.0)
        ])
    );
    assert_eq!(
        call(&mut db, Op::Zdiffstore, &["z", "2", "z", "z"]).unwrap(),
        Reply::Int(0)
    );
    assert_eq!(
        call(&mut db, Op::Type, &["z"]).unwrap(),
        Reply::Simple("none")
    );
}

#[test]
fn snapshot_rejects_duplicate_or_unordered_members() {
    let a = Bytes::from_static(b"a");
    let b = Bytes::from_static(b"b");
    for rows in [
        vec![(a.clone(), f64::NAN)],
        vec![(a.clone(), 1.0), (a.clone(), 2.0)],
        vec![(b, 3.0), (a, 2.0)],
    ] {
        assert!(SortedSet::try_from(Vector::from(rows)).is_err());
    }
}

#[test]
fn compact_and_indexed_sets_keep_the_snapshot_row_sequence() {
    let order: Vector<Row> = vec![
        (Bytes::from_static(b"0"), f64::NEG_INFINITY),
        (Bytes::from_static(b"01"), -0.0),
        (Bytes::from_static(b"\x00\xff"), f64::from_bits(1)),
        (Bytes::from_static(b"1"), f64::INFINITY),
    ]
    .into_iter()
    .collect();
    let original = bincode::serialize(&order).unwrap();
    for entries in [0, 128] {
        let mut set: StoredSet = bincode::deserialize(&original).unwrap();
        set.prepare(Limits { entries, value: 64 });
        let encoded = bincode::serialize(&set).unwrap();
        assert_eq!(encoded, original);
        assert_eq!(
            set.score(&Bytes::from_static(b"01")).unwrap().to_bits(),
            (-0.0f64).to_bits()
        );
        assert_eq!(
            set.encoding(),
            if entries == 0 { "skiplist" } else { "listpack" }
        );
        let old: Vector<Row> = bincode::deserialize(&encoded).unwrap();
        assert_eq!(old, order);
    }
}

#[test]
fn moved_scores_and_ranges_match_sorted_rows_at_leaf_boundaries() {
    let mut z = SortedSet::default();
    for i in 0..173 {
        z.put(i.to_string().into(), (i % 13) as f64);
    }
    let before = z.clone();
    for (member, score) in [(56, 7.0), (54, 1.0), (121, 99.0), (45, -99.0), (33, 5.0)] {
        z.put(member.to_string().into(), score);
        let mut expected: Vec<_> = z.scores.iter().map(|(k, v)| (k.clone(), *v)).collect();
        expected.sort_unstable_by(compare);
        assert_eq!(z.order.iter().cloned().collect::<Vec<_>>(), expected);
        let mut reversed = expected[31..97].to_vec();
        reversed.reverse();
        assert_eq!(z.slice(31..97, true), reversed);
    }
    assert_eq!(before.scores[&Bytes::from_static(b"121")], 4.0);
}
