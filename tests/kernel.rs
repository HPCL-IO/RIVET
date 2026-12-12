use rivet_kv::{
    Bytes,
    kernel::{Failure, Fault, Item, MAX_FRAME, MAX_ITEMS, Operation::*, Store, Value},
};
use std::num::NonZeroUsize;

fn store() -> Store {
    Store::new(NonZeroUsize::new(3).unwrap(), "epoch".into())
}

#[test]
fn binary_history_duplicate_keys_and_zero_copy_reads() {
    let mut table = store();
    let key = Bytes::from_static(b"\0\x80");
    let item = |op| Item::new(key.clone(), op);
    assert_eq!(table.execute(b"", &[]), Ok(vec![]));
    let values = table
        .execute(
            b"epoch",
            &[
                item(Put("1".into())).at(0),
                item(Add(2)).at(1),
                item(Get).at(2),
                item(Delete).at(2),
                item(Delete).at(0),
                item(Add(-4)).at(0),
                item(Get),
            ],
        )
        .unwrap();
    assert_eq!(
        values.iter().map(|v| v.revision).collect::<Vec<_>>(),
        [1, 2, 2, 3, 0, 4, 4]
    );
    assert_eq!(values[2].value, Value::Bytes("3".into()));
    assert_eq!(values[4].value, Value::Missing);
    assert_eq!(values[6].value, Value::Bytes("-4".into()));
    assert_eq!(table.changes_since(0).err().unwrap().missed, 1);
    let changes: Vec<_> = table.changes_since(1).unwrap().collect();
    assert_eq!(changes.len(), 3);
    assert_eq!(changes[1].value, None);
    assert_eq!(changes[2].key, key);
    assert!(table.changes_since(5).is_err());
    let bytes = Bytes::from(vec![0xa5; 8192]);
    table
        .execute(b"", &[item(Put(Bytes::new())), item(Put(bytes.clone()))])
        .unwrap();
    let reply = table.execute(b"", &[item(Get)]).unwrap();
    let Value::Bytes(v) = &reply[0].value else {
        panic!()
    };
    assert_eq!(v.as_ptr(), table.get(&key).unwrap().value.as_ptr());
    assert_eq!(*v, bytes);
    assert_eq!(reply[0].revision, 6);
}

#[test]
fn rejected_plans_do_not_publish_changes() {
    let mut table = store();
    let put = Item::new("x", Put(i64::MAX.to_string().into()));
    for (op, fault) in [
        (Item::new("x", Add(1)), Fault::Overflow),
        (Item::new("x", Get).at(0), Fault::Conflict),
        (Item::new("x", Dot("short".into())), Fault::Invalid),
    ] {
        assert_eq!(
            table.execute(b"epoch", &[put.clone(), op]),
            Err(Failure { index: 1, fault })
        );
    }
    for bytes in ["+1", "00", "-0", " 1", "1 ", "", "9223372036854775808"] {
        assert_eq!(
            table.execute(
                b"",
                &[Item::new("x", Put(bytes.into())), Item::new("x", Add(0))]
            ),
            Err(Failure {
                index: 1,
                fault: Fault::WrongType
            })
        );
    }
    assert_eq!(
        table.execute(b"", &[put.clone().at(0)]),
        Err(Failure {
            index: 0,
            fault: Fault::Invalid
        })
    );
    assert_eq!(
        table.execute(b"previous", &[put.clone().at(0)]),
        Err(Failure::global(Fault::Conflict))
    );
    assert_eq!(
        table.execute(b"", &vec![put; MAX_ITEMS + 1]),
        Err(Failure::global(Fault::TooLarge))
    );
    assert_eq!(table.revision(), 0);
    assert!(table.get(b"x").is_none());
    assert_eq!(table.changes_since(0).unwrap().count(), 0);
}

#[test]
fn reply_limit_precedes_commit() {
    let mut table = store();
    let v = Bytes::from(vec![7; MAX_FRAME / 2]);
    table
        .execute(b"", &[Item::new("big", Put(v.clone()))])
        .unwrap();
    let read = Item::new("big", Get);
    assert_eq!(
        table.execute(b"", &[Item::new("x", Add(1)), read.clone(), read]),
        Err(Failure {
            index: 2,
            fault: Fault::TooLarge
        })
    );
    assert_eq!(
        table.execute(
            b"",
            &[Item::new("big", Put(v.clone())), Item::new("y", Put(v))]
        ),
        Err(Failure {
            index: 1,
            fault: Fault::TooLarge
        })
    );
    assert_eq!(table.revision(), 1);
    assert!(table.get(b"x").is_none());
    assert!(table.get(b"y").is_none());
}
