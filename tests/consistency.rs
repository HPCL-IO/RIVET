use rivet_kv::Rivet;
use std::{
    num::NonZeroUsize,
    sync::{Arc, Barrier},
    thread,
};

fn table(slots: usize) -> Rivet {
    Rivet::new(NonZeroUsize::new(slots).unwrap())
}

#[test]
fn concurrent_create_and_take_each_have_one_winner() {
    let db = table(8);
    let mut events = db.subscribe();
    for creating in [true, false] {
        let start = Arc::new(Barrier::new(16));
        let winners = thread::scope(|scope| {
            let threads: Vec<_> = (0..16)
                .map(|_| {
                    let (db, start) = (db.clone(), start.clone());
                    scope.spawn(move || {
                        start.wait();
                        if creating {
                            db.create("k", "v").is_ok()
                        } else {
                            db.take("k").is_some()
                        }
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|t| usize::from(t.join().unwrap()))
                .sum::<usize>()
        });
        assert_eq!(winners, 1);
    }
    let mut batch = Vec::new();
    assert_eq!(events.drain_into(&mut batch, 8), Ok(2));
    assert_eq!(batch[0].value.as_deref(), Some(&b"v"[..]));
    assert!(batch[1].value.is_none());
}

#[test]
fn wraparound_reports_gaps_and_snapshot_resumes_consistently() {
    let db = table(3);
    let mut slow = db.subscribe();
    let mut fast = db.subscribe();
    let mut batch = Vec::new();
    for _ in 0..5 {
        let revision = db.put("k", "v");
        assert_eq!(fast.drain_into(&mut batch, 1), Ok(1));
        assert_eq!(batch.last().unwrap().revision, revision);
    }
    let lag = slow.drain_into(&mut batch, 1).unwrap_err();
    assert_eq!((lag.missed, lag.oldest_available), (2, 3));
    assert_eq!(slow.revision(), 0);
    let (snapshot, mut next) = db.snapshot();
    let previous = snapshot["k"].revision;
    assert_eq!(previous, 5);
    db.put("k", "replacement");
    assert!(!db.remove_if_revision("k", previous));
    assert!(db.remove_if_revision("k", 6));
    assert_eq!(next.drain_into(&mut batch, 3), Ok(2));
    assert_eq!(batch.last().unwrap().revision, 7);
    assert!(db.get("k").is_none());
}

#[test]
fn batch_can_span_the_physical_end_of_the_ring() {
    let db = table(3);
    let mut a = db.subscribe();
    let mut b = db.subscribe();
    let mut output = Vec::new();
    for _ in 0..3 {
        db.put("k", "x");
    }
    assert_eq!(a.drain_into(&mut output, 2), Ok(2));
    assert_eq!(b.drain_into(&mut Vec::new(), 3), Ok(3));
    for _ in 0..2 {
        db.put("k", "y");
    }
    assert_eq!(a.drain_into(&mut output, 99), Ok(3));
    assert_eq!(
        output.iter().map(|x| x.revision).collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
    assert_eq!(b.drain_into(&mut Vec::new(), 2), Ok(2));
}
