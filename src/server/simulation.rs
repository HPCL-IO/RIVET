use super::{
    db::{Db, Object},
    wire::{Op, Reply},
};
use bytes::Bytes;
use std::collections::BTreeMap;

struct Model {
    db: Db,
    expected: BTreeMap<Bytes, (Bytes, Option<i64>)>,
    now: i64,
    state: u64,
}
impl Model {
    fn draw(&mut self) -> u64 {
        self.state = self
            .state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.state >> 32
    }
    fn step(&mut self) {
        let key: Bytes = format!("k{}", self.draw() % 13).into();
        let member = Bytes::from(self.draw().to_string());
        let ttl = (self.draw().is_multiple_of(7)).then(|| self.now + (self.draw() % 12) as i64 + 1);
        match self.draw() % 4 {
            0 => {
                self.db.delete(&key);
                self.expected.remove(&key);
            }
            1 => {
                self.now += (self.draw() % 4) as i64;
            }
            _ => {
                self.db.store(&key, Object::String(member.clone()), ttl);
                self.expected.insert(key, (member, ttl));
            }
        }
    }
    fn compare(&mut self) {
        self.expected
            .retain(|_, (_, time)| time.is_none_or(|t| t > self.now));
        self.db.expire_due(self.now, usize::MAX);
        assert_eq!(self.expected.len(), self.db.data.entries.len());
        for (k, (v, ttl)) in &self.expected {
            assert_eq!(
                self.db
                    .run(Op::Get, std::slice::from_ref(k), self.now)
                    .unwrap(),
                Reply::Bulk(v.clone())
            );
            assert_eq!(self.db.deadlines.get(k), ttl.as_ref());
        }
        let ring = &self.db.data.events;
        let oldest = self.db.data.revision - ring.len() as u64;
        assert!(
            ring.iter()
                .map(|e| e.revision)
                .eq(oldest + 1..=self.db.data.revision)
        );
    }
}

#[test]
fn seeded_transactions_and_expiration_match_the_reference_model() {
    for seed in 1..=12 {
        let mut model = Model {
            db: Db::new(4, Bytes::from_static(b"simulation")),
            expected: BTreeMap::new(),
            now: 100,
            state: seed,
        };
        for _ in 0..400 {
            model.compare();
            let initial = model.expected.clone();
            let revision = model.db.data.revision;
            model.db.begin_transaction();
            for _ in 0..=model.draw() % 11 {
                model.step()
            }
            let commit = model.draw().is_multiple_of(2);
            model.db.end_transaction(commit);
            if !commit {
                model.expected = initial;
                assert_eq!(model.db.data.revision, revision);
            }
            model.compare();
        }
    }
}
