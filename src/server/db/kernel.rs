//! Storage bridge for typed operations. No textual command is constructed here.
use super::{Bytes, Db, Object};
use crate::server::{
    memory::{Access, Observation},
    notifications::Cause,
};
use crate::{
    Entry,
    kernel::{self, Failure, Fault, Item, Outcome, Table, Update, retained},
};
use std::time::Instant;

struct Batch<'a> {
    db: &'a mut Db,
    started: Instant,
}

impl Db {
    pub(in crate::server) fn apply_batch(
        &mut self,
        epoch: &[u8],
        items: &[Item],
    ) -> Result<Vec<Outcome>, Failure> {
        // All accesses in this commit have one eviction timestamp.
        let mut batch = Batch {
            db: self,
            started: Instant::now(),
        };
        kernel::execute(&mut batch, epoch, items)
    }
}

impl Table for Batch<'_> {
    fn epoch(&self) -> &Bytes {
        self.db.epoch()
    }
    fn revision(&self) -> u64 {
        self.db.data.revision
    }
    fn version(&self, key: &Bytes) -> u64 {
        self.db.key_revision(key)
    }

    fn read(&mut self, key: &Bytes) -> Result<Option<Entry>, Fault> {
        self.db.sequence = self.db.sequence.wrapping_add(1);
        if self.db.expiry_pause.is_some() && self.db.visible_entry(key).is_none() {
            self.db.key_miss(key);
            return Ok(None);
        }
        let Some((entry, access)) = self.db.data.entries.get_with_access(key) else {
            self.db.key_miss(key);
            return Ok(None);
        };
        let Object::String(blob) = &entry.value else {
            return Err(Fault::WrongType);
        };
        let value = blob.read().map_err(|_| Fault::Unavailable)?;
        Access::observe(&mut access.lock(), self.db.sequence, || self.started);
        Ok(Some(Entry {
            revision: entry.revision,
            value,
        }))
    }

    fn apply(&mut self, key: &Bytes, update: Update<'_>, frame: usize) {
        let replacement = match update {
            Update::Put(v) => {
                let Err([key, value]) = self
                    .db
                    .set_heap_string([retained(key, frame), retained(v, frame)], || self.started)
                else {
                    return;
                };
                Some((key, Object::string(value), None, Cause::Put))
            }
            Update::Add(n) => Some((
                retained(key, frame),
                Object::counter(n),
                self.db.deadlines.get(key).copied(),
                Cause::Add,
            )),
            Update::Delete => None,
        };
        self.db.sequence = self.db.sequence.wrapping_add(1);
        self.db.observation = Some(Observation {
            sequence: self.db.sequence,
            started: Some(self.started),
        });
        let cause = self.db.notice_cause;
        if let Some((key, value, deadline, op)) = replacement {
            self.db.notice_cause = op;
            self.db.store(&key, value, deadline);
        } else {
            self.db.notice_cause = Cause::Delete;
            self.db.delete(key);
        }
        self.db.notice_cause = cause;
        self.db.observation = None;
    }
}
