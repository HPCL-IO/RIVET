use super::{Bytes, Db, Object};
use crate::{Change, Entry};
use std::collections::HashMap;

pub(super) struct Savepoint {
    revision: u64,
    expired_keys: u64,
    expired_subkeys: u64,
    dirty_adjustment: i128,
    feed: Option<super::cdc::History>,
    private_floor: u64,
    memory_bytes: Option<u64>,
    pending_invalidations: usize,
    pending_events: usize,
    previous_journal: Option<HashMap<Bytes, super::JournalValue>>,
    elements: super::elements::ElementLog,
    previous_replica: Option<HashMap<Bytes, super::JournalValue>>,
    searches: super::search::Indexes,
    series_index: super::series::LabelIndex,
    crdt_keys: imbl::OrdSet<Bytes>,
    pub(super) detached_access: HashMap<Bytes, super::super::memory::Access>,
    previous: HashMap<Bytes, (Option<Entry<Object>>, Option<i64>)>,
    overwritten: Vec<Change<Bytes, Object>>,
    pub(super) changes: Vec<Bytes>,
}

impl Db {
    pub(in crate::server) fn in_transaction(&self) -> bool {
        self.transaction.is_some()
    }
    pub(in crate::server) fn transaction_changed(&self) -> bool {
        self.transaction
            .as_ref()
            .is_some_and(|tx| self.data.revision != tx.revision)
    }
    pub(in crate::server) fn transaction_touched(&self, k: &Bytes) -> bool {
        self.transaction
            .as_ref()
            .is_some_and(|tx| tx.previous.contains_key(k))
    }
    pub(in crate::server) fn key_revision(&self, key: &Bytes) -> u64 {
        self.visible_entry(key).map_or(0, |e| e.revision)
    }
    pub(in crate::server) fn begin_transaction(&mut self) {
        debug_assert!(self.transaction.is_none());
        self.transaction = Some(Savepoint {
            revision: self.data.revision,
            expired_keys: self.expired_keys,
            expired_subkeys: self.expired_subkeys,
            dirty_adjustment: self.dirty_adjustment,
            feed: self.feed.clone(),
            private_floor: self.private_floor,
            memory_bytes: self.memory_bytes,
            pending_invalidations: self.invalidations.as_ref().map_or(0, Vec::len),
            pending_events: self.key_events.as_ref().map_or(0, Vec::len),
            previous_journal: self.journal_keys.as_mut().map(std::mem::take),
            elements: self.element_log.clone(),
            previous_replica: self.replica_keys.as_mut().map(std::mem::take),
            searches: self.searches.clone(),
            series_index: self.series_index.clone(),
            crdt_keys: self.crdt_keys.clone(),
            detached_access: HashMap::new(),
            previous: HashMap::new(),
            overwritten: Vec::new(),
            changes: Vec::new(),
        });
    }
    pub(super) fn capture_value(&mut self, key: &Bytes) {
        if let Some(tx) = &mut self.transaction {
            tx.previous.entry(key.clone()).or_insert_with(|| {
                (
                    self.data.entries.get(key).cloned(),
                    self.deadlines.get(key).copied(),
                )
            });
        }
    }
    pub(super) fn capture(&mut self, key: &Bytes) {
        self.capture_value(key);
        if let Some(tx) = &mut self.transaction
            && self.data.events.len() == self.data.capacity
            && let Some(first) = self.data.events.front()
            && first.revision <= tx.revision
        {
            tx.overwritten.push(first.clone());
        }
    }
    pub(in crate::server) fn end_transaction(&mut self, commit: bool) {
        let mut tx = self.transaction.take().unwrap();
        for (previous, destination) in [
            (tx.previous_journal, &mut self.journal_keys),
            (tx.previous_replica, &mut self.replica_keys),
        ] {
            let Some(mut previous) = previous else {
                continue;
            };
            if commit && let Some(current) = destination.take() {
                previous.extend(current);
            }
            *destination = Some(previous);
        }
        if commit {
            for k in tx.changes {
                self.changed(&k);
            }
        } else {
            self.expired_keys = tx.expired_keys;
            self.expired_subkeys = tx.expired_subkeys;
            self.dirty_adjustment = tx.dirty_adjustment;
            self.memory_bytes = tx.memory_bytes;
            if let Some(events) = &mut self.key_events {
                events.truncate(tx.pending_events);
            }
            if let Some(pending) = &mut self.invalidations {
                pending.truncate(tx.pending_invalidations);
            }
            self.element_log = tx.elements;
            self.searches = tx.searches;
            self.series_index = tx.series_index;
            self.crdt_keys = tx.crdt_keys;
            for (key, (old, ttl)) in tx.previous {
                self.set_deadline(&key, ttl);
                if let Some(at) = self.get(&key).and_then(Object::first_field_deadline) {
                    self.field_due.remove(&(at, key.clone()));
                }
                if let Some(at) = old
                    .as_ref()
                    .and_then(|entry| entry.value.first_field_deadline())
                {
                    self.field_due.insert((at, key.clone()));
                }
                match old {
                    Some(entry) => {
                        let hash = self.data.entries.hash(&key);
                        self.data.entries.put(
                            &key,
                            hash,
                            entry,
                            tx.detached_access.remove(&key),
                            None,
                        );
                    }
                    None => {
                        self.data.entries.remove(&key);
                    }
                }
            }
            while self
                .data
                .events
                .back()
                .is_some_and(|v| v.revision > tx.revision)
            {
                self.data.events.pop_back();
            }
            for event in tx.overwritten.into_iter().rev() {
                self.data.events.push_front(event);
            }
            self.data.revision = tx.revision;
            self.feed = tx.feed;
            self.private_floor = tx.private_floor;
        }
    }
}
