use super::{Db, JournalValue, Object, integer};
use crate::server::{Engine, Reply, search};
use bytes::Bytes;
use std::collections::BTreeSet;
use std::mem::swap;

impl Engine {
    pub(in crate::server) fn swap_databases(
        &mut self,
        first: &[u8],
        second: &[u8],
        now: i64,
    ) -> Result<Reply, &'static str> {
        if self.cluster.is_some() {
            return Err("ERR SWAPDB is not allowed in cluster mode");
        }
        let a = integer(first).map_err(|_| "ERR invalid first DB index")?;
        let b = integer(second).map_err(|_| "ERR invalid second DB index")?;
        if !(0..16).contains(&a) || !(0..16).contains(&b) {
            return Err("ERR DB index is out of range");
        }
        if a == b {
            return Ok(Reply::ok());
        }
        let (lo, hi) = (a.min(b) as usize, a.max(b) as usize);
        let (left, right) = self.dbs.split_at_mut(hi);
        let (a, b) = (&mut left[lo], &mut right[0]);
        if self.active_expire {
            a.expire_due(now, usize::MAX);
            b.expire_due(now, usize::MAX);
        } else {
            // Resolve incoming values observed by WATCH. Other stale entries
            // must move with their deadlines so a later lookup propagates DEL
            // in the destination database.
            for key in a.watches.keys() {
                b.expire_key(key, now);
            }
            for key in b.watches.keys() {
                a.expire_key(key, now);
            }
        }
        let keys: BTreeSet<_> = a
            .data
            .entries
            .keys()
            .chain(b.data.entries.keys())
            .cloned()
            .collect();
        let first_revisions = a.record_exchange(b, &keys);
        let second_revisions = b.record_exchange(a, &keys);
        swap(&mut a.data.entries, &mut b.data.entries);
        swap(&mut a.deadlines, &mut b.deadlines);
        swap(&mut a.due, &mut b.due);
        swap(&mut a.field_due, &mut b.field_due);
        swap(&mut a.series_index, &mut b.series_index);
        swap(&mut a.crdt_keys, &mut b.crdt_keys);
        swap(&mut a.searches, &mut b.searches);
        swap(&mut a.memory_bytes, &mut b.memory_bytes);
        a.assign_exchange_revisions(first_revisions);
        b.assign_exchange_revisions(second_revisions);
        let catalog = &mut self.dbs[search::CATALOG_DB];
        let moving: Vec<_> = catalog
            .data
            .entries
            .iter()
            .filter_map(|(key, entry)| {
                let dest = match usize::from(*key.first()?) {
                    n if n == lo => hi,
                    n if n == hi => lo,
                    _ => return None,
                };
                let mut new_key = key.to_vec();
                new_key[0] = dest as u8;
                Some((key.clone(), Bytes::from(new_key), entry.value.clone()))
            })
            .collect();
        for (old, _, _) in &moving {
            catalog.delete(old);
        }
        for (_, new, value) in moving {
            catalog.store(&new, value, None);
        }
        Ok(Reply::ok())
    }
}
impl Db {
    fn record_exchange(&mut self, incoming: &Db, keys: &BTreeSet<Bytes>) -> Vec<(Bytes, u64)> {
        let mut revisions = Vec::with_capacity(incoming.data.entries.len());
        for key in keys {
            let value = incoming.get(key);
            self.trim_element_history();
            if !matches!(
                (self.get(key), value),
                (
                    None | Some(Object::String(_)),
                    None | Some(Object::String(_))
                )
            ) {
                self.record_elements(key, value, None);
            }
            self.changed(key);
            self.feed_update(key, value);
            let revision = self.data.append(key.clone(), value.cloned());
            if value.is_some() {
                revisions.push((key.clone(), revision));
            }
            for effects in [&mut self.journal_keys, &mut self.replica_keys]
                .into_iter()
                .flatten()
            {
                effects.insert(
                    key.clone(),
                    JournalValue {
                        value: value.cloned(),
                        expires: incoming.deadlines.get(key).copied(),
                    },
                );
            }
        }
        revisions
    }
    fn assign_exchange_revisions(&mut self, revisions: Vec<(Bytes, u64)>) {
        for (key, rev) in revisions {
            self.data.entries.get_mut(&key).unwrap().revision = rev;
            if let Some((_, access)) = self.data.entries.get_with_access(&key)
                && let Some(seen) = access.lock().as_mut()
            {
                seen.moved_to(self.sequence);
            }
        }
    }
}
