//! Native execution on the full server. The engine lock serializes the
//! snapshot, validation, publication, and persistence of a whole batch.
use super::{Engine, Session};
use crate::kernel::{Failure, Fault, Item, Outcome};
use bytes::Bytes;

impl Engine {
    pub(super) fn execute_native(
        &mut self,
        s: &mut Session,
        db: usize,
        epoch: &Bytes,
        items: &[Item],
        writes: bool,
    ) -> Result<Vec<Outcome>, Failure> {
        let global = Failure::global;
        if db >= 16 {
            return Err(global(Fault::Invalid));
        }
        self.check_native_access(s, db, items)?;
        if let Some(cluster) = &self.cluster {
            if db != 0 {
                return Err(global(Fault::Invalid));
            }
            let keys: Vec<_> = items.iter().map(|item| &item.key).collect();
            if !cluster.accepts_native(&self.dbs[db], &keys) {
                return Err(global(Fault::Unavailable));
            }
        }
        if self.replication.upstream.is_some() && writes {
            return Err(global(Fault::ReadOnly));
        }
        if self.journal_ok().is_err() {
            return Err(global(Fault::Unavailable));
        }
        s.db = db;
        let now = self.now();
        if self.dbs[db].has_expirations() {
            for item in items {
                self.dbs[db].expire_key(&item.key, now)
            }
        }
        // The kernel validates the entire batch before applying any effects.
        // Eviction may affect other databases, so only a configured budget
        // needs cross-table savepoints in addition to the kernel's write plan.
        let before = (writes && self.admin.memory_limit().0 != 0).then(|| self.live_bytes());
        if before.is_some() {
            for table in &mut self.dbs {
                table.begin_transaction()
            }
        }
        let mut result = self.dbs[db].apply_batch(epoch, items);
        if let Some(used) = before {
            if result.is_ok() && self.enforce_memory(used).is_err() {
                result = Err(global(Fault::Capacity))
            }
            for table in &mut self.dbs {
                table.end_transaction(result.is_ok())
            }
        }
        if self.local_commits() && !self.dbs[db].blocked.has_ready() && self.commit_local(db) {
            self.replication.wake();
            return result;
        }
        self.tracking_writer = Some(s.id);
        let mut completed = self.wake_waiters(before.is_some(), db, now);
        let committed = self.commit_waiters(&mut completed);
        self.tracking_writer = None;
        if committed.is_err() {
            for (tx, _) in completed {
                let _ = tx.send((super::Reply::error("MISCONF commit failed"), 0));
            }
            return Err(global(Fault::Unavailable));
        }
        result
    }
}
