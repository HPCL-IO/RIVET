use super::{Db, Object, Reply};
use bytes::Bytes;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU64, Ordering},
    mpsc::{SyncSender, sync_channel},
};
use tokio::sync::oneshot;

const BATCH_SIZE: usize = 64;

#[derive(Default)]
pub(in crate::server) struct Counters {
    pending: AtomicU64,
    freed: AtomicU64,
}

impl Counters {
    pub(in crate::server) fn reset_stats(&self) {
        self.freed.store(0, Ordering::Relaxed);
    }
    pub(in crate::server) fn counts(&self) -> (u64, u64) {
        (
            self.pending.load(Ordering::Relaxed),
            self.freed.load(Ordering::Relaxed),
        )
    }
}

pub(in crate::server) struct Completion(Option<oneshot::Sender<(Reply, u64)>>);

impl Completion {
    pub(in crate::server) fn start() -> (Arc<Self>, oneshot::Receiver<(Reply, u64)>) {
        let (tx, rx) = oneshot::channel();
        (Arc::new(Self(Some(tx))), rx)
    }
}
impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send((Reply::ok(), 0));
        }
    }
}

struct Job {
    values: Vec<Object>,
    released_keys: u64,
    counters: Arc<Counters>,
    _completion: Option<Arc<Completion>>,
}

fn worker() -> Option<&'static SyncSender<Job>> {
    static WORKER: OnceLock<Option<SyncSender<Job>>> = OnceLock::new();
    WORKER
        .get_or_init(|| {
            let (sender, receiver) = sync_channel::<Job>(64);
            std::thread::Builder::new()
                .name("rivet-lazyfree".into())
                .spawn(move || {
                    for job in receiver {
                        let count = job.released_keys;
                        drop(job.values);
                        job.counters.freed.fetch_add(count, Ordering::Relaxed);
                        job.counters.pending.fetch_sub(count, Ordering::Relaxed);
                    }
                })
                .ok()
                .map(|_| sender)
        })
        .as_ref()
}

fn expensive(value: &Object) -> bool {
    match value {
        Object::Hash(fields) => fields.encoding() == "hashtable" && fields.len() > 64,
        Object::HashWithExpiry(hash) => {
            hash.deadlines.len() > 64
                || (hash.values.encoding() == "hashtable" && hash.values.len() > 64)
        }
        Object::Set(set) => set.encoding() == "hashtable" && set.len() > 64,
        Object::List(list) => list.len() > 64,
        Object::Sorted(set) => set.is_indexed() && set.len() > 64,
        Object::Stream(stream) => stream.release_effort() > 64,
        _ => false,
    }
}

impl Db {
    fn schedule_release(&mut self, values: Vec<Object>, key_removal: bool) {
        if values.is_empty() {
            return;
        }
        let Some(sender) = worker() else { return };
        let counters = self.release_counters.get_or_insert_with(Default::default);
        let count = if key_removal { values.len() as u64 } else { 0 };
        counters.pending.fetch_add(count, Ordering::Relaxed);
        if sender
            .try_send(Job {
                values,
                released_keys: count,
                counters: Arc::clone(counters),
                _completion: self.flush_completion.clone(),
            })
            .is_err()
        {
            counters.pending.fetch_sub(count, Ordering::Relaxed);
        }
    }
    pub(super) fn release_value(&mut self, value: Object) {
        if expensive(&value) {
            self.history_release_until = self.data.revision;
            self.schedule_release(vec![value], true);
        }
    }
    pub(super) fn append_revision(&mut self, key: Bytes, value: Option<Object>) -> u64 {
        if self.history_release_until != 0 && self.data.events.len() == self.data.capacity {
            if self
                .data
                .events
                .front()
                .is_none_or(|event| event.revision > self.history_release_until)
            {
                self.history_release_until = 0;
            } else if let Some(old) = self.data.events.pop_front().and_then(|change| change.value)
                && expensive(&old)
            {
                self.schedule_release(vec![old], false);
            }
        }
        self.data.append(key, value)
    }
    pub(super) fn clear_keys(&mut self, asynchronous: bool) {
        if let Some(pending) = &mut self.invalidations {
            pending.push(None);
        }
        let blocking = self.flush_completion.is_some();
        let asynchronous = asynchronous || blocking;
        let keys: Vec<_> = self.data.entries.keys().cloned().collect();
        let mut batch = Vec::new();
        for key in keys {
            if let Some(object) = self.detach_value(&key)
                && asynchronous
            {
                self.history_release_until = self.data.revision;
                batch.push(object);
                if !blocking && batch.len() == BATCH_SIZE {
                    self.schedule_release(std::mem::take(&mut batch), true);
                }
            }
        }
        self.schedule_release(batch, true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::db::Members;

    #[test]
    fn asynchronous_removals_keep_snapshot_and_roll_back_overwritten_events() {
        let mut db = Db::new(3, Bytes::from_static(b"epoch"));
        db.lazy_server_del = true;
        let key = Bytes::from_static(b"members");
        let large: Members = (0..120)
            .map(|i| Bytes::from(format!("member-{i}")))
            .collect();
        db.collection_limits.set_entries = 0;
        db.store(&key, Object::Set(large), Some(123456));
        for other in ["a", "b"] {
            db.store(&other.into(), Object::string("value".into()), None);
        }
        let snapshot = db.data.entries.clone();
        let history: Vec<_> = db
            .data
            .events
            .iter()
            .map(|event| (event.key.clone(), event.revision))
            .collect();
        db.begin_transaction();
        db.clear_keys(true);
        assert!(db.data.entries.is_empty());
        assert_eq!(db.data.events.len(), 3);
        db.end_transaction(false);
        assert_eq!(
            db.data
                .events
                .iter()
                .map(|event| (event.key.clone(), event.revision))
                .collect::<Vec<_>>(),
            history
        );
        assert_eq!(db.deadlines.get(&key), Some(&123456));
        assert!(db.delete(&key));
        for other in ["c", "d", "e", "f"] {
            db.store(&other.into(), Object::string("new".into()), None);
        }
        assert_eq!(
            db.data
                .events
                .iter()
                .map(|v| v.revision)
                .collect::<Vec<_>>(),
            [6, 7, 8]
        );
        assert_eq!(db.history_release_until, 0);
        assert!(matches!(&snapshot.get(&key).unwrap().value,Object::Set(s) if s.len()==120));
        assert!(db.get(&key).is_none());
    }
}
