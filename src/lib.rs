#![doc = include_str!("../CRATES.md")]

use std::borrow::Borrow;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub use bytes::Bytes;
use parking_lot::RwLock;

#[cfg(all(target_os = "linux", feature = "uring"))]
pub mod uring;

#[cfg(feature = "client")]
pub mod client;
#[cfg(any(feature = "server", feature = "client"))]
#[path = "server/wire.rs"]
pub mod protocol;
#[cfg(feature = "server")]
pub mod server;
#[cfg(any(feature = "server", feature = "client"))]
pub mod tls;

pub mod kernel;
#[cfg(feature = "rvt2")]
pub mod rvt2;

pub type Revision = u64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry<V = Bytes> {
    pub revision: Revision,
    pub value: V,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change<K = Arc<str>, V = Bytes> {
    pub revision: Revision,
    pub key: K,
    pub value: Option<V>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Lagged {
    pub missed: Revision,
    pub oldest_available: Revision,
}

struct State<K = Arc<str>, V = Bytes, M = HashMap<K, Entry<V>>> {
    entries: M,
    events: VecDeque<Change<K, V>>,
    capacity: usize,
    revision: Revision,
}

impl<K, V, M> State<K, V, M> {
    fn append(&mut self, key: K, value: Option<V>) -> Revision {
        let revision = self.revision.checked_add(1).expect("revision exhausted");
        if self.events.len() == self.capacity {
            self.events.pop_front();
        }
        self.events.push_back(Change {
            revision,
            key,
            value,
        });
        self.revision = revision;
        revision
    }
}

impl<K: Eq + Hash + Clone, V: Clone> State<K, V> {
    fn put(&mut self, key: K, value: V) -> Revision {
        let revision = self.append(key.clone(), Some(value.clone()));
        self.entries.insert(key, Entry { revision, value });
        revision
    }

    fn take<Q: ?Sized + Hash + Eq>(&mut self, key: &Q) -> Option<Entry<V>>
    where
        K: Borrow<Q>,
    {
        let (key, old) = self.entries.remove_entry(key)?;
        self.append(key, None);
        Some(old)
    }
}

#[derive(Clone)]
pub struct Rivet(Arc<RwLock<State>>);

impl Rivet {
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self(Arc::new(RwLock::new(State {
            entries: HashMap::new(),
            events: VecDeque::with_capacity(capacity.get()),
            capacity: capacity.get(),
            revision: 0,
        })))
    }

    pub fn get(&self, key: &str) -> Option<Entry> {
        self.0.read().entries.get(key).cloned()
    }

    pub fn create(
        &self,
        key: impl Into<Arc<str>>,
        value: impl Into<Bytes>,
    ) -> Result<Revision, Entry> {
        let key = key.into();
        let value = value.into();
        let mut state = self.0.write();
        if let Some(current) = state.entries.get(&key) {
            return Err(current.clone());
        }
        Ok(state.put(key, value))
    }

    pub fn put(&self, key: impl Into<Arc<str>>, value: impl Into<Bytes>) -> Revision {
        let (key, value) = (key.into(), value.into());
        self.0.write().put(key, value)
    }

    pub fn take(&self, key: &str) -> Option<Entry> {
        self.0.write().take(key)
    }

    pub fn remove_if_revision(&self, key: &str, expected: Revision) -> bool {
        let mut state = self.0.write();
        if state.entries.get(key).map(|entry| entry.revision) != Some(expected) {
            return false;
        }
        state.take(key);
        true
    }

    pub fn subscribe(&self) -> Subscription {
        Subscription {
            table: self.clone(),
            seen: self.0.read().revision,
        }
    }

    pub fn snapshot(&self) -> (HashMap<Arc<str>, Entry>, Subscription) {
        let state = self.0.read();
        (
            state.entries.clone(),
            Subscription {
                table: self.clone(),
                seen: state.revision,
            },
        )
    }
}

pub struct Subscription {
    table: Rivet,
    seen: Revision,
}

impl Subscription {
    pub fn revision(&self) -> Revision {
        self.seen
    }

    pub fn drain_into(&mut self, batch: &mut Vec<Change>, limit: usize) -> Result<usize, Lagged> {
        let state = self.table.0.read();
        let first_seen = state.revision - state.events.len() as u64;
        if self.seen < first_seen {
            return Err(Lagged {
                missed: first_seen - self.seen,
                oldest_available: first_seen + 1,
            });
        }
        let index = (self.seen - first_seen) as usize;
        let count = limit.min(state.events.len() - index);
        batch.extend(state.events.range(index..index + count).cloned());
        self.seen += count as u64;
        Ok(count)
    }
}
