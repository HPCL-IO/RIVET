use super::wire::{Op, Reply};
use std::borrow::Borrow;
use std::time::Instant;
mod bitmap;
pub(in crate::server) mod cdc;
pub(in crate::server) mod compact;
mod crdt;
use compact::{HashFields, Members};
pub(super) mod data_commands;
mod decimal;
mod deferred_expiry;
pub(super) mod digest;
mod elements;
pub(in crate::server) mod entries;
pub(super) mod field_expiry;
mod geo;
mod hll;
pub(super) mod json;
mod kernel;
pub(super) mod lazyfree;
mod lcs;
pub(super) mod list;
mod listpack;
#[cfg(test)]
mod mutation_tests;
pub(super) mod pop;
pub(super) mod rdb;
mod sample;
pub(in crate::server) mod search;
pub(super) mod series;
mod sketch;
mod sort;
pub(super) mod sorted;
pub(super) mod stream;
mod swap;
mod transaction;
mod vector;
use crate::State;
use bytes::Bytes;
use imbl::HashMap as Fields;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Object {
    String(super::tier::Blob),
    Hash(HashFields),
    Set(Members),
    List(Arc<list::Stored>),
    Sorted(sorted::StoredSet),
    Stream(Box<stream::Stream>),
    HashWithExpiry(Box<field_expiry::FieldHash>),
    Json(json::Document),
    Series(Box<series::Series>),
    Custom(Arc<super::extensions::Stored>),
    Sketch(Box<sketch::Sketch>),
    Crdt(Box<crdt::Document>),
    Vector(Box<vector::VectorSet>),
}
// Cache decimal encodings lazily. Clones of these Bytes share one allocation.
static SMALL_INTS: [std::sync::OnceLock<Bytes>; 10_000] =
    [const { std::sync::OnceLock::new() }; 10_000];

impl Object {
    pub(super) fn counter(n: i64) -> Self {
        Self::string(match SMALL_INTS.get(n as usize) {
            Some(slot) => slot.get_or_init(|| n.to_string().into()).clone(),
            None => n.to_string().into(),
        })
    }
    pub(super) fn refcount(&self) -> i64 {
        if let Self::String(super::tier::Blob::Heap(value)) = self
            && value.len() <= 4
            && let Ok(n) = integer(value)
            && let Some(shared) = SMALL_INTS.get(n as usize).and_then(|slot| slot.get())
            && shared.as_ptr() == value.as_ptr()
        {
            return i32::MAX.into();
        }
        1
    }
    pub(super) fn list(value: imbl::Vector<super::tier::Blob>) -> Self {
        Self::List(Arc::new(value.into()))
    }
    pub(super) fn string(value: Bytes) -> Self {
        Self::String(value.into())
    }
    pub(super) fn dictionary_len(&self) -> Option<usize> {
        match self {
            Self::Hash(hash) => Some(hash.len()),
            Self::HashWithExpiry(hash) => Some(hash.values.len()),
            Self::Set(set) => Some(set.len()),
            Self::Sorted(set) => Some(set.len()),
            _ => None,
        }
    }
    pub(super) fn encoding(&self) -> &'static str {
        match self {
            Self::String(super::tier::Blob::Heap(value))
                if value.len() <= 20 && integer(value).is_ok() =>
            {
                "int"
            }
            Self::String(super::tier::Blob::Heap(value)) if value.len() <= 44 => "embstr",
            Self::String(_) => "raw",
            Self::Hash(h) => h.encoding(),
            Self::HashWithExpiry(h) => h.values.encoding(),
            Self::Set(s) => s.encoding(),
            Self::List(list) => list.encoding(),
            Self::Sorted(set) => set.encoding(),
            Self::Stream(_) => "tree",
            Self::Crdt(_) => "crdt",
            Self::Custom(_) => "module",
            Self::Json(_) => "json",
            Self::Series(_) => "time-index",
            Self::Vector(_) => "hnsw",
            Self::Sketch(s) => s.name(),
        }
    }
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Hash(_) | Self::HashWithExpiry(_) => "hash",
            Self::Set(_) => "set",
            Self::List(_) => "list",
            Self::Sorted(_) => "zset",
            Self::Stream(_) => "stream",
            Self::Custom(_) => "module",
            Self::Crdt(_) => "crdt",
            Self::Json(_) => "ReJSON-RL",
            Self::Series(_) => "TSDB-TYPE",
            Self::Vector(_) => "vectorset",
            Self::Sketch(s) => s.name(),
        }
    }
    pub(super) fn reply(&self) -> Reply {
        match self {
            Self::Custom(v) => v.reply(),
            Self::Crdt(state) => state.reply(),
            Self::String(b) => b.reply(),
            Self::Hash(h) => Reply::Map(
                h.iter()
                    .map(|(k, v)| (Reply::Bulk(k.clone()), Reply::Bulk(v.clone())))
                    .collect(),
            ),
            Self::Set(s) => Reply::Set(s.iter().map(Reply::Bulk).collect()),
            Self::List(items) => Reply::Array(items.iter().map(super::tier::Blob::reply).collect()),
            Self::Sorted(z) => z.reply(),
            Self::Stream(s) => s.entries_reply(),
            Self::Json(d) => d.reply(),
            Self::Series(s) => s.reply(),
            Self::Sketch(s) => s.reply(),
            Self::Vector(s) => s.info(),
            Self::HashWithExpiry(h) => Self::Hash(h.values.clone()).reply(),
        }
    }
}
pub(super) trait StringPair: Borrow<[Bytes; 2]> {
    fn into_pair(self) -> [Bytes; 2];
}
impl StringPair for [Bytes; 2] {
    fn into_pair(self) -> [Bytes; 2] {
        self
    }
}
impl StringPair for &[Bytes; 2] {
    fn into_pair(self) -> [Bytes; 2] {
        self.clone()
    }
}

#[derive(Clone, Copy)]
pub(super) enum Semantics {
    Rivet,
    Redis { bulk_limit: usize },
}

pub(super) struct Db {
    expiry_pause: Option<(i64, i64)>,
    pub(in crate::server) expired_keys: u64,
    pub(in crate::server) expired_subkeys: u64,
    pub(in crate::server) dirty_adjustment: i128,
    history_release_until: u64,
    pub(in crate::server) flush_completion: Option<Arc<lazyfree::Completion>>,
    pub(in crate::server) lazy_server_del: bool,
    pub(in crate::server) release_counters: Option<Arc<lazyfree::Counters>>,
    pub(in crate::server) stream_node_entries: usize,
    hll_simd: bool,
    pub(in crate::server) hll_sparse_bytes: usize,
    pub(in crate::server) list_limits: list::Limits,
    pub(in crate::server) collection_limits: compact::Limits,
    pub(in crate::server) zset_limits: sorted::Limits,
    pub(super) tier: Option<Arc<super::tier::Tier>>,
    epoch: Bytes,
    feed: Option<cdc::History>,
    pub(in crate::server) private_floor: u64,
    pub(super) sequence: u64,
    pub(super) no_touch: bool,
    pub(super) observation: Option<super::memory::Observation>,
    pub(super) memory_bytes: Option<u64>,
    pub data: State<Bytes, Object, entries::Entries>,
    pub deadlines: Fields<Bytes, i64>,
    due: BTreeSet<(i64, Bytes)>,
    field_due: BTreeSet<(i64, Bytes)>,
    element_log: elements::ElementLog,
    pub(in crate::server) searches: search::Indexes,
    series_index: series::LabelIndex,
    crdt_keys: imbl::OrdSet<Bytes>,
    watches: HashMap<Bytes, Weak<AtomicBool>>,
    pub(super) blocked: super::blocking::Blocked,
    transaction: Option<transaction::Savepoint>,
    pub(super) journal_keys: Option<HashMap<Bytes, JournalValue>>,
    pub(super) replica_keys: Option<HashMap<Bytes, JournalValue>>,
    pub(super) invalidations_seen: usize,
    pub(super) invalidations: Option<Vec<Option<(Bytes, bool)>>>,
    pub(super) key_events: Option<Vec<super::notifications::Event>>,
    pub(super) notice_cause: super::notifications::Cause,
    pub(super) script_sort: bool,
    pub(super) script_reads: Option<std::collections::HashSet<Bytes>>,
    pub(super) cluster_keys: Option<std::collections::HashSet<Bytes>>,
}
#[derive(Clone)]
pub(super) struct JournalValue {
    pub value: Option<Object>,
    pub expires: Option<i64>,
}
pub(super) const WRONG: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
pub(super) const ARITY: &str = "ERR wrong number of arguments";
pub(super) const SYNTAX: &str = "ERR syntax error";
const INTEGER: &str = "ERR value is not an integer or out of range";
type Result<T> = std::result::Result<T, &'static str>;
pub(super) fn integer(b: &[u8]) -> Result<i64> {
    crate::kernel::parse_counter(b).map_err(|_| INTEGER)
}
pub(super) fn eq(b: &[u8], s: &[u8]) -> bool {
    b.eq_ignore_ascii_case(s)
}
fn collection<T>(items: T) -> Reply
where
    T: IntoIterator<Item = Bytes>,
{
    Reply::Array(items.into_iter().map(Reply::Bulk).collect())
}
fn string(v: Option<&Object>) -> Result<Option<Bytes>> {
    match v {
        Some(Object::String(b)) => b.read().map(Some),
        None => Ok(None),
        _ => Err(WRONG),
    }
}
fn optional(v: Option<Bytes>) -> Reply {
    v.map(Reply::Bulk).unwrap_or(Reply::Null)
}

pub(super) fn glob(pattern: &[u8], text: &[u8]) -> bool {
    match_glob::<{ usize::MAX }>(pattern, text)
}

fn redis_glob(pattern: &[u8], text: &[u8]) -> bool {
    match_glob::<1000>(pattern, text)
}

fn match_glob<const MAX_NESTING: usize>(pattern: &[u8], text: &[u8]) -> bool {
    fn token(p: &[u8], ch: u8) -> (usize, bool) {
        match p[0] {
            b'?' => (1, true),
            b'\\' if p.len() > 1 => (2, ch == p[1]),
            b'[' => {
                let mut i = 1;
                let neg = p.get(i) == Some(&b'^');
                i += usize::from(neg);
                let mut found = false;
                while i < p.len() && p[i] != b']' {
                    if p[i] == b'\\' && i + 1 < p.len() {
                        i += 1;
                        found |= ch == p[i];
                        i += 1;
                    } else if i + 2 < p.len() && p[i + 1] == b'-' {
                        found |= (p[i].min(p[i + 2])..=p[i].max(p[i + 2])).contains(&ch);
                        i += 3;
                    } else {
                        found |= ch == p[i];
                        i += 1;
                    }
                }
                (i + usize::from(i < p.len()), found != neg)
            }
            x => (1, x == ch),
        }
    }
    let (mut i, mut j, mut star) = (0, 0, None);
    let mut nesting = 0;
    while j < text.len() {
        if pattern.get(i) == Some(&b'*') {
            i += 1;
            if MAX_NESTING != usize::MAX && pattern.get(i).is_some_and(|&next| next != b'*') {
                if nesting == MAX_NESTING {
                    return false;
                }
                nesting += 1;
            }
            star = Some((i, j));
            continue;
        }
        if i < pattern.len() {
            let (step, ok) = token(&pattern[i..], text[j]);
            if ok {
                i += step;
                j += 1;
                continue;
            }
        }
        match star {
            Some((pos, consumed)) if consumed < text.len() => {
                j = consumed + 1;
                i = pos;
                star = Some((i, j));
            }
            _ => return false,
        }
    }
    pattern[i..].iter().all(|x| *x == b'*')
}
impl Db {
    pub(super) fn reset_clients(&mut self) {
        self.blocked.close();
        for (_, watcher) in self.watches.drain() {
            if let Some(watcher) = watcher.upgrade() {
                watcher.store(true, Ordering::Relaxed);
            }
        }
    }
    pub(super) fn epoch(&self) -> &Bytes {
        &self.epoch
    }
    pub fn new(capacity: usize, epoch: Bytes) -> Self {
        Self {
            expiry_pause: None,
            expired_keys: 0,
            expired_subkeys: 0,
            dirty_adjustment: 0,
            history_release_until: 0,
            flush_completion: None,
            lazy_server_del: false,
            release_counters: None,
            stream_node_entries: 100,
            hll_simd: hll::simd_supported(),
            hll_sparse_bytes: 3000,
            list_limits: Default::default(),
            zset_limits: Default::default(),
            collection_limits: Default::default(),
            epoch,
            feed: None,
            private_floor: 0,
            tier: None,
            data: State {
                entries: entries::Entries::default(),
                events: VecDeque::new(),
                capacity,
                revision: 0,
            },
            sequence: 0,
            no_touch: false,
            observation: None,
            memory_bytes: None,
            deadlines: Fields::new(),
            due: BTreeSet::new(),
            field_due: BTreeSet::new(),
            element_log: Default::default(),
            searches: Default::default(),
            series_index: Default::default(),
            crdt_keys: Default::default(),
            watches: HashMap::new(),
            blocked: Default::default(),
            journal_keys: None,
            replica_keys: None,
            invalidations_seen: 0,
            invalidations: None,
            key_events: None,
            notice_cause: Default::default(),
            script_sort: false,
            script_reads: None,
            cluster_keys: None,
            transaction: None,
        }
    }
    fn changed(&mut self, k: &Bytes) {
        if let Some(tx) = &mut self.transaction {
            tx.changes.push(k.clone());
            return;
        }
        self.blocked.mark_ready(k);
        if let Some(keys) = &mut self.cluster_keys {
            keys.insert(k.clone());
        }
        if let Some(pending) = &mut self.invalidations {
            pending.push(Some((
                k.clone(),
                matches!(
                    self.notice_cause,
                    super::notifications::Cause::Expired
                        | super::notifications::Cause::FieldExpired
                        | super::notifications::Cause::Evicted
                ),
            )));
        }
        if let Some(t) = self.watches.remove(k).and_then(|t| t.upgrade()) {
            t.store(true, Ordering::Relaxed);
        }
    }
    pub fn watch(&mut self, k: &Bytes, now: i64) -> Arc<AtomicBool> {
        self.expire_key(k, now);
        if let Some(t) = self.watches.get(k).and_then(Weak::upgrade) {
            return t;
        }
        let t = Arc::new(AtomicBool::new(false));
        self.watches.insert(k.clone(), Arc::downgrade(&t));
        t
    }
    pub fn release_watch(&mut self, k: &Bytes) {
        if self.watches.get(k).is_some_and(|v| v.strong_count() == 0) {
            self.watches.remove(k);
        }
    }
    fn set_deadline(&mut self, k: &Bytes, new: Option<i64>) {
        if self.deadlines.is_empty() && new.is_none() {
            return;
        }
        let old = self.deadlines.get(k).copied();
        if old == new {
            return;
        }
        if let Some(at) = old {
            self.due.remove(&(at, k.clone()));
        }
        if let Some(at) = new {
            self.deadlines.insert(k.clone(), at);
            self.due.insert((at, k.clone()));
        } else {
            self.deadlines.remove(k);
        }
    }
    pub fn store(&mut self, k: &Bytes, v: Object, until: Option<i64>) {
        self.store_elements(k, v, until, None);
    }
    fn index_search(&mut self, k: &Bytes, v: Option<&Object>) {
        let names: Vec<_> = self.searches.keys().cloned().collect();
        for name in names {
            self.searches.get_mut(&name).unwrap().update(k, v)
        }
    }
    fn store_elements(
        &mut self,
        k: &Bytes,
        mut v: Object,
        until: Option<i64>,
        fields: Option<&[Bytes]>,
    ) {
        match &mut v {
            Object::Stream(stream) => stream.index_nodes(self.stream_node_entries),
            Object::Sorted(z) => z.prepare(self.zset_limits),
            Object::Hash(h) => h.prepare(self.collection_limits),
            Object::HashWithExpiry(h) => {
                h.values.prepare(self.collection_limits);
                h.values.sync_expiry(&h.deadlines)
            }
            Object::Set(s) => s.prepare(self.collection_limits),
            _ => {}
        }
        if let Some(tier) = &self.tier {
            match &mut v {
                Object::String(b) => tier.spill(b),
                Object::Custom(c) => tier.spill(&mut Arc::make_mut(c).payload),
                Object::List(list) => {
                    let candidates = if let Some(fields) = fields {
                        fields
                            .iter()
                            .filter_map(|b| {
                                let i = usize::try_from(integer(b).ok()?).ok()?;
                                list.get(i).is_some_and(|v| tier.eligible(v)).then_some(i)
                            })
                            .collect()
                    } else {
                        list.iter()
                            .enumerate()
                            .filter_map(|(i, b)| tier.eligible(b).then_some(i))
                            .collect::<Vec<_>>()
                    };
                    for index in candidates {
                        tier.spill(&mut Arc::make_mut(list)[index]);
                    }
                }
                _ => {}
            }
        }
        if let Object::List(items) = &mut v {
            let previous = match self.get(k) {
                Some(Object::List(old)) => Some(old.as_ref()),
                _ => None,
            };
            Arc::make_mut(items).prepare(self.list_limits, previous);
        }
        let hash = self.data.entries.hash(k);
        self.prepare_change(k, hash, Some(&v), until, fields);
        self.set_deadline(k, until);
        self.changed(k);
        for keys in [&mut self.journal_keys, &mut self.replica_keys]
            .into_iter()
            .flatten()
        {
            keys.insert(
                k.clone(),
                JournalValue {
                    value: Some(v.clone()),
                    expires: until,
                },
            );
        }
        self.feed_update(k, Some(&v));
        let revision = self.append_revision(k.clone(), Some(v.clone()));
        let prior = self
            .transaction
            .as_mut()
            .and_then(|tx| tx.detached_access.remove(k));
        let previous = self.data.entries.put(
            k,
            hash,
            crate::Entry { revision, value: v },
            prior,
            self.observation,
        );
        // A field update shares the persistent collection with its previous
        // revision. Only replacement of the whole key is a server deletion.
        if fields.is_none()
            && self.lazy_server_del
            && let Some(previous) = previous
        {
            self.release_value(previous.value)
        }
    }
    fn update(&mut self, k: &Bytes, v: Object) {
        let ttl = self.deadlines.get(k).copied();
        self.store(k, v, ttl);
    }
    pub(super) fn journal_dirty(&self) -> bool {
        self.journal_keys
            .as_ref()
            .is_some_and(|keys| !keys.is_empty())
    }
    fn prepare_change(
        &mut self,
        k: &Bytes,
        hash: u64,
        next: Option<&Object>,
        until: Option<i64>,
        fields: Option<&[Bytes]>,
    ) -> bool {
        let old = self.data.entries.get_hashed(k, hash).map(|e| &e.value);
        if old.is_none() && next.is_none() {
            return false;
        }
        let had_series = matches!(old, Some(Object::Series(_)));
        let has_series = matches!(next, Some(Object::Series(_)));
        let had_crdt = matches!(old, Some(Object::Crdt(_)));
        let field_deadline = old.and_then(Object::first_field_deadline);
        let strings_only = matches!(old, None | Some(Object::String(_)))
            && matches!(next, None | Some(Object::String(_)));
        let update_search = !self.searches.is_empty()
            && [old, next].into_iter().flatten().any(|v| {
                matches!(
                    v,
                    Object::Hash(_) | Object::HashWithExpiry(_) | Object::Json(_)
                )
            });

        if self.key_events.is_some() {
            self.notice(k, next, until);
        }
        if had_series && !has_series {
            self.detach_series(k, None);
        }
        self.capture(k);
        self.resize_key(k, next);
        self.trim_element_history();
        if strings_only {
            return true;
        }
        self.record_elements(k, next, fields);
        if had_series || has_series {
            self.index_series(k, next);
        }
        if update_search {
            self.index_search(k, next);
        }
        if matches!(next, Some(Object::Crdt(_))) {
            self.crdt_keys.insert(k.clone());
        } else if had_crdt {
            self.crdt_keys.remove(k);
        }
        if let Some(old) = field_deadline {
            self.field_due.remove(&(old, k.clone()));
        }
        if let Some(at) = next.and_then(Object::first_field_deadline) {
            self.field_due.insert((at, k.clone()));
        }
        true
    }
    pub(super) fn delete(&mut self, k: &Bytes) -> bool {
        self.remove_key(k, self.lazy_server_del)
    }
    fn remove_key(&mut self, key: &Bytes, asynchronous: bool) -> bool {
        let Some(value) = self.detach_value(key) else {
            return false;
        };
        if asynchronous {
            self.release_value(value)
        }
        true
    }
    fn detach_value(&mut self, k: &Bytes) -> Option<Object> {
        let hash = self.data.entries.hash(k);
        if !self.prepare_change(k, hash, None, None, None) {
            return None;
        }
        let (removed, access) = self.data.entries.remove_hashed(k, hash)?;
        if let Some(access) = access
            && let Some(tx) = &mut self.transaction
        {
            tx.detached_access.insert(k.clone(), access);
        }
        self.feed_update(k, None);
        self.append_revision(k.clone(), None);
        self.set_deadline(k, None);
        self.changed(k);
        for keys in [&mut self.journal_keys, &mut self.replica_keys]
            .into_iter()
            .flatten()
        {
            keys.insert(
                k.clone(),
                JournalValue {
                    value: None,
                    expires: None,
                },
            );
        }
        Some(removed.value)
    }
    pub fn expire_key(&mut self, k: &Bytes, now: i64) {
        self.expire_for_command(k, now, None);
    }
    fn expire_for_command(
        &mut self,
        k: &Bytes,
        now: i64,
        command: Option<(Op, &[Bytes], Semantics)>,
    ) {
        self.record_access(k);
        if self.defer_expiry(now) {
            return;
        }
        if !self.deadlines.is_empty() && self.deadlines.get(k).is_some_and(|d| *d <= now) {
            self.delete_because(k, super::notifications::Cause::Expired);
        } else if self.field_due.first().is_some_and(|(at, _)| *at <= now) {
            self.expire_fields(k, now, command);
        }
    }
    pub fn expire_due(&mut self, now: i64, max: usize) {
        if self.defer_expiry(now) {
            return;
        }
        for _ in 0..max {
            let Some((at, key)) = self.field_due.first() else {
                break;
            };
            if *at > now {
                break;
            }
            let key = key.clone();
            self.expire_key(&key, now);
        }
        for _ in 0..max {
            match self.due.first() {
                Some((at, k)) if *at <= now => {
                    let k = k.clone();
                    self.delete_because(&k, super::notifications::Cause::Expired);
                }
                _ => break,
            }
        }
    }
    fn get(&self, k: &Bytes) -> Option<&Object> {
        self.visible_entry(k).map(|v| &v.value)
    }
    fn ttl(&self, k: &Bytes, now: i64) -> i64 {
        if self.visible_entry(k).is_none() {
            return -2;
        }
        self.deadlines.get(k).map(|v| v - now).unwrap_or(-1)
    }
    pub(super) fn has_expirations(&self) -> bool {
        !self.deadlines.is_empty() || !self.field_due.is_empty()
    }
    pub(super) fn get_borrowed(&mut self, key: &[u8], now: i64) -> Option<Reply> {
        self.get_heap_string(key, now, Instant::now)
            .map(|value| value.map_or(Reply::Null, |bytes| Reply::Bulk(bytes.clone())))
    }
    pub(super) fn get_heap_string(
        &mut self,
        key: &[u8],
        now: i64,
        clock: impl FnOnce() -> Instant,
    ) -> Option<Option<&Bytes>> {
        if self.transaction.is_some()
            || self.script_reads.is_some()
            || self.key_events.is_some()
            || (!self.deadlines.is_empty() && self.deadlines.get(key).is_some_and(|at| *at <= now))
        {
            return None;
        }
        let next = self.sequence.wrapping_add(1);
        let result = if let Some((entry, access)) = self.data.entries.get_with_access(key) {
            let Object::String(super::tier::Blob::Heap(value)) = &entry.value else {
                return None;
            };
            if !self.no_touch {
                super::memory::Access::observe(&mut access.lock(), next, clock);
            }
            Some(value)
        } else {
            None
        };
        self.sequence = next;
        Some(result)
    }
    pub(super) fn set_heap_string<P: StringPair>(
        &mut self,
        args: P,
        clock: impl FnOnce() -> Instant,
    ) -> std::result::Result<(), P> {
        let [key, value] = args.borrow();
        if self.no_touch
            || self.tier.is_some()
            || self.transaction.is_some()
            || self.journal_keys.is_some()
            || self.replica_keys.is_some()
            || self.key_events.is_some()
            || self.memory_bytes.is_some()
            || (!self.deadlines.is_empty() && self.deadlines.contains_key(key))
        {
            return Err(args);
        }

        let revision = self
            .data
            .revision
            .checked_add(1)
            .expect("revision exhausted");
        let sequence = self.sequence.wrapping_add(1);
        let compact = self.data.entries.len() > self.data.capacity && value.len() <= 2048;
        if !self
            .data
            .entries
            .set_heap_string(key, value, revision, sequence, compact, clock)
        {
            return Err(args);
        }

        self.trim_element_history();
        self.changed(key);
        let [key, value] = args.into_pair();
        let event = Object::string(value);
        self.feed_update(&key, Some(&event));
        self.append_revision(key, Some(event));
        self.sequence = sequence;
        Ok(())
    }
    pub(super) fn set_plain(
        &mut self,
        args: &[Bytes; 2],
        now: i64,
        started: Option<Instant>,
    ) -> Result<Reply> {
        match self.set_heap_string(args, || started.unwrap_or_else(Instant::now)) {
            Ok(()) => Ok(Reply::ok()),
            Err(args) => self.replace_string(args, now, started),
        }
    }
    pub(super) fn replace_string(
        &mut self,
        args: &[Bytes; 2],
        now: i64,
        started: Option<Instant>,
    ) -> Result<Reply> {
        self.run_general(Op::Set, args, now, started, Semantics::Rivet)
    }
    pub(super) fn last_string_arguments(&self) -> [&[u8]; 2] {
        let event = self.data.events.back().expect("completed string write");
        let Some(Object::String(super::tier::Blob::Heap(value))) = &event.value else {
            unreachable!("completed string write");
        };
        [&event.key, value]
    }
    pub fn run(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        self.run_with(op, a, now, Semantics::Rivet)
    }
    pub(super) fn run_with(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
        rules: Semantics,
    ) -> Result<Reply> {
        use Op::*;
        if op == Set
            && let Ok(args) = a.try_into()
        {
            return self.set_plain(args, now, None);
        }
        if op == Get
            && let [key] = a
            && let Some(reply) = self.get_borrowed(key, now)
        {
            return Ok(reply);
        }
        self.run_general(op, a, now, None, rules)
    }
    fn run_general(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
        started: Option<Instant>,
        rules: Semantics,
    ) -> Result<Reply> {
        use Op::*;
        if matches!(op, Memory | ObjectInfo | Rvhotkeys | Rvbigkeys) {
            return self.inspect_memory(op, a, now);
        }
        self.sequence = self.sequence.wrapping_add(1);
        self.observation = ((!self.no_touch || op == Touch)
            && !matches!(
                op,
                Rvchanges
                    | Rvsnapshot
                    | Scan
                    | Keys
                    | Dbsize
                    | Flushdb
                    | Rvrev
                    | Exists
                    | Type
                    | Ttl
                    | Pttl
                    | Expiretime
                    | Pexpiretime
            ))
        .then_some(super::memory::Observation {
            sequence: self.sequence,
            started,
        });
        let previous = self.notice_cause;
        self.notice_cause = super::notifications::Cause::Command(op);
        let events_before = (op == Hsetex)
            .then(|| self.key_events.as_ref().map(Vec::len))
            .flatten();
        let result = self
            .run_inner(op, a, now, rules)
            .map_err(|err| match (op, err) {
                (Set, "ERR invalid expire time") => "ERR invalid expire time in 'set' command",
                (Getex, "ERR invalid expire time") => "ERR invalid expire time in 'getex' command",
                (Setex, "ERR invalid expire time") => "ERR invalid expire time in 'setex' command",
                (Psetex, "ERR invalid expire time") => {
                    "ERR invalid expire time in 'psetex' command"
                }
                (Expire, "ERR invalid expire time") => {
                    "ERR invalid expire time in 'expire' command"
                }
                (Pexpire, "ERR invalid expire time") => {
                    "ERR invalid expire time in 'pexpire' command"
                }
                (Expireat, "ERR invalid expire time") => {
                    "ERR invalid expire time in 'expireat' command"
                }
                (Pexpireat, "ERR invalid expire time") => {
                    "ERR invalid expire time in 'pexpireat' command"
                }
                _ => err,
            });
        if let Some(start) = events_before
            && let [key, ..] = a
        {
            self.suppress_transient_hash_delete(key, start);
        }
        self.notice_cause = previous;
        self.observation = None;
        result
    }
    fn run_inner(&mut self, op: Op, a: &[Bytes], now: i64, rules: Semantics) -> Result<Reply> {
        use Op::*;
        let limit = match rules {
            Semantics::Rivet => super::wire::MAX_FRAME,
            Semantics::Redis { bulk_limit } => bulk_limit,
        };
        if op == Set && a.len() >= 2 {
            if a.len() > 2 || self.has_expirations() {
                self.expire_key(&a[0], now);
            }
            return self.set(a, now);
        }
        if op == Rvcrdtpage {
            return self.crdt_page(a);
        }
        if op == Rvvalidate {
            if a.len() < 3 || a.len().is_multiple_of(2) {
                return Err(ARITY);
            }
            let mut valid = Vec::with_capacity(a.len() / 2);
            for pair in a[1..].chunks_exact(2) {
                let revision = u64::try_from(integer(&pair[1])?).map_err(|_| SYNTAX)?;
                self.expire_key(&pair[0], now);
                valid.push(Reply::Int(i64::from(
                    self.epoch == a[0] && self.key_revision(&pair[0]) == revision,
                )));
            }
            return Ok(Reply::Array(valid));
        }
        if let Some(k) = a.first() {
            self.expire_for_command(k, now, Some((op, &a[1..], rules)));
        }
        if (self.script_reads.is_some() || self.key_events.is_some())
            && super::read_only(op)
            && let Ok(targets) = super::acl::keys::targets(op, &super::acl::name(op, a), a)
        {
            for (key, access) in targets.keys {
                if access != super::acl::keys::Access::Write {
                    if self.key_events.is_some() {
                        self.key_miss(key);
                    }
                    if let Some(reads) = &mut self.script_reads {
                        reads.insert(key.clone());
                    }
                }
            }
        }
        match op {
            Spop | Srandmember | Hrandfield | Randomkey => self.sample(op, a, now),
            Sort | SortRo => self.sort(op, a, now),
            Tscreate | Tsalter | Tsadd | Tsmadd | Tsincrby | Tsdecrby | Tsdel | Tsget | Tsrange
            | Tsrevrange | Tsinfo | Tscreaterule | Tsdeleterule | Tsqueryindex | Tsmget
            | Tsmrange | Tsmrevrange => self.series_command(op, a, now),
            Rvcrdt | Rvcrdtread => self.crdt(op, a),
            Bfreserve | Bfadd | Bfmadd | Bfexists | Bfmexists | Bfinsert | Bfcard | Bfinfo
            | Bfscandump | Bfloadchunk => self.bloom_command(op, a),
            Cfreserve | Cfadd | Cfaddnx | Cfexists | Cfmexists | Cfcount | Cfdel | Cfinsert
            | Cfinsertnx | Cfinfo | Cfscandump | Cfloadchunk | Cfcompact => {
                self.cuckoo_command(op, a)
            }
            Tdigestcreate | Tdigestreset | Tdigestadd | Tdigestmerge | Tdigestmin | Tdigestmax
            | Tdigestinfo | Tdigestrank | Tdigestrevrank | Tdigestbyrank | Tdigestbyrevrank
            | Tdigestquantile | Tdigestcdf | Tdigesttrimmedmean => self.digest_command(op, a, now),
            Vadd | Vrem | Vsetattr | Vgetattr | Vcard | Vdim | Vinfo | Vemb | Vsim | Vlinks
            | Vismember | Vrandmember | Vrange => self.vector_command(op, a),
            Topkreserve | Topkadd | Topkincrby | Topkcount | Topkquery | Topklist | Topkinfo => {
                self.topk_command(op, a)
            }
            Cmsinitbydim | Cmsinitbyprob | Cmsincrby | Cmsquery | Cmsmerge | Cmsinfo => {
                self.cms_command(op, a, now)
            }
            Jsonget | Jsonset | Jsonmget | Jsonmset | Jsonmerge | Jsontype | Jsondel
            | Jsonforget | Jsonclear | Jsonnumincrby | Jsonnummultby | Jsonnumpowby
            | Jsontoggle | Jsonstrappend | Jsonstrlen | Jsonarrappend | Jsonarrinsert
            | Jsonarrpop | Jsonarrtrim | Jsonarrindex | Jsonarrlen | Jsonobjkeys | Jsonobjlen
            | Jsonresp | Jsondebug => self.json_command(op, a, now),
            Rvget if a.len() == 1 => {
                let entry = self.visible_entry(&a[0]);
                Ok(Reply::Array(vec![
                    Reply::Bulk(self.epoch.clone()),
                    Reply::Int(entry.map_or(0, |v| v.revision as i64)),
                    entry
                        .map(|v| self.visible_value(&v.value).reply())
                        .unwrap_or(Reply::Null),
                ]))
            }
            Rvlease if a.len() == 2 => {
                let until = deadline(false, false, &a[1], now, true)?;
                if self.get(&a[0]).is_some() {
                    return Ok(Reply::Null);
                }
                self.store(
                    &a[0],
                    Object::string(Bytes::from_static(b"lease")),
                    Some(until),
                );
                Ok(Reply::Array(vec![
                    Reply::Bulk(self.epoch.clone()),
                    Reply::Int(self.data.revision as i64),
                ]))
            }
            Rvelemrev | Rvelemsnapshot | Rvelemchanges => self.element_command(op, a),
            Hexpire | Hpexpire | Hexpireat | Hpexpireat | Httl | Hpttl | Hexpiretime
            | Hpexpiretime | Hpersist | Hgetex | Hsetex | Hgetdel => self.field_command(op, a, now),
            Xadd | Xlen | Xrange | Xrevrange | Xdel | Xtrim | Xsetid | Xgroup | Xinfo | Xread
            | Xreadgroup | Xack | Xpending | Xclaim | Xautoclaim | Xackdel | Xdelex => {
                self.stream_command(op, a, now)
            }
            Dump | Restore | RestoreAsking => self.dump_restore(op, a, now, limit),
            Substr | Getrange | Setrange | Incrbyfloat | Hincrbyfloat | Hstrlen | Lcs | Sunion
            | Sinter | Sdiff | Sunionstore | Sinterstore | Sdiffstore | Sintercard | Smove
            | Smismember | Rename | Renamenx | Copy => self.data_command(op, a, now, limit),
            Getbit | Setbit | Bitcount | Bitpos | Bitop | Bitfield | BitfieldRo => {
                self.bitmap(op, a, now, limit)
            }
            Pfadd | Pfcount | Pfmerge => self.hyperloglog(op, a, now),
            Geoadd | Geopos | Geohash | Geodist | Geosearch | Geosearchstore | Georadius
            | Georadiusbymember | GeoradiusRo | GeoradiusbymemberRo => self.geo(op, a, now),
            Dbsize if a.is_empty() => {
                self.expire_due(now, usize::MAX);
                Ok(Reply::Int(self.data.entries.len() as i64))
            }
            Flushdb if a.len() <= 1 => {
                self.clear_keys(matches!(a,[flag] if eq(flag,b"ASYNC")));
                Ok(Reply::ok())
            }
            Get | Getdel | Strlen if a.len() == 1 => {
                let v = string(self.get(&a[0]))?;
                if op == Getdel {
                    self.delete(&a[0]);
                }
                Ok(if op == Strlen {
                    Reply::Int(v.map_or(0, |b| b.len() as i64))
                } else {
                    optional(v)
                })
            }
            Setnx | Getset if a.len() == 2 => {
                if op == Setnx && self.get(&a[0]).is_some() {
                    return Ok(Reply::Int(0));
                }
                let old = if op == Getset {
                    optional(string(self.get(&a[0]))?)
                } else {
                    Reply::Int(1)
                };
                self.store(&a[0], Object::string(a[1].clone()), None);
                Ok(old)
            }
            Setex | Psetex if a.len() == 3 => {
                let at = deadline(op == Setex, false, &a[1], now, true)?;
                self.store(&a[0], Object::string(a[2].clone()), Some(at));
                Ok(Reply::ok())
            }
            Mget if !a.is_empty() => Ok(Reply::Array(
                a.iter()
                    .map(|k| {
                        self.expire_key(k, now);
                        optional(string(self.get(k)).ok().flatten())
                    })
                    .collect(),
            )),
            Mset | Msetnx if !a.is_empty() && a.len().is_multiple_of(2) => {
                if op == Msetnx
                    && a.chunks_exact(2).any(|p| {
                        self.expire_key(&p[0], now);
                        self.get(&p[0]).is_some()
                    })
                {
                    return Ok(Reply::Int(0));
                }
                for pair in a.chunks_exact(2) {
                    self.store(&pair[0], Object::string(pair[1].clone()), None);
                }
                Ok(if op == Mset {
                    Reply::ok()
                } else {
                    Reply::Int(1)
                })
            }
            Del | Unlink | Exists | Touch if !a.is_empty() => {
                let mut n = 0;
                for k in a {
                    self.expire_for_command(k, now, Some((op, &[], rules)));
                    n += i64::from(if matches!(op, Exists | Touch) {
                        self.get(k).is_some()
                    } else {
                        self.remove_key(k, op == Unlink)
                    });
                }
                Ok(Reply::Int(n))
            }
            Type if a.len() == 1 => Ok(match self.get(&a[0]) {
                Some(Object::Custom(value)) => Reply::Status(value.name.clone()),
                other => Reply::Simple(other.map_or("none", Object::name)),
            }),
            Incr | Decr | Incrby | Decrby
                if a.len() == if matches!(op, Incr | Decr) { 1 } else { 2 } =>
            {
                let n = string(self.get(&a[0]))?
                    .as_deref()
                    .map(integer)
                    .transpose()?
                    .unwrap_or(0);
                let delta = if a.len() == 2 { integer(&a[1])? } else { 1 };
                let next = if matches!(op, Decr | Decrby) {
                    n.checked_sub(delta)
                } else {
                    n.checked_add(delta)
                }
                .ok_or(INTEGER)?;
                self.update(&a[0], Object::counter(next));
                Ok(Reply::Int(next))
            }
            Append if a.len() == 2 => {
                let val = string(self.get(&a[0]))?.unwrap_or_default();
                let n = val
                    .len()
                    .checked_add(a[1].len())
                    .filter(|n| *n <= limit)
                    .ok_or("ERR value too large")?;
                let mut out = Vec::with_capacity(n);
                out.extend(val);
                out.extend_from_slice(&a[1]);
                let value = if self.get(&a[0]).is_some() {
                    Object::String(super::tier::Blob::Raw(out.into()))
                } else {
                    Object::string(out.into())
                };
                self.update(&a[0], value);
                Ok(Reply::Int(n as i64))
            }
            Ttl | Pttl | Expiretime | Pexpiretime if a.len() == 1 => {
                let relative = self.ttl(&a[0], now);
                let result = match op {
                    Ttl if relative >= 0 => (relative.saturating_add(500)) / 1000,
                    Expiretime if relative >= 0 => self.deadlines[&a[0]] / 1000,
                    Pexpiretime if relative >= 0 => self.deadlines[&a[0]],
                    _ => relative,
                };
                Ok(Reply::Int(result))
            }
            Expire | Pexpire | Expireat | Pexpireat if (2..=4).contains(&a.len()) => {
                let at = deadline(
                    matches!(op, Expire | Expireat),
                    matches!(op, Expireat | Pexpireat),
                    &a[1],
                    now,
                    false,
                )?;
                let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
                for opt in &a[2..] {
                    if eq(opt, b"NX") {
                        nx = true;
                    } else if eq(opt, b"XX") {
                        xx = true;
                    } else if eq(opt, b"GT") {
                        gt = true;
                    } else if eq(opt, b"LT") {
                        lt = true;
                    } else if opt.len() <= 128 && opt.iter().all(u8::is_ascii_graphic) {
                        return Ok(Reply::Error(format!(
                            "ERR Unsupported option {}",
                            String::from_utf8_lossy(opt)
                        )));
                    } else {
                        return Err(SYNTAX);
                    }
                }
                if nx && (xx || gt || lt) {
                    return Err(
                        "ERR NX and XX, GT or LT options at the same time are not compatible",
                    );
                }
                if gt && lt {
                    return Err("ERR GT and LT options at the same time are not compatible");
                }
                let old = self.deadlines.get(&a[0]).copied();
                let Some(v) = self.get(&a[0]).cloned() else {
                    return Ok(Reply::Int(0));
                };
                if nx && old.is_some()
                    || xx && old.is_none()
                    || gt && at <= old.unwrap_or(i64::MAX)
                    || lt && at >= old.unwrap_or(i64::MAX)
                {
                    return Ok(Reply::Int(0));
                }
                if at <= now {
                    self.delete(&a[0]);
                } else {
                    self.store(&a[0], v, Some(at));
                }
                Ok(Reply::Int(1))
            }
            Persist if a.len() == 1 => {
                if self.deadlines.contains_key(&a[0]) {
                    let val = self.get(&a[0]).unwrap().clone();
                    self.store(&a[0], val, None);
                    Ok(Reply::Int(1))
                } else {
                    Ok(Reply::Int(0))
                }
            }
            Getex if !a.is_empty() => {
                let val = string(self.get(&a[0]))?;
                let ttl = match &a[1..] {
                    [] => return Ok(optional(val)),
                    [w] if eq(w, b"PERSIST") => None,
                    [w, n] => Some(named_deadline(w, n, now)?),
                    _ => return Err(SYNTAX),
                };
                if let Some(v) = &val {
                    self.store(&a[0], Object::string(v.clone()), ttl);
                    self.expire_key(&a[0], now);
                }
                Ok(optional(val))
            }
            Hset | Hmset | Hsetnx | Hincrby | Hget | Hmget | Hdel | Hgetall | Hkeys | Hvals
            | Hlen | Hexists | Hscan => self.hash(op, a, now),
            Sadd | Srem | Smembers | Sismember | Scard | Sscan => self.set_members(op, a),
            Lpush | Rpush | Lpushx | Rpushx | Lpop | Rpop | Lrange | Llen | Lindex | Lset
            | Ltrim | Lrem | Linsert | Lpos | Lmove | Rpoplpush | Blpop | Brpop | Blmove
            | Brpoplpush | Lmpop | Blmpop => self.list_command(op, a, now),
            Zadd | Zincrby | Zscore | Zmscore | Zcard | Zrank | Zrevrank | Zrange | Zrevrange
            | Zrangebyscore | Zrevrangebyscore | Zrangebylex | Zrevrangebylex | Zcount
            | Zlexcount | Zrem | Zremrangebyrank | Zremrangebyscore | Zremrangebylex
            | Zrangestore | Zpopmin | Zpopmax | Zunion | Zinter | Zdiff | Zunionstore
            | Zinterstore | Zdiffstore | Zintercard | Zscan | Zrandmember => {
                self.sorted_command(op, a, now)
            }
            Bzpopmin | Bzpopmax | Zmpop | Bzmpop => self.list_command(op, a, now),
            Rvrev if a.is_empty() => {
                let (epoch, rev) = self.feed_cursor();
                Ok(Reply::Array(vec![epoch, rev]))
            }
            Rvsnapshot if a.is_empty() || a.len() == 2 && eq(&a[0], b"MATCH") => {
                self.expire_due(now, usize::MAX);
                let (epoch, rev) = self.feed_cursor();
                Ok(Reply::Array(vec![
                    epoch,
                    rev,
                    Reply::Map(
                        self.data
                            .entries
                            .iter()
                            .filter(|(key, _)| {
                                !self.hidden_key(key) && a.get(1).is_none_or(|pat| glob(pat, key))
                            })
                            .map(|(key, e)| {
                                (
                                    Reply::Bulk(key.clone()),
                                    self.visible_value(&e.value).reply(),
                                )
                            })
                            .collect(),
                    ),
                ]))
            }
            Rvchanges if a.len() == 3 || a.len() == 5 && eq(&a[3], b"MATCH") => self.change_page(a),
            Keys if a.len() == 1 => {
                self.expire_due(now, usize::MAX);
                Ok(collection(
                    self.data
                        .entries
                        .keys()
                        .filter(|k| !self.hidden_key(k) && redis_glob(&a[0], k))
                        .cloned(),
                ))
            }
            Scan if !a.is_empty() => {
                self.expire_due(now, usize::MAX);
                let ScanOptions {
                    pattern: pat, kind, ..
                } = ScanOptions::parse(a, Op::Scan)?;
                Ok(scan_result(
                    self.data
                        .entries
                        .iter()
                        .filter(|(k, e)| {
                            !self.hidden_key(k)
                                && redis_glob(pat, k)
                                && kind.is_none_or(|t| {
                                    e.value.name().as_bytes().eq_ignore_ascii_case(t)
                                })
                        })
                        .map(|(k, _)| k.clone()),
                ))
            }
            _ => Err(ARITY),
        }
    }
    fn set(&mut self, a: &[Bytes], now: i64) -> Result<Reply> {
        let mut expected = None;
        let (mut nx, mut xx, mut get, mut keep, mut ttl) = (false, false, false, false, None);
        let mut i = 2;
        while i < a.len() {
            let w = &a[i];
            i += 1;
            if eq(w, b"NX") {
                nx = true;
            } else if eq(w, b"XX") {
                xx = true;
            } else if eq(w, b"IFREV") && expected.is_none() {
                expected =
                    Some(u64::try_from(integer(a.get(i).ok_or(SYNTAX)?)?).map_err(|_| INTEGER)?);
                i += 1;
            } else if eq(w, b"GET") {
                get = true;
            } else if eq(w, b"KEEPTTL") {
                keep = true;
            } else {
                if ttl.is_some() {
                    return Err(SYNTAX);
                }
                ttl = Some(named_deadline(w, a.get(i).ok_or(SYNTAX)?, now)?);
                i += 1;
            }
        }
        if nx && xx || keep && ttl.is_some() {
            return Err(SYNTAX);
        }
        if expected.is_some_and(|n| n != self.key_revision(&a[0])) {
            return Ok(Reply::Null);
        }
        let old = if get || nx || xx {
            self.get(&a[0])
        } else {
            None
        };
        let previous = if get {
            optional(string(old)?)
        } else {
            Reply::Null
        };
        if nx && old.is_some() || xx && old.is_none() {
            return Ok(previous);
        }
        if keep {
            ttl = self.deadlines.get(&a[0]).copied();
        }
        self.store(&a[0], Object::string(a[1].clone()), ttl);
        if ttl.is_some_and(|at| at <= now) {
            self.delete_because(&a[0], super::notifications::Cause::Expired);
        }
        Ok(if get { previous } else { Reply::ok() })
    }
    fn hash(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        let k = a.first().ok_or(ARITY)?;
        let mut hash = self.field_hash(k)?;
        if matches!(op, Hkeys | Hvals | Hgetall | Hscan) {
            hash.omit_expired(now);
        }
        let h = &hash.values;
        match op {
            Hget | Hexists if a.len() == 2 => Ok(if op == Hget {
                optional(h.get(&a[1]))
            } else {
                Reply::Int(h.contains_key(&a[1]) as i64)
            }),
            Hmget if a.len() >= 2 => Ok(Reply::Array(
                a[1..].iter().map(|f| optional(h.get(f))).collect(),
            )),
            Hgetall if a.len() == 1 => Ok(Object::Hash(h.clone()).reply()),
            Hkeys if a.len() == 1 => Ok(collection(h.keys())),
            Hvals if a.len() == 1 => Ok(collection(h.values())),
            Hlen if a.len() == 1 => Ok(Reply::Int(h.len() as i64)),
            Hset | Hmset | Hsetnx
                if a.len() >= 3 && a.len() % 2 == 1 && (op != Hsetnx || a.len() == 3) =>
            {
                if op == Hsetnx && h.contains_key(&a[1]) {
                    return Ok(Reply::Int(0));
                }
                hash.values.hint((a.len() - 1) / 2, self.collection_limits);
                let mut added = 0;
                for p in a[1..].chunks_exact(2) {
                    hash.set_expiry(&p[0], None);
                    added += i64::from(
                        hash.values
                            .insert_with(p[0].clone(), p[1].clone(), self.collection_limits)
                            .is_none(),
                    );
                }
                self.store_hash(k, hash, &a[1..]);
                Ok(if op == Hmset {
                    Reply::ok()
                } else {
                    Reply::Int(added)
                })
            }
            Hincrby if a.len() == 3 => {
                let next = h
                    .get(&a[1])
                    .map(|v| integer(&v))
                    .transpose()?
                    .unwrap_or(0)
                    .checked_add(integer(&a[2])?)
                    .ok_or("ERR increment or decrement would overflow")?;
                hash.values.insert_with(
                    a[1].clone(),
                    next.to_string().into(),
                    self.collection_limits,
                );
                self.store_hash(k, hash, &a[1..2]);
                Ok(Reply::Int(next))
            }
            Hdel if a.len() >= 2 => {
                let n = a[1..].iter().filter(|f| hash.remove(f).is_some()).count() as i64;
                if n > 0 {
                    self.store_hash(k, hash, &a[1..]);
                }
                Ok(Reply::Int(n))
            }
            Hscan if a.len() >= 2 => {
                let options = ScanOptions::parse(&a[1..], op)?;
                let fields = h
                    .iter()
                    .filter(|(field, _)| redis_glob(options.pattern, field));
                Ok(if options.keys_only {
                    scan_result(fields.map(|(field, _)| field))
                } else {
                    scan_result(fields.flat_map(|(field, value)| [field, value]))
                })
            }
            _ => Err(ARITY),
        }
    }
    fn replace_encoding(&mut self, key: &Bytes, object: Object) {
        self.capture_value(key);
        self.resize_key(key, Some(&object));
        self.data
            .entries
            .get_mut(key)
            .expect("stored collection")
            .value = object;
    }
    fn set_members(&mut self, op: Op, a: &[Bytes]) -> Result<Reply> {
        use Op::*;
        let k = a.first().ok_or(ARITY)?;
        let s = match self.get(k) {
            None if op == Sadd && a.len() >= 2 => {
                Members::seeded(&a[1], a.len() - 1, self.collection_limits)
            }
            None => Members::new(),
            Some(Object::Set(s)) => s.clone(),
            _ => return Err(WRONG),
        };
        match op {
            Smembers if a.len() == 1 => Ok(Object::Set(s).reply()),
            Scard if a.len() == 1 => Ok(Reply::Int(s.len() as i64)),
            Sismember if a.len() == 2 => Ok(Reply::Int(s.contains(&a[1]) as i64)),
            Sadd | Srem if a.len() >= 2 => {
                let before = s.encoding();
                let mut s = s;
                if op == Sadd {
                    s.hint(a.len() - 1, self.collection_limits);
                }
                let mut n = 0;
                for v in &a[1..] {
                    n += i64::from(if op == Sadd {
                        s.insert_with(v.clone(), self.collection_limits).is_none()
                    } else {
                        s.remove(v).is_some()
                    });
                }
                if n > 0 {
                    if s.is_empty() {
                        self.delete(k);
                    } else {
                        self.store_elements(
                            k,
                            Object::Set(s),
                            self.deadlines.get(k).copied(),
                            Some(&a[1..]),
                        );
                    }
                } else if before != s.encoding() {
                    self.replace_encoding(k, Object::Set(s));
                }
                Ok(Reply::Int(n))
            }
            Sscan if a.len() >= 2 => {
                let pat = scan_options(&a[1..])?;
                Ok(scan_result(s.iter().filter(|v| redis_glob(pat, v))))
            }
            _ => Err(ARITY),
        }
    }
}
fn deadline(seconds: bool, absolute: bool, n: &Bytes, now: i64, positive: bool) -> Result<i64> {
    let val = integer(n)?;
    if positive && val <= 0 {
        return Err("ERR invalid expire time");
    }
    let delta = val
        .checked_mul(if seconds { 1000 } else { 1 })
        .ok_or("ERR invalid expire time")?;
    if absolute {
        Ok(delta)
    } else {
        now.checked_add(delta).ok_or("ERR invalid expire time")
    }
}
fn named_deadline(w: &Bytes, n: &Bytes, now: i64) -> Result<i64> {
    if ![b"EX".as_slice(), b"PX", b"EXAT", b"PXAT"]
        .iter()
        .any(|v| eq(w, v))
    {
        return Err(SYNTAX);
    }
    deadline(
        eq(w, b"EX") || eq(w, b"EXAT"),
        eq(w, b"EXAT") || eq(w, b"PXAT"),
        n,
        now,
        true,
    )
}
fn scan_options(a: &[Bytes]) -> Result<&[u8]> {
    Ok(ScanOptions::parse(a, Op::Sscan)?.pattern)
}
struct ScanOptions<'a> {
    pattern: &'a [u8],
    kind: Option<&'a [u8]>,
    keys_only: bool,
}
impl<'a> ScanOptions<'a> {
    fn parse(args: &'a [Bytes], op: Op) -> Result<Self> {
        let Some((cursor, params)) = args.split_first() else {
            return Err(SYNTAX);
        };
        if cursor.is_empty()
            || !cursor.iter().all(u8::is_ascii_digit)
            || std::str::from_utf8(cursor)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .is_none()
        {
            return Err("ERR invalid cursor");
        }
        let mut options = Self {
            pattern: b"*",
            kind: None,
            keys_only: false,
        };
        let mut params = params.iter();
        while let Some(flag) = params.next() {
            if op == Op::Hscan && eq(flag, b"NOVALUES") {
                options.keys_only = true;
                continue;
            }
            let value = params.next().ok_or(SYNTAX)?;
            if eq(flag, b"MATCH") {
                options.pattern = value
            } else if op == Op::Scan && eq(flag, b"TYPE") {
                options.kind = Some(value)
            } else if !eq(flag, b"COUNT") || integer(value)? <= 0 {
                return Err(SYNTAX);
            }
        }
        Ok(options)
    }
}
fn scan_result(vals: impl IntoIterator<Item = Bytes>) -> Reply {
    Reply::Array(vec![Reply::text("0"), collection(vals)])
}
