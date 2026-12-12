//! Protocol-independent operations shared by embedded and network tables.
//!
//! An invocation observes one table at a time. A batch is planned against a
//! stable view, including earlier writes, before any mutation is published.
use crate::{Bytes, Change, Entry, Revision, State};
use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroUsize,
};

pub mod access;
mod vector;
pub use vector::dot;

pub const MAX_ITEMS: usize = 4096;
pub const MAX_FRAME: usize = 16 * 1024 * 1024;
pub const MAX_EPOCH: usize = 128;

#[derive(Clone, Debug, PartialEq)]
pub enum Operation {
    Get,
    Put(Bytes),
    Delete,
    Add(i64),
    Dot(Bytes),
}
impl Operation {
    pub fn writes(&self) -> bool {
        matches!(self, Self::Put(_) | Self::Delete | Self::Add(_))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Item {
    pub key: Bytes,
    pub expected: Option<Revision>,
    pub op: Operation,
}
impl Item {
    pub fn new(key: impl Into<Bytes>, op: Operation) -> Self {
        Self {
            key: key.into(),
            expected: None,
            op,
        }
    }
    pub fn at(mut self, revision: Revision) -> Self {
        self.expected = Some(revision);
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Outcome {
    pub revision: Revision,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Missing,
    Bytes(Bytes),
    Written,
    Deleted,
    Integer(i64),
    Float(f64),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Invalid,
    TooLarge,
    Conflict,
    WrongType,
    Overflow,
    Denied,
    ReadOnly,
    Capacity,
    Unavailable,
    Auth,
    Unsupported,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure {
    pub index: usize,
    pub fault: Fault,
}
impl Failure {
    pub const fn global(fault: Fault) -> Self {
        Self {
            index: usize::MAX,
            fault,
        }
    }
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.index == usize::MAX {
            write!(f, "{:?}", self.fault)
        } else {
            write!(f, "item {}: {:?}", self.index, self.fault)
        }
    }
}
impl std::error::Error for Failure {}

/// A single-owner binary table. The caller supplies a fresh epoch on each
/// restart and synchronizes access when sharing a store between threads.
pub struct Store {
    state: State<Bytes, Bytes>,
    epoch: Bytes,
}
impl Store {
    pub fn new(capacity: NonZeroUsize, epoch: Bytes) -> Self {
        assert!(
            !epoch.is_empty() && epoch.len() <= MAX_EPOCH,
            "invalid epoch"
        );
        Self {
            state: State {
                entries: HashMap::new(),
                events: VecDeque::new(),
                capacity: capacity.get(),
                revision: 0,
            },
            epoch,
        }
    }
    /// Restore a validated snapshot. The retained changes must be a contiguous
    /// suffix of the supplied history, including the most recent mutation.
    pub fn from_snapshot(
        capacity: NonZeroUsize,
        epoch: Bytes,
        revision: Revision,
        entries: HashMap<Bytes, Entry>,
        mut events: VecDeque<Change<Bytes>>,
    ) -> Result<Self, Fault> {
        if epoch.is_empty() || epoch.len() > MAX_EPOCH || (events.is_empty() && revision != 0) {
            return Err(Fault::Invalid);
        }
        let before = revision
            .checked_sub(events.len() as u64)
            .ok_or(Fault::Invalid)?;
        let mut live = std::collections::HashSet::with_capacity(entries.len());
        for (key, entry) in &entries {
            if entry.revision == 0 || entry.revision > revision || !live.insert(entry.revision) {
                return Err(Fault::Invalid);
            }
            if entry.revision > before {
                let change = &events[(entry.revision - before - 1) as usize];
                if change.key != key || change.value.as_ref() != Some(&entry.value) {
                    return Err(Fault::Invalid);
                }
            }
        }
        let mut seen = std::collections::HashSet::new();
        for (i, change) in events.iter().enumerate().rev() {
            if change.revision != before + i as u64 + 1 {
                return Err(Fault::Invalid);
            }
            if seen.insert(&change.key)
                && entries.get(&change.key).map(|e| e.revision)
                    != change.value.as_ref().map(|_| change.revision)
            {
                return Err(Fault::Invalid);
            }
        }
        events.drain(..events.len().saturating_sub(capacity.get()));
        Ok(Self {
            state: State {
                entries,
                events,
                capacity: capacity.get(),
                revision,
            },
            epoch,
        })
    }

    /// Resize the retained suffix without recreating events that already expired.
    pub fn set_history_capacity(&mut self, capacity: NonZeroUsize) {
        let events = &mut self.state.events;
        events.drain(..events.len().saturating_sub(capacity.get()));
        self.state.capacity = capacity.get();
    }

    pub fn entries(&self) -> impl ExactSizeIterator<Item = (&Bytes, &Entry)> {
        self.state.entries.iter()
    }
    pub fn events(&self) -> impl ExactSizeIterator<Item = &Change<Bytes>> {
        self.state.events.iter()
    }

    /// Call the persistence hook after validation, immediately before publishing
    /// effective writes. On an error the store and its change ring remain intact.
    pub fn execute_with_commit(
        &mut self,
        epoch: &[u8],
        items: &[Item],
        commit: impl FnOnce(Revision, Revision) -> Result<(), Fault>,
    ) -> Result<Vec<Outcome>, Failure> {
        execute_with_commit(self, epoch, items, commit)
    }

    pub fn epoch(&self) -> &Bytes {
        &self.epoch
    }
    pub fn revision(&self) -> Revision {
        self.state.revision
    }
    pub fn get(&self, key: &[u8]) -> Option<&Entry> {
        self.state.entries.get(key)
    }
    pub fn changes_since(
        &self,
        revision: Revision,
    ) -> Result<impl Iterator<Item = &Change<Bytes>>, crate::Lagged> {
        let next = self
            .state
            .revision
            .saturating_sub(self.state.events.len() as u64);
        if revision < next || revision > self.state.revision {
            return Err(crate::Lagged {
                missed: next.saturating_sub(revision),
                oldest_available: next.saturating_add(1),
            });
        }
        Ok(self.state.events.iter().skip((revision - next) as usize))
    }
    pub fn execute(&mut self, epoch: &[u8], items: &[Item]) -> Result<Vec<Outcome>, Failure> {
        execute(self, epoch, items)
    }
}

/// Table backends share the planner. They own indexing, persistence and
/// concurrent publication policy. Local stores number individual mutations.
/// A coordinated cluster decision has a single durable feed revision.
pub(crate) trait Table {
    const GROUP_REVISION: bool = false;
    fn epoch(&self) -> &Bytes;
    fn revision(&self) -> Revision;
    fn version(&self, key: &Bytes) -> Revision;
    fn read(&mut self, key: &Bytes) -> Result<Option<Entry>, Fault>;
    fn apply(&mut self, key: &Bytes, update: Update<'_>, frame: usize);
}

#[derive(Clone, Copy)]
pub(crate) enum Update<'a> {
    Put(&'a Bytes),
    Add(i64),
    Delete,
}
impl Update<'_> {
    fn read(self) -> Option<Bytes> {
        match self {
            Self::Put(value) => Some(value.clone()),
            Self::Add(n) => Some(decimal(n)),
            Self::Delete => None,
        }
    }
}
fn decimal(n: i64) -> Bytes {
    Bytes::copy_from_slice(itoa::Buffer::new().format(n).as_bytes())
}

/// Bound the fraction of a large incoming batch retained by one small field.
pub(crate) fn retained(bytes: &Bytes, frame: usize) -> Bytes {
    if bytes.len() < 256 || bytes.len() < frame / 4 {
        Bytes::copy_from_slice(bytes)
    } else {
        bytes.clone()
    }
}
impl Table for Store {
    fn epoch(&self) -> &Bytes {
        self.epoch()
    }
    fn revision(&self) -> Revision {
        self.revision()
    }
    fn version(&self, key: &Bytes) -> Revision {
        self.get(key).map_or(0, |e| e.revision)
    }
    fn read(&mut self, key: &Bytes) -> Result<Option<Entry>, Fault> {
        Ok(self.get(key).cloned())
    }
    fn apply(&mut self, key: &Bytes, update: Update<'_>, frame: usize) {
        let value = match update {
            Update::Put(v) => retained(v, frame),
            Update::Add(n) => decimal(n),
            Update::Delete => {
                self.state.take(key);
                return;
            }
        };
        self.state.put(retained(key, frame), value);
    }
}

struct Mutation<'a> {
    key: &'a Bytes,
    revision: Revision,
    update: Update<'a>,
}
#[derive(Default)]
struct Pending<'a> {
    writes: Vec<Mutation<'a>>,
    latest: HashMap<&'a [u8], usize>,
}
impl<'a> Pending<'a> {
    fn stage(&mut self, key: &'a Bytes, revision: Revision, update: Update<'a>) {
        self.latest.insert(key.as_ref(), self.writes.len());
        self.writes.push(Mutation {
            key,
            revision,
            update,
        });
    }
    fn lookup(&self, key: &Bytes) -> Option<&Mutation<'a>> {
        self.latest.get(key.as_ref()).map(|i| &self.writes[*i])
    }
}

pub(crate) fn parse_counter(s: &[u8]) -> Result<i64, Fault> {
    let s = std::str::from_utf8(s).map_err(|_| Fault::WrongType)?;
    if s.starts_with('+') || s.starts_with("-0") || (s.len() > 1 && s.starts_with('0')) {
        return Err(Fault::WrongType);
    }
    s.parse().map_err(|_| Fault::WrongType)
}
pub(crate) fn add_counter(old: Option<&[u8]>, delta: i64) -> Result<i64, Fault> {
    old.map(parse_counter)
        .transpose()?
        .unwrap_or(0)
        .checked_add(delta)
        .ok_or(Fault::Overflow)
}

/// A byte budget for clients retaining the whole result until commit.
fn cost(value: &Value) -> usize {
    match value {
        Value::Bytes(v) => 13 + v.len(),
        Value::Integer(_) | Value::Float(_) => 17,
        _ => 9,
    }
}

pub(crate) fn execute<T: Table>(
    table: &mut T,
    epoch: &[u8],
    items: &[Item],
) -> Result<Vec<Outcome>, Failure> {
    execute_with_commit(table, epoch, items, |_, _| Ok(()))
}

fn execute_with_commit<T: Table>(
    table: &mut T,
    epoch: &[u8],
    items: &[Item],
    commit: impl FnOnce(Revision, Revision) -> Result<(), Fault>,
) -> Result<Vec<Outcome>, Failure> {
    if items.len() > MAX_ITEMS || epoch.len() > MAX_EPOCH {
        return Err(Failure::global(Fault::TooLarge));
    }
    if !epoch.is_empty() && epoch != table.epoch().as_ref() {
        return Err(Failure::global(Fault::Conflict));
    }
    let mut output_size = 18 + table.epoch().len();
    let mut input_size = 20 + epoch.len();
    let mut simple_puts = true;
    let mut simple_gets = true;
    for (index, item) in items.iter().enumerate() {
        if item.expected.is_some() && epoch.is_empty() {
            return Err(Failure {
                index,
                fault: Fault::Invalid,
            });
        }
        simple_gets &= item.expected.is_none() && matches!(item.op, Operation::Get);
        simple_puts &= item.expected.is_none() && matches!(item.op, Operation::Put(_));
        let extra = match &item.op {
            Operation::Put(v) | Operation::Dot(v) => v.len().saturating_add(4),
            Operation::Add(_) => 8,
            _ => 0,
        };
        input_size = input_size
            .saturating_add(if item.expected.is_some() { 14 } else { 6 })
            .saturating_add(item.key.len())
            .saturating_add(extra);
        if input_size > MAX_FRAME {
            return Err(Failure {
                index,
                fault: Fault::TooLarge,
            });
        }
    }
    let mut outcomes = Vec::with_capacity(items.len());
    if simple_gets {
        for (index, item) in items.iter().enumerate() {
            let entry = table
                .read(&item.key)
                .map_err(|fault| Failure { index, fault })?;
            let (revision, value) = match entry {
                Some(e) => (e.revision, Value::Bytes(e.value)),
                None => (0, Value::Missing),
            };
            output_size = output_size.saturating_add(cost(&value));
            if output_size > MAX_FRAME {
                return Err(Failure {
                    index,
                    fault: Fault::TooLarge,
                });
            }
            outcomes.push(Outcome { revision, value });
        }
        return Ok(outcomes);
    }
    let mut cursor = table.revision();
    // After preflight this whole class of writes is infallible. No overlay,
    // reads or per-key guard lookup is needed, even for duplicate keys.
    if simple_puts && !T::GROUP_REVISION {
        let next = cursor
            .checked_add(items.len() as u64)
            .ok_or(Failure::global(Fault::Overflow))?;
        commit(cursor, next).map_err(Failure::global)?;
        for item in items {
            let Operation::Put(ref bytes) = item.op else {
                unreachable!()
            };
            table.apply(&item.key, Update::Put(bytes), input_size);
            cursor += 1;
            outcomes.push(Outcome {
                revision: cursor,
                value: Value::Written,
            });
        }
        return Ok(outcomes);
    }
    let mut pending = Pending::default();
    for (index, item) in items.iter().enumerate() {
        let fail = |fault| Failure { index, fault };
        let key = &item.key;
        let staged = pending.lookup(key);
        let version = || {
            staged.map_or_else(
                || table.version(key),
                |m| {
                    if matches!(m.update, Update::Delete) {
                        0
                    } else {
                        m.revision
                    }
                },
            )
        };
        if item.expected.is_some_and(|v| v != version()) {
            return Err(fail(Fault::Conflict));
        }
        let read = matches!(
            item.op,
            Operation::Get | Operation::Add(_) | Operation::Dot(_)
        );
        let exists = matches!(item.op, Operation::Delete) && version() != 0;
        let current = if !read {
            None
        } else if let Some(m) = staged {
            m.update.read().map(|value| Entry {
                revision: m.revision,
                value,
            })
        } else {
            table.read(key).map_err(fail)?
        };
        let mut revision = current.as_ref().map_or(0, |e| e.revision);
        if item.op.writes() && (!matches!(item.op, Operation::Delete) || exists) {
            cursor = if T::GROUP_REVISION {
                table
                    .revision()
                    .checked_add(1)
                    .filter(|v| *v <= i64::MAX as u64)
            } else {
                cursor.checked_add(1)
            }
            .ok_or_else(|| fail(Fault::Overflow))?;
            revision = cursor;
        }
        let value = match &item.op {
            Operation::Get => current.map_or(Value::Missing, |e| Value::Bytes(e.value)),
            Operation::Put(bytes) => {
                pending.stage(key, cursor, Update::Put(bytes));
                Value::Written
            }
            Operation::Delete if exists => {
                pending.stage(key, cursor, Update::Delete);
                Value::Deleted
            }
            Operation::Delete => Value::Missing,
            Operation::Add(delta) => {
                let v = add_counter(current.as_ref().map(|e| e.value.as_ref()), *delta)
                    .map_err(fail)?;
                pending.stage(key, cursor, Update::Add(v));
                Value::Integer(v)
            }
            Operation::Dot(vector) => match current {
                Some(entry) => Value::Float(dot(&entry.value, vector).map_err(fail)?),
                None => Value::Missing,
            },
        };
        output_size = output_size.saturating_add(cost(&value));
        if output_size > MAX_FRAME {
            return Err(fail(Fault::TooLarge));
        }
        outcomes.push(Outcome { revision, value });
    }
    if !pending.writes.is_empty() {
        commit(table.revision(), cursor).map_err(Failure::global)?;
    }
    for m in pending.writes {
        table.apply(m.key, m.update, input_size);
    }
    Ok(outcomes)
}
