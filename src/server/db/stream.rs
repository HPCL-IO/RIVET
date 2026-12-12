use super::{ARITY, Db, Object, Op, Reply, Result, SYNTAX, WRONG, collection, eq, integer};
use bytes::Bytes;
use imbl::{OrdMap, OrdSet, Vector};
use serde::{Deserialize, Serialize};
use std::ops::Bound::{Excluded, Unbounded};

mod groups;
mod info;
mod pending;
mod rdb;
pub(in crate::server) mod read;
mod replicate;
mod trim;

#[derive(Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
struct Id(u64, u64);

const ZERO: Id = Id(0, 0);
const MAX: Id = Id(u64::MAX, u64::MAX);
const INVALID_ID: &str = "ERR Invalid stream ID specified as stream command argument";
const NO_GROUP: &str = "NOGROUP No such key or consumer group";
type Fields = Vector<Bytes>;

fn unsigned(raw: &[u8]) -> Result<u64> {
    if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
        return Err(INVALID_ID);
    }
    std::str::from_utf8(raw)
        .unwrap()
        .parse()
        .map_err(|_| INVALID_ID)
}

impl Id {
    fn parse(raw: &[u8], default_seq: u64) -> Result<Self> {
        let mut parts = raw.splitn(2, |b| *b == b'-');
        let ms = unsigned(parts.next().unwrap())?;
        Ok(Self(
            ms,
            parts
                .next()
                .map(unsigned)
                .transpose()?
                .unwrap_or(default_seq),
        ))
    }
    fn bytes(self) -> Bytes {
        format!("{}-{}", self.0, self.1).into()
    }
    fn reply(self) -> Reply {
        Reply::Bulk(self.bytes())
    }
    fn next(self) -> Option<Self> {
        if self.1 == u64::MAX {
            self.0.checked_add(1).map(|n| Self(n, 0))
        } else {
            Some(Self(self.0, self.1 + 1))
        }
    }
    fn prev(self) -> Option<Self> {
        if self.1 == 0 {
            self.0.checked_sub(1).map(|n| Self(n, u64::MAX))
        } else {
            Some(Self(self.0, self.1 - 1))
        }
    }
    fn bound(raw: &[u8], upper: bool) -> Result<Option<Self>> {
        match raw {
            b"-" => Ok(Some(ZERO)),
            b"+" => Ok(Some(MAX)),
            [b'(', rest @ ..] => {
                let id = Self::parse(rest, if upper { u64::MAX } else { 0 })?;
                (if upper { id.prev() } else { id.next() })
                    .map(Some)
                    .ok_or("ERR invalid stream ID for the interval")
            }
            _ => Ok(Some(Self::parse(raw, if upper { u64::MAX } else { 0 })?)),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Delivery {
    consumer: Bytes,
    time: i64,
    count: i64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Consumer {
    seen: i64,
    active: Option<i64>,
    pending: OrdSet<Id>,
}
impl Consumer {
    fn new(now: i64) -> Self {
        Self {
            seen: now,
            active: None,
            pending: OrdSet::new(),
        }
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct Group {
    last: Id,
    read: Option<i64>,
    pending: OrdMap<Id, Delivery>,
    consumers: OrdMap<Bytes, Consumer>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub(in crate::server) struct Stream {
    entries: OrdMap<Id, Fields>,
    // Sparse index of the first ID and live length for each trim unit.
    // Rebuild from the logical sequence after loading a checkpoint.
    #[serde(skip)]
    nodes: OrdMap<Id, usize>,
    last: Id,
    max_deleted: Id,
    added: i64,
    groups: OrdMap<Bytes, Group>,
}

fn entry(id: Id, fields: Option<&Fields>) -> Reply {
    Reply::Array(vec![
        id.reply(),
        fields
            .map(|f| collection(f.iter().cloned()))
            .unwrap_or(Reply::NullArray),
    ])
}

impl Stream {
    pub(super) fn digest_entries(&self) -> impl Iterator<Item = (u64, u64, &Vector<Bytes>)> {
        self.entries.iter().map(|(id, fields)| (id.0, id.1, fields))
    }
    fn index_entry(nodes: &mut OrdMap<Id, usize>, id: Id, limit: usize) {
        if let Some(&(head, len)) = nodes.get_max()
            && (limit == 0 || len < limit)
        {
            nodes.insert(head, len + 1);
        } else {
            nodes.insert(id, 1);
        }
    }

    fn remove_entry(&mut self, id: Id) -> bool {
        if self.entries.remove(&id).is_none() {
            return false;
        }
        if let Some((&head, &len)) = self.nodes.range(..=id).next_back() {
            if len == 1 {
                self.nodes.remove(&head);
            } else {
                self.nodes.insert(head, len - 1);
            }
        }
        true
    }

    pub(super) fn index_nodes(&mut self, limit: usize) {
        if self.nodes.is_empty() {
            for &id in self.entries.keys() {
                Self::index_entry(&mut self.nodes, id, limit);
            }
        }
    }
    pub(super) fn release_effort(&self) -> usize {
        self.entries.len().saturating_add(self.groups.len())
    }
    pub(super) fn element_names(
        &self,
        previous: Option<&Self>,
        names: &mut std::collections::BTreeSet<Bytes>,
    ) {
        use imbl::ordmap::DiffItem;
        if let Some(old) = previous {
            names.extend(old.entries.diff(&self.entries).map(|delta| match delta {
                DiffItem::Add(id, _)
                | DiffItem::Remove(id, _)
                | DiffItem::Update { new: (id, _), .. } => id.bytes(),
            }));
        } else {
            names.extend(self.entries.keys().map(|id| id.bytes()));
        }
    }
    pub(super) fn element(&self, name: &Bytes) -> Option<Reply> {
        let id = Id::parse(name, 0).ok()?;
        Some(collection(self.entries.get(&id)?.iter().cloned()))
    }
    pub(super) fn entries_reply(&self) -> Reply {
        Reply::Array(
            self.entries
                .iter()
                .map(|(id, f)| entry(*id, Some(f)))
                .collect(),
        )
    }
    fn generate(&self, raw: &[u8], now: i64) -> Result<Id> {
        let id = if raw == b"*" {
            let ms = now.max(0) as u64;
            if ms > self.last.0 {
                Id(ms, 0)
            } else {
                self.last
                    .next()
                    .ok_or("ERR The stream has exhausted the last possible ID")?
            }
        } else if let Some(ms) = raw.strip_suffix(b"-*") {
            let ms = unsigned(ms)?;
            Id(
                ms,
                if ms == self.last.0 {
                    self.last.1.checked_add(1).ok_or(ID_NOT_GREATER)?
                } else {
                    0
                },
            )
        } else {
            Id::parse(raw, 0)?
        };
        if id == ZERO {
            return Err("ERR The ID specified in XADD must be greater than 0-0");
        }
        if id <= self.last {
            return Err(ID_NOT_GREATER);
        }
        Ok(id)
    }
    fn range(&self, args: &[Bytes], rev: bool) -> Result<Reply> {
        let count = match &args[2..] {
            [] => usize::MAX,
            [flag, n] if eq(flag, b"COUNT") => integer(n)?.max(0) as usize,
            _ => return Err(SYNTAX),
        };
        let lower = Id::bound(&args[usize::from(rev)], false)?;
        let upper = Id::bound(&args[usize::from(!rev)], true)?;
        match (lower, upper) {
            (Some(lo), Some(hi)) if lo <= hi => {
                let rows = self.entries.range(lo..=hi);
                let row = |(id, f): (&Id, &Fields)| entry(*id, Some(f));
                Ok(Reply::Array(if rev {
                    rows.rev().take(count).map(row).collect()
                } else {
                    rows.take(count).map(row).collect()
                }))
            }
            _ => Ok(Reply::Array(Vec::new())),
        }
    }
    fn inferred_read(&self, id: Id) -> Option<i64> {
        if self.added == 0 || self.entries.is_empty() && id <= self.last || id == self.last {
            return Some(self.added);
        }
        if id > self.last || (id != ZERO && id < self.max_deleted) {
            return None;
        }
        let first = self.entries.get_min()?.0;
        if self.max_deleted >= first || id > first {
            return None;
        }
        Some(self.added - self.entries.len() as i64 + i64::from(id == first))
    }

    fn lag(&self, group: &Group) -> Option<i64> {
        let Some(&(first, _)) = self.entries.get_min() else {
            return Some(0);
        };
        if group.last < first && self.max_deleted < first {
            return Some(self.entries.len() as i64);
        }
        let read = group
            .read
            .filter(|_| !self.has_tombstones_after(group.last))
            .or_else(|| self.inferred_read(group.last))?;
        Some(self.added - read)
    }

    fn has_tombstones_after(&self, id: Id) -> bool {
        self.max_deleted != ZERO && self.max_deleted >= id && !self.entries.is_empty()
    }

    fn advance_group(&self, group: &mut Group, next: Id) {
        group.read = if self
            .entries
            .get_min()
            .is_some_and(|(first, _)| group.last >= *first)
            && !self.has_tombstones_after(group.last)
            && group.read.is_some()
        {
            group.read.and_then(|n| n.checked_add(1))
        } else {
            self.inferred_read(next)
        };
        group.last = next;
    }
}

const ID_NOT_GREATER: &str =
    "ERR The ID specified in XADD is equal or smaller than the target stream top item";

impl Db {
    fn stream(&self, key: &Bytes) -> Result<Option<&Stream>> {
        match self.get(key) {
            Some(Object::Stream(stream)) => Ok(Some(stream)),
            None => Ok(None),
            _ => Err(WRONG),
        }
    }
    fn write_group(&mut self, key: &Bytes, stream: Stream, event: Option<&'static str>) {
        let previous = std::mem::replace(
            &mut self.notice_cause,
            super::super::notifications::Cause::Stream(event),
        );
        self.write_stream(key, stream);
        self.notice_cause = previous;
    }

    fn write_stream(&mut self, key: &Bytes, stream: Stream) {
        self.update(key, Object::Stream(Box::new(stream)));
    }
    pub(super) fn stream_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        if matches!(op, Xgroup | Xinfo) {
            if a.first().is_some_and(|sub| eq(sub, b"HELP")) {
                return match (op, a.len()) {
                    (Xgroup, 1) => Ok(Reply::Array(
                        [
                            "CREATE key group id|$ [MKSTREAM] [ENTRIESREAD count]",
                            "SETID key group id|$ [ENTRIESREAD count]",
                            "DESTROY key group",
                            "CREATECONSUMER key group consumer",
                            "DELCONSUMER key group consumer",
                            "HELP",
                        ]
                        .into_iter()
                        .map(Reply::text)
                        .collect(),
                    )),
                    (Xinfo, 1) => Ok(Reply::Array(
                        [
                            "STREAM key [FULL [COUNT count]]",
                            "GROUPS key",
                            "CONSUMERS key group",
                            "HELP",
                        ]
                        .into_iter()
                        .map(Reply::text)
                        .collect(),
                    )),
                    (Xgroup, _) => Err("ERR wrong number of arguments for 'xgroup|help' command"),
                    _ => Err("ERR wrong number of arguments for 'xinfo|help' command"),
                };
            }
            if a.len() < 2 {
                return Err(ARITY);
            }
            self.expire_key(&a[1], now);
            return if op == Xgroup {
                self.group_command(a, now)
            } else {
                self.stream_info(a, now)
            };
        }
        if matches!(op, Xread | Xreadgroup) {
            let request = self.read_request(op, a, now)?;
            return Ok(self
                .read_streams(&request, now, true)?
                .unwrap_or(Reply::NullArray));
        }
        if matches!(op, Xack | Xpending | Xclaim | Xautoclaim) {
            return self.pending_command(op, a, now);
        }
        let key = &a[0];
        let existing = self.stream(key)?;
        let mut s = existing.cloned().unwrap_or_default();
        match op {
            Xlen => Ok(Reply::Int(s.entries.len() as i64)),
            Xrange | Xrevrange => s.range(&a[1..], op == Xrevrange),
            Xadd => {
                let (opts, args) = trim::Options::parse(&a[1..], true)?;
                let [raw_id, fields @ ..] = args else {
                    return Err(ARITY);
                };
                if fields.is_empty() || !fields.len().is_multiple_of(2) {
                    return Err(ARITY);
                }
                let id = s.generate(raw_id, now)?;
                if opts.no_create && existing.is_none() {
                    return Ok(Reply::Null);
                }
                Stream::index_entry(&mut s.nodes, id, self.stream_node_entries);
                s.entries.insert(id, fields.iter().cloned().collect());
                s.added = s.added.checked_add(1).ok_or("ERR stream length overflow")?;
                s.last = id;
                opts.apply(&mut s, self.stream_node_entries);
                self.write_stream(key, s);
                Ok(id.reply())
            }
            Xtrim => {
                let (opts, tail) = trim::Options::parse(&a[1..], false)?;
                if !tail.is_empty() {
                    return Err(SYNTAX);
                }
                let removed = opts.apply(&mut s, self.stream_node_entries);
                if removed > 0 {
                    self.write_stream(key, s);
                }
                Ok(Reply::Int(removed as i64))
            }
            Xdel => {
                let ids = a[1..]
                    .iter()
                    .map(|raw| Id::parse(raw, 0))
                    .collect::<Result<Vec<_>>>()?;
                let mut removed = 0;
                for id in ids {
                    if s.remove_entry(id) {
                        s.max_deleted = s.max_deleted.max(id);
                        removed += 1;
                    }
                }
                if removed > 0 {
                    self.write_stream(key, s);
                }
                Ok(Reply::Int(removed))
            }
            Xsetid => {
                let id = Id::parse(&a[1], 0)?;
                if id < s.max_deleted {
                    return Err(
                        "ERR stream ID or entries added is smaller than the stored metadata",
                    );
                }
                let mut opts = a[2..].chunks_exact(2);
                if !opts.remainder().is_empty() {
                    return Err(SYNTAX);
                }
                for pair in &mut opts {
                    if eq(&pair[0], b"ENTRIESADDED") {
                        s.added = integer(&pair[1])?;
                        if s.added < 0 {
                            return Err("ERR entries_added must be positive");
                        }
                    } else if eq(&pair[0], b"MAXDELETEDID") {
                        let deleted = Id::parse(&pair[1], 0)?;
                        if deleted != ZERO {
                            s.max_deleted = deleted;
                        }
                    } else {
                        return Err(SYNTAX);
                    }
                }
                if existing.is_none() {
                    return Err("ERR no such key");
                }
                if s.entries.get_max().is_some_and(|(last, _)| *last > id)
                    || s.max_deleted > id
                    || s.added < s.entries.len() as i64
                {
                    return Err(
                        "ERR stream ID or entries added is smaller than the stored metadata",
                    );
                }
                s.last = id;
                self.write_stream(key, s);
                Ok(Reply::ok())
            }
            Xdelex | Xackdel => {
                let (replies, changed) = trim::delete_ids(&mut s, op, &a[1..])?;
                if changed {
                    self.write_stream(key, s);
                }
                Ok(replies)
            }
            _ => Err(ARITY),
        }
    }
}
