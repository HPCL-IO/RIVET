use super::{Reply, Row, SortedSet};
use crate::server::db::{listpack::Builder, rdb::packed::Packed};
use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(in crate::server) struct Limits {
    pub entries: usize,
    pub value: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            entries: 128,
            value: 64,
        }
    }
}

#[derive(Clone)]
pub(in crate::server) enum StoredSet {
    Packed { bytes: Bytes, len: usize },
    Indexed(Arc<SortedSet>),
    Restored(Arc<SortedSet>),
}

fn rows(bytes: &Bytes, len: usize) -> impl ExactSizeIterator<Item = Row> + use<> {
    let mut reader = Packed::listpack(bytes.clone());
    (0..len).map(move |_| {
        let member = reader.listpack_item().expect("stored sorted set member");
        let value = reader.listpack_item().expect("stored sorted set score");
        let score = std::str::from_utf8(&value)
            .expect("stored decimal score")
            .parse()
            .expect("stored numeric score");
        (member, score)
    })
}

fn pack(set: &SortedSet, limits: Limits) -> Option<Bytes> {
    if set.order.len() > limits.entries {
        return None;
    }
    let mut budget = 7usize;
    for (key, _) in &set.order {
        if key.len() > limits.value {
            return None;
        }
        budget = budget.checked_add(key.len())?.checked_add(64)?;
        if budget > (1 << 30) {
            return None;
        }
    }
    let mut builder = Builder::new();
    for (key, score) in &set.order {
        for field in [
            key.as_ref(),
            crate::protocol::double_text(*score).as_bytes(),
        ] {
            if let Some(n) = field
                .first()
                .filter(|_| field.len() == 1 && field[0].is_ascii_digit())
            {
                builder.number((n - b'0') as usize).ok()?;
            } else {
                builder.string(field).ok()?;
            }
        }
    }
    builder.finish().ok().map(Bytes::from)
}

impl StoredSet {
    pub(super) fn new(set: SortedSet, limits: Limits, indexed: bool) -> Self {
        if !indexed && let Some(bytes) = pack(&set, limits) {
            return Self::Packed {
                bytes,
                len: set.order.len(),
            };
        }
        Self::Indexed(Arc::new(set))
    }
    pub(in crate::server::db) fn prepare(&mut self, limits: Limits) {
        if let Self::Restored(set) = self {
            *self = match pack(set, limits) {
                Some(bytes) => Self::Packed {
                    bytes,
                    len: set.order.len(),
                },
                None => Self::Indexed(set.clone()),
            };
        }
    }
    pub(in crate::server::db) fn len(&self) -> usize {
        match self {
            Self::Packed { len, .. } => *len,
            Self::Indexed(z) | Self::Restored(z) => z.order.len(),
        }
    }
    pub(in crate::server::db) fn is_indexed(&self) -> bool {
        matches!(self, Self::Indexed(_))
    }
    pub(in crate::server) fn encoding(&self) -> &'static str {
        match self {
            Self::Packed { .. } => "listpack",
            _ => "skiplist",
        }
    }
    pub(in crate::server) fn memory(&self) -> u64 {
        match self {
            Self::Packed { bytes, .. } => 24 + bytes.len() as u64,
            Self::Indexed(set) | Self::Restored(set) => {
                96 + set.order.iter().map(|r| 96 + r.0.len() as u64).sum::<u64>()
            }
        }
    }
    pub(in crate::server::db) fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Packed { bytes: a, .. }, Self::Packed { bytes: b, .. }) => {
                a.as_ptr() == b.as_ptr() && a.len() == b.len()
            }
            (Self::Indexed(a), Self::Indexed(b)) | (Self::Restored(a), Self::Restored(b)) => {
                Arc::ptr_eq(a, b)
            }
            _ => false,
        }
    }
    pub(in crate::server::db) fn ordered_members(&self) -> Box<dyn Iterator<Item = Bytes> + '_> {
        match self {
            Self::Packed { bytes, len } => Box::new(rows(bytes, *len).map(|row| row.0)),
            Self::Indexed(z) | Self::Restored(z) => {
                Box::new(z.order.iter().map(|row| row.0.clone()))
            }
        }
    }
    pub(in crate::server::db) fn members(&self) -> Box<dyn Iterator<Item = Bytes> + '_> {
        match self {
            Self::Packed { bytes, len } => Box::new(rows(bytes, *len).map(|r| r.0)),
            Self::Indexed(set) | Self::Restored(set) => Box::new(set.scores.keys().cloned()),
        }
    }
    pub(in crate::server::db) fn score(&self, key: &Bytes) -> Option<f64> {
        match self {
            Self::Packed { bytes, len } => rows(bytes, *len).find(|r| r.0 == key).map(|r| r.1),
            Self::Indexed(set) | Self::Restored(set) => set.scores.get(key).copied(),
        }
    }
    pub(in crate::server::db) fn expanded(&self) -> SortedSet {
        match self {
            Self::Packed { bytes, len } => {
                let order: imbl::Vector<_> = rows(bytes, *len).collect();
                SortedSet {
                    scores: order.iter().cloned().collect(),
                    order,
                }
            }
            Self::Indexed(set) | Self::Restored(set) => set.as_ref().clone(),
        }
    }
    pub(in crate::server::db) fn reply(&self) -> Reply {
        match self {
            Self::Packed { bytes, len } => Reply::Scored(rows(bytes, *len).collect()),
            Self::Indexed(set) | Self::Restored(set) => set.reply(),
        }
    }
}

impl From<SortedSet> for StoredSet {
    fn from(set: SortedSet) -> Self {
        Self::Restored(Arc::new(set))
    }
}

impl Serialize for StoredSet {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Packed { bytes, len } => s.collect_seq(rows(bytes, *len)),
            Self::Indexed(set) | Self::Restored(set) => set.order.serialize(s),
        }
    }
}
impl<'de> Deserialize<'de> for StoredSet {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        SortedSet::deserialize(d).map(Self::from)
    }
}
