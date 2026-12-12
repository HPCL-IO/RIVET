use super::packing::{Listpack, integer};
use bytes::Bytes;
use imbl::HashMap;
use std::ops::Range;

#[derive(Clone, Default)]
pub(in crate::server) struct PackedHash {
    data: Listpack,
    expirations: bool,
}

type Record = (Range<usize>, [Bytes; 2], i64);

impl PackedHash {
    pub(super) fn plain(data: Listpack) -> Self {
        Self {
            data,
            expirations: false,
        }
    }
    pub(super) fn len(&self) -> usize {
        self.data.len() / self.width()
    }
    fn width(&self) -> usize {
        if self.expirations { 3 } else { 2 }
    }
    pub(super) fn ptr_eq(&self, other: &Self) -> bool {
        self.data.ptr_eq(&other.data)
    }
    pub(super) fn size(&self) -> usize {
        self.data.size()
    }
    pub(super) fn encoding(&self) -> &'static str {
        if self.expirations {
            "listpackex"
        } else {
            "listpack"
        }
    }
    pub(super) fn iter(&self) -> Box<dyn Iterator<Item = Record>> {
        if self.expirations {
            Box::new(self.data.iter::<3>().map(|(span, [field, value, ttl])| {
                (
                    span,
                    [field, value],
                    integer(&ttl).expect("stored integer expiration"),
                )
            }))
        } else {
            Box::new(
                self.data
                    .iter::<2>()
                    .map(|(span, values)| (span, values, 0)),
            )
        }
    }
    pub(super) fn fits(&self, field: &Bytes, value: &Bytes) -> bool {
        if self.expirations {
            self.data.fits(&[field, value, b"70368744177663"])
        } else {
            self.data.fits(&[field, value])
        }
    }
    pub(super) fn replace(
        &mut self,
        old: Option<Record>,
        field: &Bytes,
        value: &Bytes,
    ) -> Option<Bytes> {
        let removed = if old.is_some() { self.width() } else { 0 };
        let (span, previous, ttl) = old.map_or_else(
            || (self.data.end(), None, 0),
            |(span, [_, v], ttl)| (span, Some(v), ttl),
        );
        if self.expirations {
            self.data
                .replace(span, removed, &[field, value, ttl.to_string().as_bytes()]);
        } else {
            self.data.replace(span, removed, &[field, value]);
        }
        previous
    }
    pub(super) fn remove(&mut self, record: Record) -> Bytes {
        let (span, [_, value], _) = record;
        self.data.replace(span, self.width(), &[]);
        value
    }
    pub(super) fn sync_expiry(&mut self, deadlines: &HashMap<Bytes, i64>) -> bool {
        if (!self.expirations && deadlines.is_empty())
            || (self.expirations
                && self
                    .iter()
                    .all(|(_, [field, _], ttl)| deadlines.get(&field).copied().unwrap_or(0) == ttl))
        {
            return true;
        }
        let mut rows: Vec<_> = self
            .iter()
            .map(|(_, [field, value], _)| {
                (
                    deadlines.get(&field).copied().unwrap_or(i64::MAX),
                    field,
                    value,
                )
            })
            .collect();
        rows.sort_by_key(|(at, _, _)| *at);
        let entries = rows.into_iter().flat_map(|(at, field, value)| {
            let ttl = if at == i64::MAX { 0 } else { at };
            [field, value, ttl.to_string().into()]
        });
        if let Some(data) = Listpack::collect(entries, usize::MAX) {
            self.data = data;
            self.expirations = true;
            true
        } else {
            false
        }
    }
}
