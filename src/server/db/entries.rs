use super::Object;
use crate::{
    Entry,
    server::memory::{Access, Observation},
};
use bytes::Bytes;
use hashbrown::{HashTable, hash_table};
use imbl::Vector;
use parking_lot::Mutex;
use std::fmt::Write as _;
use std::time::Instant;
use std::{
    hash::{BuildHasher, Hasher, RandomState},
    ops::Index,
    sync::Arc,
};

const PAGE_LOAD: usize = 8;
const SIZE_TYPES: [&str; 5] = [
    "strings_sizes",
    "lists_items",
    "sets_items",
    "zsets_items",
    "hashes_items",
];
type Sizes = [[usize; usize::BITS as usize + 1]; 5];

fn size_bin(size: usize) -> usize {
    (usize::BITS - size.leading_zeros()) as usize
}

fn size_class(value: &Object) -> Option<(usize, usize)> {
    let (kind, size) = match value {
        Object::String(v) => (0, v.len()),
        Object::List(v) => (1, v.len()),
        Object::Set(v) => (2, v.len()),
        Object::Sorted(v) => (3, v.len()),
        Object::Hash(v) => (4, v.len()),
        Object::HashWithExpiry(v) => (4, v.values.len()),
        _ => return None,
    };
    Some((kind, size_bin(size)))
}

struct Row {
    hash: u64,
    key: Bytes,
    value: Entry<Object>,
    access: Mutex<Option<Access>>,
}

impl Row {
    fn new(
        key: Bytes,
        hash: u64,
        value: Entry<Object>,
        mut access: Option<Access>,
        observation: Option<Observation>,
    ) -> Self {
        if let Some(observation) = observation {
            observation.apply(&mut access);
        }
        Self {
            hash,
            key,
            value,
            access: Mutex::new(access),
        }
    }
}
impl Clone for Row {
    fn clone(&self) -> Self {
        Self {
            hash: self.hash,
            key: self.key.clone(),
            value: self.value.clone(),
            access: Mutex::new(*self.access.lock()),
        }
    }
}

type Page = HashTable<Row>;

#[derive(Clone, Default)]
pub(in crate::server) struct Entries {
    pages: Vector<Arc<Page>>,
    hash_builder: RandomState,
    len: usize,
    sizes: Option<Box<Sizes>>,
}

impl Entries {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn clear(&mut self) {
        self.pages.clear();
        self.len = 0;
        self.sizes = None;
    }
    pub(super) fn hash(&self, key: &[u8]) -> u64 {
        let mut hasher = self.hash_builder.build_hasher();
        hasher.write(key);
        hasher.finish()
    }

    fn page_index(&self, hash: u64) -> usize {
        let count = self.pages.len();
        let width = count.next_power_of_two();
        let index = (hash >> 32) as usize & (width - 1);
        if index < count {
            index
        } else {
            index - width / 2
        }
    }

    fn lookup(&self, key: &[u8], hash: u64) -> Option<&Row> {
        if self.len == 0 {
            return None;
        }
        self.pages[self.page_index(hash)].find(hash, |r| r.key.as_ref() == key)
    }
    pub(super) fn get_hashed(&self, key: &[u8], hash: u64) -> Option<&Entry<Object>> {
        self.lookup(key, hash).map(|row| &row.value)
    }
    pub(in crate::server) fn get_with_access(
        &self,
        key: &[u8],
    ) -> Option<(&Entry<Object>, &Mutex<Option<Access>>)> {
        self.lookup(key, self.hash(key))
            .map(|row| (&row.value, &row.access))
    }
    pub(in crate::server) fn access(&self, key: &[u8]) -> Option<Access> {
        self.lookup(key, self.hash(key))
            .and_then(|row| *row.access.lock())
    }
    pub fn get(&self, key: &[u8]) -> Option<&Entry<Object>> {
        self.get_hashed(key, self.hash(key))
    }
    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry<Object>> {
        self.sizes = None;
        if self.len == 0 {
            return None;
        }
        let hash = self.hash(key);
        let index = self.page_index(hash);
        Arc::make_mut(&mut self.pages[index])
            .find_mut(hash, |r| r.key.as_ref() == key)
            .map(|r| &mut r.value)
    }
    #[cfg(test)]
    pub fn insert(&mut self, key: Bytes, value: Entry<Object>) {
        let hash = self.hash(&key);
        self.put(&key, hash, value, None, None);
    }
    fn occupied_or_vacant(&mut self, key: &Bytes, hash: u64) -> hash_table::Entry<'_, Row> {
        if self.pages.is_empty() {
            self.pages.push_back(Arc::new(Page::new()));
        }
        let idx = self.page_index(hash);
        Arc::make_mut(&mut self.pages[idx]).entry(hash, |r| r.key == *key, |r| r.hash)
    }
    fn added(&mut self) {
        self.len += 1;
        if self.len > self.pages.len().saturating_mul(PAGE_LOAD) {
            self.split();
        }
    }
    pub(super) fn set_heap_string(
        &mut self,
        key: &Bytes,
        value: &Bytes,
        revision: u64,
        sequence: u64,
        compact: bool,
        clock: impl FnOnce() -> Instant,
    ) -> bool {
        let hash = self.hash(key);
        let tracking_sizes = self.sizes.is_some();
        let old_bin;
        match self.occupied_or_vacant(key, hash) {
            hash_table::Entry::Occupied(mut entry) => {
                let row = entry.get_mut();
                let Object::String(crate::server::tier::Blob::Heap(stored)) = &mut row.value.value
                else {
                    return false;
                };
                old_bin = tracking_sizes.then(|| size_bin(stored.len()));
                if compact && !value.is_empty() {
                    let previous = std::mem::take(stored);
                    *stored = match previous.try_into_mut() {
                        Ok(mut bytes)
                            if (value.len()..=value.len().max(32) * 2)
                                .contains(&bytes.capacity()) =>
                        {
                            bytes.clear();
                            bytes.extend_from_slice(value);
                            bytes.freeze()
                        }
                        _ => Bytes::copy_from_slice(value),
                    };
                } else {
                    *stored = value.clone();
                }
                row.value.revision = revision;
                Access::observe(row.access.get_mut(), sequence, clock);
            }
            hash_table::Entry::Vacant(entry) => {
                old_bin = None;
                let mut access = None;
                Access::observe(&mut access, sequence, clock);
                entry.insert(Row::new(
                    Bytes::copy_from_slice(key),
                    hash,
                    Entry {
                        revision,
                        value: Object::string(if compact {
                            Bytes::copy_from_slice(value)
                        } else {
                            value.clone()
                        }),
                    },
                    access,
                    None,
                ));
                self.added();
            }
        }
        if let Some(counts) = &mut self.sizes {
            let bin = size_bin(value.len());
            if old_bin != Some(bin) {
                if let Some(old) = old_bin {
                    counts[0][old] -= 1;
                }
                counts[0][bin] += 1;
            }
        }
        true
    }
    pub(super) fn put(
        &mut self,
        key: &Bytes,
        hash: u64,
        value: Entry<Object>,
        prior: Option<Access>,
        observation: Option<Observation>,
    ) -> Option<Entry<Object>> {
        let next_size = self.sizes.as_ref().and_then(|_| size_class(&value.value));
        let previous = match self.occupied_or_vacant(key, hash) {
            hash_table::Entry::Occupied(mut entry) => {
                let row = entry.get_mut();
                let previous = std::mem::replace(&mut row.value, value);
                if let Some(observation) = observation {
                    observation.apply(row.access.get_mut());
                }
                Some(previous)
            }
            hash_table::Entry::Vacant(entry) => {
                entry.insert(Row::new(key.clone(), hash, value, prior, observation));
                self.added();
                None
            }
        };
        if let Some(counts) = &mut self.sizes {
            let old_size = previous.as_ref().and_then(|v| size_class(&v.value));
            if old_size != next_size {
                if let Some((kind, bin)) = old_size {
                    counts[kind][bin] -= 1;
                }
                if let Some((kind, bin)) = next_size {
                    counts[kind][bin] += 1;
                }
            }
        }
        previous
    }

    fn split(&mut self) {
        let index = self.pages.len();
        let bit = 1 << index.ilog2();
        let old = Arc::make_mut(&mut self.pages[index - bit]);
        let mut new = Page::with_capacity(old.len() / 2);
        for row in old.extract_if(|r| ((r.hash >> 32) as usize & bit) != 0) {
            new.insert_unique(row.hash, row, |r| r.hash);
        }
        self.pages.push_back(Arc::new(new));
    }
    pub fn remove(&mut self, key: &[u8]) -> Option<Entry<Object>> {
        self.remove_hashed(key, self.hash(key))
            .map(|(value, _)| value)
    }
    pub(super) fn remove_hashed(
        &mut self,
        key: &[u8],
        hash: u64,
    ) -> Option<(Entry<Object>, Option<Access>)> {
        if self.len == 0 {
            return None;
        }
        let index = self.page_index(hash);
        let page = Arc::make_mut(&mut self.pages[index]);
        let row = page
            .find_entry(hash, |r| r.key.as_ref() == key)
            .ok()?
            .remove()
            .0;
        self.len -= 1;
        if let Some(counts) = &mut self.sizes
            && let Some((kind, bin)) = size_class(&row.value.value)
        {
            counts[kind][bin] -= 1;
        }
        if self.len == 0 {
            self.pages.clear();
        } else if self.pages.len() > 1 && self.len < self.pages.len().saturating_mul(PAGE_LOAD / 4)
        {
            let last = Arc::unwrap_or_clone(self.pages.pop_back().unwrap());
            let index = self.pages.len();
            let buddy = index - (1 << index.ilog2());
            let merged = Arc::make_mut(&mut self.pages[buddy]);
            for r in last {
                merged.insert_unique(r.hash, r, |row| row.hash);
            }
        }
        Some((row.value, row.access.into_inner()))
    }

    pub fn iter(&self) -> Iter<'_> {
        Iter {
            pages: self.pages.iter(),
            rows: None,
            remaining: self.len,
        }
    }
    pub fn keys(&self) -> impl ExactSizeIterator<Item = &Bytes> {
        self.iter().map(|(k, _)| k)
    }
    pub fn values(&self) -> impl ExactSizeIterator<Item = &Entry<Object>> {
        self.iter().map(|(_, v)| v)
    }

    pub fn write_sizes(&mut self, index: usize, out: &mut String) {
        if self.len == 0 {
            return;
        }
        if self.sizes.is_none() {
            let mut sizes = Box::new([[0; usize::BITS as usize + 1]; 5]);
            for (kind, bin) in self.values().filter_map(|v| size_class(&v.value)) {
                sizes[kind][bin] += 1;
            }
            self.sizes = Some(sizes);
        }
        for (kind, bins) in SIZE_TYPES.iter().zip(self.sizes.as_ref().unwrap().iter()) {
            let mut counts = bins.iter().enumerate().filter(|(_, n)| **n != 0).peekable();
            if counts.peek().is_none() {
                continue;
            }
            write!(out, "db{index}_distrib_{kind}:").unwrap();
            for (i, (bin, count)) in counts.enumerate() {
                if i != 0 {
                    out.push(',');
                }
                let power = bin.saturating_sub(1);
                let units = ["", "K", "M", "G", "T", "P", "E"];
                let magnitude = if bin == 0 { 0 } else { 1usize << (power % 10) };
                write!(out, "{magnitude}{}={count}", units[power / 10]).unwrap();
            }
            out.push_str("\r\n");
        }
    }
}

impl<Q: AsRef<[u8]> + ?Sized> Index<&Q> for Entries {
    type Output = Entry<Object>;
    fn index(&self, key: &Q) -> &Self::Output {
        self.get(key.as_ref()).expect("missing database key")
    }
}

type Pages<'a> = <&'a Vector<Arc<Page>> as IntoIterator>::IntoIter;
pub(in crate::server) struct Iter<'a> {
    pages: Pages<'a>,
    rows: Option<hash_table::Iter<'a, Row>>,
    remaining: usize,
}
impl<'a> Iterator for Iter<'a> {
    type Item = (&'a Bytes, &'a Entry<Object>);
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.rows.as_mut().and_then(Iterator::next) {
                self.remaining -= 1;
                return Some((&row.key, &row.value));
            }
            self.rows = Some(self.pages.next()?.iter());
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}
impl ExactSizeIterator for Iter<'_> {}

impl<'a> IntoIterator for &'a Entries {
    type Item = (&'a Bytes, &'a Entry<Object>);
    type IntoIter = Iter<'a>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(revision: u64) -> Entry<Object> {
        Entry {
            revision,
            value: Object::string(Bytes::copy_from_slice(&revision.to_le_bytes())),
        }
    }

    #[test]
    fn splits_and_merges_preserve_snapshot_rows_and_borrowed_keys() {
        let mut entries = Entries::default();
        let keys: Vec<_> = (0..8192u64)
            .map(|n| Bytes::copy_from_slice(&n.to_le_bytes()))
            .collect();
        for (i, key) in keys.iter().enumerate() {
            entries.insert(key.clone(), row(i as u64));
        }
        assert_eq!(entries.iter().len(), keys.len());
        let old = entries.clone();
        let touched = entries.page_index(entries.hash(&keys[17]));
        entries.get_mut(&keys[17]).unwrap().revision = 99999;
        for i in 0..entries.pages.len() {
            assert_eq!(Arc::ptr_eq(&entries.pages[i], &old.pages[i]), i != touched);
        }
        for i in (0..keys.len()).map(|i| (i * 4051 + 17) % keys.len()) {
            let removed = entries.remove(&keys[i]).unwrap();
            assert_eq!(removed.revision, if i == 17 { 99999 } else { i as u64 });
            assert_eq!(old.get(&keys[i]).unwrap().revision, i as u64);
        }
        assert!(entries.pages.is_empty());
        assert_eq!(old.iter().count(), 8192);
        entries.insert(Bytes::new(), row(7));
        assert_eq!(entries[b"".as_slice()].revision, 7);
        entries.clear();
        assert!(entries.is_empty());
    }
}
