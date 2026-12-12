mod hash_pack;
mod packing;
#[cfg(test)]
mod tests;
use bytes::Bytes;
use hash_pack::PackedHash;
use imbl::{HashMap, HashSet};
use packing::{Intset, Listpack, integer};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Copy)]
pub(in crate::server) struct Limits {
    pub hash_entries: usize,
    pub hash_value: usize,
    pub set_integers: usize,
    pub set_entries: usize,
    pub set_value: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            hash_entries: 512,
            hash_value: 64,
            set_integers: 512,
            set_entries: 128,
            set_value: 64,
        }
    }
}

#[derive(Clone)]
pub(in crate::server) enum HashFields {
    Packed(PackedHash),
    Tree(HashMap<Bytes, Bytes>),
    Restored(HashMap<Bytes, Bytes>),
}
impl Default for HashFields {
    fn default() -> Self {
        Self::Packed(PackedHash::default())
    }
}
impl HashFields {
    pub fn new() -> Self {
        Self::Restored(HashMap::new())
    }
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Packed(a), Self::Packed(b)) => a.ptr_eq(b),
            (Self::Tree(a), Self::Tree(b)) | (Self::Restored(a), Self::Restored(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
    pub fn memory(&self) -> u64 {
        match self {
            Self::Packed(p) => 24 + p.size() as u64,
            Self::Tree(m) | Self::Restored(m) => {
                64 + m
                    .iter()
                    .map(|(k, v)| 80 + k.len() as u64 + v.len() as u64)
                    .sum::<u64>()
            }
        }
    }
    pub fn encoding(&self) -> &'static str {
        match self {
            Self::Packed(p) => p.encoding(),
            _ => "hashtable",
        }
    }
    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        match self {
            Self::Packed(p) => p
                .iter()
                .find(|(_, v, _)| v[0].as_ref() == key)
                .map(|(_, [_, v], _)| v),
            Self::Tree(m) | Self::Restored(m) => m.get(key).cloned(),
        }
    }
    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Packed(p) => p.len(),
            Self::Tree(m) | Self::Restored(m) => m.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn iter(&self) -> Box<dyn Iterator<Item = (Bytes, Bytes)> + '_> {
        match self {
            Self::Packed(p) => Box::new(p.iter().map(|(_, [k, v], _)| (k, v))),
            Self::Tree(m) | Self::Restored(m) => {
                Box::new(m.iter().map(|(k, v)| (k.clone(), v.clone())))
            }
        }
    }
    pub fn keys(&self) -> impl Iterator<Item = Bytes> + '_ {
        self.iter().map(|(k, _)| k)
    }
    pub fn values(&self) -> impl Iterator<Item = Bytes> + '_ {
        self.iter().map(|(_, v)| v)
    }
    pub fn insert(&mut self, k: Bytes, v: Bytes) -> Option<Bytes> {
        self.insert_with(k, v, Limits::default())
    }
    pub fn insert_with(&mut self, k: Bytes, v: Bytes, limits: Limits) -> Option<Bytes> {
        if let Self::Packed(p) = self {
            let at = p.iter().find(|(_, vals, _)| vals[0] == k);
            if k.len() <= limits.hash_value
                && v.len() <= limits.hash_value
                && (at.is_some() || p.len() < limits.hash_entries)
                && p.fits(&k, &v)
            {
                return p.replace(at, &k, &v);
            }
            *self = Self::Tree(self.iter().collect());
        }
        match self {
            Self::Tree(m) | Self::Restored(m) => m.insert(k, v),
            _ => unreachable!(),
        }
    }
    pub fn remove(&mut self, key: &[u8]) -> Option<Bytes> {
        match self {
            Self::Packed(p) => {
                let record = p.iter().find(|(_, v, _)| v[0].as_ref() == key)?;
                Some(p.remove(record))
            }
            Self::Tree(m) | Self::Restored(m) => m.remove(key),
        }
    }
    pub fn prepare(&mut self, limits: Limits) {
        if let Self::Restored(m) = self {
            if m.len() > limits.hash_entries {
                *self = Self::Tree(std::mem::take(m));
                return;
            }
            *self = match Listpack::collect(m.iter().flat_map(|(k, v)| [k, v]), limits.hash_value) {
                Some(p) => Self::Packed(PackedHash::plain(p)),
                None => Self::Tree(std::mem::take(m)),
            };
        }
    }
    pub fn sync_expiry(&mut self, deadlines: &HashMap<Bytes, i64>) {
        if let Self::Packed(p) = self
            && !p.sync_expiry(deadlines)
        {
            *self = Self::Tree(self.iter().collect());
        }
    }
    pub fn hint(&mut self, fields: usize, limits: Limits) {
        if matches!(self, Self::Packed(_)) && fields > limits.hash_entries {
            *self = Self::Tree(self.iter().collect())
        }
    }
}
impl Serialize for HashFields {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = s.serialize_map(Some(self.len()))?;
        for (k, v) in self.iter() {
            map.serialize_entry(&k, &v)?
        }
        map.end()
    }
}
impl<'de> Deserialize<'de> for HashFields {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        HashMap::deserialize(d).map(Self::Restored)
    }
}

#[derive(Clone, Default)]
pub(in crate::server) struct IndexedMembers {
    keys: HashSet<Bytes>,
    bytes: u64,
}

impl IndexedMembers {
    fn from_keys(keys: HashSet<Bytes>) -> Self {
        let bytes = keys.iter().map(|k| k.len() as u64).sum();
        Self { keys, bytes }
    }

    fn insert(&mut self, key: Bytes) -> Option<Bytes> {
        let len = key.len() as u64;
        let previous = self.keys.insert(key);
        if previous.is_none() {
            self.bytes += len;
        }
        previous
    }

    fn remove(&mut self, key: &Bytes) -> Option<Bytes> {
        let previous = self.keys.remove(key)?;
        self.bytes -= previous.len() as u64;
        Some(previous)
    }
}

impl FromIterator<Bytes> for IndexedMembers {
    fn from_iter<T: IntoIterator<Item = Bytes>>(keys: T) -> Self {
        Self::from_keys(keys.into_iter().collect())
    }
}

#[derive(Clone)]
pub(in crate::server) enum Members {
    Int(Intset),
    Packed(Listpack),
    Tree(IndexedMembers),
    Restored(IndexedMembers),
}
impl Members {
    pub(in crate::server) fn indexed_payload_bytes(&self) -> Option<u64> {
        match self {
            Self::Tree(s) | Self::Restored(s) => Some(s.bytes),
            _ => None,
        }
    }
    pub fn new() -> Self {
        Self::Int(Intset::default())
    }
    pub fn restoring() -> Self {
        Self::Restored(IndexedMembers::default())
    }
    pub fn seeded(first: &[u8], count: usize, l: Limits) -> Self {
        if count <= l.set_integers && integer(first).is_some() {
            Self::new()
        } else if count <= l.set_entries {
            Self::Packed(Listpack::default())
        } else {
            Self::Tree(IndexedMembers::default())
        }
    }
    pub fn hint(&mut self, n: usize, l: Limits) {
        if matches!(self, Self::Packed(_)) && n > l.set_entries
            || matches!(self, Self::Int(_)) && n > l.set_integers
        {
            *self = Self::Tree(self.iter().collect());
        }
    }
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a.ptr_eq(b),
            (Self::Packed(a), Self::Packed(b)) => a.ptr_eq(b),
            (Self::Tree(a), Self::Tree(b)) | (Self::Restored(a), Self::Restored(b)) => {
                a.keys.ptr_eq(&b.keys)
            }
            _ => false,
        }
    }
    pub fn memory(&self) -> u64 {
        match self {
            Self::Packed(p) => 24 + p.size() as u64,
            Self::Int(s) => 24 + s.size() as u64,
            Self::Tree(s) | Self::Restored(s) => 64 + 48 * s.keys.len() as u64 + s.bytes,
        }
    }
    pub fn encoding(&self) -> &'static str {
        match self {
            Self::Int(_) => "intset",
            Self::Packed(_) => "listpack",
            _ => "hashtable",
        }
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Int(s) => s.len(),
            Self::Packed(p) => p.len(),
            Self::Tree(s) | Self::Restored(s) => s.keys.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn contains(&self, k: &Bytes) -> bool {
        match self {
            Self::Int(s) => integer(k).is_some_and(|n| s.contains(n)),
            Self::Packed(p) => p.iter::<1>().any(|(_, [v])| v == *k),
            Self::Tree(s) | Self::Restored(s) => s.keys.contains(k),
        }
    }
    pub fn insert(&mut self, k: Bytes) -> Option<Bytes> {
        self.insert_with(k, Limits::default())
    }
    pub fn insert_with(&mut self, k: Bytes, l: Limits) -> Option<Bytes> {
        if let Self::Int(s) = self {
            if let Some(n) = integer(&k) {
                if !s.insert(n) {
                    return Some(k);
                }
                if s.len() > l.set_integers.min(1 << 30) {
                    *self = Self::Tree(self.iter().collect())
                }
                return None;
            }
            if s.len() < l.set_entries && k.len() <= l.set_value {
                let values = s
                    .iter()
                    .map(|n| Bytes::from(n.to_string()))
                    .chain(std::iter::once(k.clone()));
                if let Some(pack) = Listpack::collect(values, l.set_value) {
                    *self = Self::Packed(pack);
                    return None;
                }
            }
            *self = Self::Tree(self.iter().collect())
        }
        if let Self::Packed(p) = self {
            if p.iter::<1>().any(|(_, [v])| v == k) {
                return Some(k);
            }
            if p.len() < l.set_entries && k.len() <= l.set_value && p.fits(&[&k]) {
                p.replace(p.end(), 0, &[&k]);
                return None;
            }
            *self = Self::Tree(self.iter().collect())
        }
        match self {
            Self::Tree(s) | Self::Restored(s) => s.insert(k),
            _ => unreachable!(),
        }
    }
    pub fn remove(&mut self, k: &Bytes) -> Option<Bytes> {
        match self {
            Self::Int(s) => s.remove(integer(k)?).then(|| k.clone()),
            Self::Packed(p) => {
                let (at, [v]) = p.iter::<1>().find(|(_, v)| v[0] == *k)?;
                p.replace(at, 1, &[]);
                Some(v)
            }
            Self::Tree(s) | Self::Restored(s) => s.remove(k),
        }
    }
    pub fn iter(&self) -> Box<dyn Iterator<Item = Bytes> + '_> {
        match self {
            Self::Int(s) => Box::new(s.iter().map(|n| n.to_string().into())),
            Self::Packed(p) => Box::new(p.iter::<1>().map(|(_, [k])| k)),
            Self::Tree(s) | Self::Restored(s) => Box::new(s.keys.iter().cloned()),
        }
    }
    pub fn prepare(&mut self, l: Limits) {
        if let Self::Restored(s) = self {
            *self = Self::materialize(std::mem::take(s), l)
        }
    }
    fn materialize(s: IndexedMembers, l: Limits) -> Self {
        if s.keys.len() <= l.set_integers.min(1 << 30)
            && s.keys.iter().all(|k| integer(k).is_some())
        {
            let mut ints = Intset::default();
            let mut nums: Vec<_> = s.keys.iter().map(|k| integer(k).unwrap()).collect();
            nums.sort_unstable();
            for n in nums {
                ints.insert(n);
            }
            return Self::Int(ints);
        }
        if s.keys.len() <= l.set_entries
            && let Some(p) = Listpack::collect(s.keys.iter(), l.set_value)
        {
            return Self::Packed(p);
        }
        Self::Tree(s)
    }
    pub fn compact_result(self, l: Limits) -> Self {
        match self {
            Self::Int(_) => self,
            Self::Tree(s) | Self::Restored(s) => Self::materialize(s, l),
            Self::Packed(_) => Self::materialize(self.iter().collect(), l),
        }
    }
    pub fn union(mut self, other: Self, l: Limits) -> Self {
        if let (Self::Tree(a), Self::Tree(b)) = (&self, &other) {
            return Self::Tree(IndexedMembers::from_keys(
                a.keys.clone().union(b.keys.clone()),
            ));
        }
        for k in other.iter() {
            self.insert_with(k, l);
        }
        self
    }
    pub fn retain(&mut self, mut test: impl FnMut(&Bytes) -> bool) {
        if let Self::Tree(s) | Self::Restored(s) = self {
            s.keys.retain(|k| {
                let keep = test(k);
                if !keep {
                    s.bytes -= k.len() as u64;
                }
                keep
            });
            return;
        }
        let remove: Vec<_> = self.iter().filter(|k| !test(k)).collect();
        for k in remove {
            self.remove(&k);
        }
    }
}
impl FromIterator<Bytes> for Members {
    fn from_iter<T: IntoIterator<Item = Bytes>>(values: T) -> Self {
        Self::Restored(values.into_iter().collect())
    }
}
impl Serialize for Members {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = s.serialize_seq(Some(self.len()))?;
        for key in self.iter() {
            seq.serialize_element(&key)?
        }
        seq.end()
    }
}
impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        HashSet::deserialize(d)
            .map(IndexedMembers::from_keys)
            .map(Self::Restored)
    }
}
