use bytes::Bytes;
use imbl::{HashMap, HashSet};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::sync::Arc;

const FLAT_LIMIT: usize = 32;

#[derive(Clone)]
pub(in crate::server) enum HashFields {
    Flat(Arc<Vec<(Bytes, Bytes)>>),
    Tree(HashMap<Bytes, Bytes>),
}

impl Default for HashFields {
    fn default() -> Self {
        Self::Flat(Arc::default())
    }
}

impl HashFields {
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Flat(a), Self::Flat(b)) => Arc::ptr_eq(a, b),
            (Self::Tree(a), Self::Tree(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
    pub fn new() -> Self {
        Self::default()
    }
    pub fn encoding(&self) -> &'static str {
        match self {
            Self::Flat(_) => "flatmap",
            Self::Tree(_) => "hash-trie",
        }
    }
    pub fn get(&self, key: &[u8]) -> Option<&Bytes> {
        match self {
            Self::Flat(rows) => rows
                .binary_search_by(|(k, _)| k.as_ref().cmp(key))
                .ok()
                .map(|i| &rows[i].1),
            Self::Tree(map) => map.get(key),
        }
    }
    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }
    pub fn insert(&mut self, key: Bytes, value: Bytes) -> Option<Bytes> {
        match self {
            Self::Tree(map) => map.insert(key, value),
            Self::Flat(rows) => match rows.binary_search_by(|(k, _)| k.cmp(&key)) {
                Ok(i) => Some(std::mem::replace(&mut Arc::make_mut(rows)[i].1, value)),
                Err(i) if rows.len() < FLAT_LIMIT => {
                    Arc::make_mut(rows).insert(i, (key, value));
                    None
                }
                Err(_) => {
                    let mut map: HashMap<_, _> = rows.iter().cloned().collect();
                    map.insert(key, value);
                    *self = Self::Tree(map);
                    None
                }
            },
        }
    }
    pub fn remove(&mut self, key: &[u8]) -> Option<Bytes> {
        match self {
            Self::Tree(map) => map.remove(key),
            Self::Flat(rows) => {
                let i = rows.binary_search_by(|(k, _)| k.as_ref().cmp(key)).ok()?;
                Some(Arc::make_mut(rows).remove(i).1)
            }
        }
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Flat(v) => v.len(),
            Self::Tree(v) => v.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn iter(&self) -> Box<dyn Iterator<Item = (&Bytes, &Bytes)> + '_> {
        match self {
            Self::Flat(v) => Box::new(v.iter().map(|(k, v)| (k, v))),
            Self::Tree(v) => Box::new(v.iter()),
        }
    }
    pub fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.iter().map(|(k, _)| k)
    }
    pub fn values(&self) -> impl Iterator<Item = &Bytes> {
        self.iter().map(|(_, v)| v)
    }
}
impl Serialize for HashFields {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = s.serialize_map(Some(self.len()))?;
        for (k, v) in self.iter() {
            map.serialize_entry(k, v)?;
        }
        map.end()
    }
}
impl<'de> Deserialize<'de> for HashFields {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let items = HashMap::<Bytes, Bytes>::deserialize(d)?;
        Ok(if items.len() <= FLAT_LIMIT {
            let mut rows: Vec<_> = items.into_iter().collect();
            rows.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
            Self::Flat(Arc::new(rows))
        } else {
            Self::Tree(items)
        })
    }
}

#[derive(Clone)]
pub(in crate::server) enum Members {
    Flat(Arc<Vec<Bytes>>),
    Tree(HashSet<Bytes>),
}
impl Members {
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Flat(a), Self::Flat(b)) => Arc::ptr_eq(a, b),
            (Self::Tree(a), Self::Tree(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
    pub fn new() -> Self {
        Self::Flat(Arc::default())
    }
    pub fn encoding(&self) -> &'static str {
        match self {
            Self::Flat(_) => "flatset",
            Self::Tree(_) => "hash-trie",
        }
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Flat(s) => s.len(),
            Self::Tree(s) => s.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn contains(&self, key: &Bytes) -> bool {
        match self {
            Self::Flat(s) => s.binary_search(key).is_ok(),
            Self::Tree(s) => s.contains(key),
        }
    }
    pub fn insert(&mut self, key: Bytes) -> Option<Bytes> {
        match self {
            Self::Tree(s) => s.insert(key),
            Self::Flat(s) => match s.binary_search(&key) {
                Ok(i) => Some(s[i].clone()),
                Err(i) if s.len() < FLAT_LIMIT => {
                    Arc::make_mut(s).insert(i, key);
                    None
                }
                Err(_) => {
                    let mut tree: HashSet<_> = s.iter().cloned().collect();
                    tree.insert(key);
                    *self = Self::Tree(tree);
                    None
                }
            },
        }
    }
    pub fn remove(&mut self, key: &Bytes) -> Option<Bytes> {
        match self {
            Self::Tree(s) => s.remove(key),
            Self::Flat(s) => {
                let i = s.binary_search(key).ok()?;
                Some(Arc::make_mut(s).remove(i))
            }
        }
    }
    pub fn iter(&self) -> Box<dyn Iterator<Item = &Bytes> + '_> {
        match self {
            Self::Flat(v) => Box::new(v.iter()),
            Self::Tree(v) => Box::new(v.iter()),
        }
    }
    pub fn union(mut self, other: Self) -> Self {
        if let (Self::Tree(a), Self::Tree(b)) = (&self, &other) {
            return Self::Tree(a.clone().union(b.clone()));
        }
        for key in other.iter() {
            self.insert(key.clone());
        }
        self
    }
    pub fn retain(&mut self, test: impl FnMut(&Bytes) -> bool) {
        match self {
            Self::Flat(v) => Arc::make_mut(v).retain(test),
            Self::Tree(v) => v.retain(test),
        }
    }
}
impl FromIterator<Bytes> for Members {
    fn from_iter<T: IntoIterator<Item = Bytes>>(values: T) -> Self {
        let mut out = Self::new();
        for v in values {
            out.insert(v);
        }
        out
    }
}
impl Serialize for Members {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = s.serialize_seq(Some(self.len()))?;
        for v in self.iter() {
            seq.serialize_element(v)?;
        }
        seq.end()
    }
}
impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let items = HashSet::<Bytes>::deserialize(d)?;
        Ok(if items.len() <= FLAT_LIMIT {
            let mut keys: Vec<_> = items.into_iter().collect();
            keys.sort_unstable();
            Self::Flat(Arc::new(keys))
        } else {
            Self::Tree(items)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_small_collections_keep_the_previous_snapshot_format() {
        let mut hash = HashFields::new();
        let mut set = Members::new();
        for i in 0..80 {
            let key = Bytes::from(i.to_string());
            hash.insert(key.clone(), key.clone());
            set.insert(key);
            if matches!(i, 0 | 31 | 32 | 79) {
                let old_hash: HashMap<Bytes, Bytes> =
                    bincode::deserialize(&bincode::serialize(&hash).unwrap()).unwrap();
                let old_set: HashSet<Bytes> =
                    bincode::deserialize(&bincode::serialize(&set).unwrap()).unwrap();
                let restored: HashFields =
                    bincode::deserialize(&bincode::serialize(&old_hash).unwrap()).unwrap();
                let restored_set: Members =
                    bincode::deserialize(&bincode::serialize(&old_set).unwrap()).unwrap();
                assert!(restored.iter().all(|(k, v)| hash.get(k) == Some(v)));
                assert!(restored_set.iter().all(|k| set.contains(k)));
                assert_eq!((old_hash.len(), old_set.len()), (i + 1, i + 1));
                assert_eq!(
                    hash.encoding(),
                    if i < FLAT_LIMIT {
                        "flatmap"
                    } else {
                        "hash-trie"
                    }
                );
                assert_eq!(
                    set.encoding(),
                    if i < FLAT_LIMIT {
                        "flatset"
                    } else {
                        "hash-trie"
                    }
                );
                let (mut h, mut s) = (hash.clone(), set.clone());
                assert!(h.ptr_eq(&hash) && s.ptr_eq(&set));
                let first = Bytes::from_static(b"0");
                h.remove(&first);
                s.remove(&first);
                assert!(hash.contains_key(&first) && set.contains(&first));
            }
        }
    }
}
