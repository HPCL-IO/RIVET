use super::{encryption, wire::Reply};
use bytes::Bytes;
use parking_lot::Mutex;
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    collections::{BTreeSet, HashMap},
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

const SEGMENT: u64 = 64 << 20;
const ERROR: &str = "ERR SSD tier read failed";

#[derive(Clone)]
pub(super) enum Blob {
    Heap(Bytes),
    Raw(Bytes),
    Disk(Arc<Record>),
    Runs(Arc<Runs>),
}

// Interior list values only. Encoded bytes never cross the storage boundary.
pub(super) struct Runs {
    len: usize,
    data: Box<[u8]>,
}

impl Runs {
    fn new(input: &[u8]) -> Option<Self> {
        if input.len() < 64 {
            return None;
        }
        let mut data = Vec::new();
        let mut rest = input;
        while let Some(&byte) = rest.first() {
            let len = rest.iter().take(255).take_while(|&&b| b == byte).count();
            data.extend_from_slice(&[len as u8, byte]);
            if data.len() + 32 >= input.len() {
                return None;
            }
            rest = &rest[len..];
        }
        Some(Self {
            len: input.len(),
            data: data.into_boxed_slice(),
        })
    }

    fn bytes(&self) -> Bytes {
        let mut bytes = Vec::with_capacity(self.len);
        for pair in self.data.chunks_exact(2) {
            bytes.resize(bytes.len() + usize::from(pair[0]), pair[1]);
        }
        bytes.into()
    }
}

impl From<Bytes> for Blob {
    fn from(value: Bytes) -> Self {
        Self::Heap(value)
    }
}
impl Blob {
    pub fn compress(&mut self) {
        if let Self::Heap(bytes) = self
            && let Some(runs) = Runs::new(bytes)
        {
            *self = Self::Runs(Arc::new(runs));
        }
    }
    pub fn expand(&mut self) {
        if let Self::Runs(runs) = self {
            *self = Self::Heap(runs.bytes());
        }
    }
    pub fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Runs(a), Self::Runs(b)) => Arc::ptr_eq(a, b) || a.data == b.data,
            (Self::Runs(a), b) | (b, Self::Runs(a)) => {
                a.len == b.len() && Self::Heap(a.bytes()).same(b)
            }
            (Self::Disk(a), Self::Disk(b)) => {
                Arc::ptr_eq(a, b) || a.len == b.len && a.hash == b.hash
            }
            (Self::Heap(a) | Self::Raw(a), Self::Heap(b) | Self::Raw(b)) => a == b,
            (Self::Heap(a) | Self::Raw(a), Self::Disk(b))
            | (Self::Disk(b), Self::Heap(a) | Self::Raw(a)) => {
                a.len() == b.len && digest(&SHA256, a).as_ref() == b.hash
            }
        }
    }
    pub fn matches(&self, value: &Bytes) -> Result<bool, &'static str> {
        if self.len() != value.len() {
            return Ok(false);
        }
        Ok(self.read()? == *value)
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Heap(v) | Self::Raw(v) => v.len(),
            Self::Disk(r) => r.len,
            Self::Runs(r) => r.len,
        }
    }
    fn materialize(&self, cache: bool) -> io::Result<Bytes> {
        match self {
            Self::Heap(v) | Self::Raw(v) => Ok(v.clone()),
            Self::Runs(r) => Ok(r.bytes()),
            Self::Disk(r) => r.read(cache).inspect_err(|_| {
                r.tier.read_errors.fetch_add(1, Relaxed);
            }),
        }
    }
    pub fn read(&self) -> Result<Bytes, &'static str> {
        self.materialize(true).map_err(|_| ERROR)
    }
    pub fn reply(&self) -> Reply {
        self.read()
            .map_or_else(|e| Reply::Error(e.into()), Reply::Bulk)
    }
}
impl Serialize for Blob {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.materialize(false)
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Blob {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Bytes::deserialize(deserializer).map(Self::Heap)
    }
}

#[derive(Default)]
struct Cache {
    clock: u64,
    bytes: usize,
    rows: HashMap<u64, (u64, Bytes)>,
    order: BTreeSet<(u64, u64)>,
}
impl Cache {
    fn take(&mut self, id: u64) -> Option<Bytes> {
        let (age, data) = self.rows.remove(&id)?;
        self.bytes -= data.len();
        self.order.remove(&(age, id));
        Some(data)
    }
    fn remember(&mut self, id: u64, data: Bytes, limit: usize) {
        self.take(id);
        if data.len() > limit {
            return;
        }
        while self.bytes > limit - data.len() {
            let Some(&(_, oldest)) = self.order.first() else {
                break;
            };
            self.take(oldest);
        }
        self.clock = self.clock.wrapping_add(1);
        self.bytes += data.len();
        self.rows.insert(id, (self.clock, data));
        self.order.insert((self.clock, id));
    }
    fn get(&mut self, id: u64, limit: usize) -> Option<Bytes> {
        let data = self.take(id)?;
        self.remember(id, data.clone(), limit);
        Some(data)
    }
}

struct Segment {
    file: Mutex<File>,
    size: AtomicU64,
    total: Arc<AtomicU64>,
}
impl Drop for Segment {
    fn drop(&mut self) {
        self.total.fetch_sub(self.size.load(Relaxed), Relaxed);
    }
}
pub(super) struct Record {
    tier: Arc<Tier>,
    segment: Arc<Segment>,
    id: u64,
    offset: u64,
    size: u64,
    len: usize,
    hash: [u8; 32],
}
impl Drop for Record {
    fn drop(&mut self) {
        self.tier.records.fetch_sub(1, Relaxed);
        self.tier.logical.fetch_sub(self.len as u64, Relaxed);
        self.tier.cache.lock().take(self.id);
    }
}
impl Record {
    fn read(&self, promote: bool) -> io::Result<Bytes> {
        if promote && let Some(data) = self.tier.cache.lock().get(self.id, self.tier.hot_limit) {
            self.tier.hits.fetch_add(1, Relaxed);
            return Ok(data);
        }
        let mut file = self.segment.file.lock();
        file.seek(SeekFrom::Start(self.offset))?;
        let mut data = Vec::with_capacity(self.len);
        let mut part = (&mut *file).take(self.size);
        if let Some(key) = &self.tier.key {
            let context = aad(self.id);
            encryption::Decoder::new(&mut part, self.size, key, &context)?
                .read_to_end(&mut data)?;
        } else {
            part.read_to_end(&mut data)?;
        }
        drop(file);
        if data.len() != self.len || digest(&SHA256, &data).as_ref() != self.hash {
            return Err(io::Error::other("SSD tier record checksum mismatch"));
        }
        self.tier.reads.fetch_add(1, Relaxed);
        let data = Bytes::from(data);
        if promote {
            self.tier
                .cache
                .lock()
                .remember(self.id, data.clone(), self.tier.hot_limit);
        }
        Ok(data)
    }
}

fn aad(id: u64) -> [u8; 24] {
    let mut context = *b"RIVET-SSD-TIER-1........";
    context[16..].copy_from_slice(&id.to_be_bytes());
    context
}
pub(super) struct Tier {
    dir: PathBuf,
    minimum: usize,
    hot_limit: usize,
    key: Option<encryption::Key>,
    segment: Mutex<(Weak<Segment>, u64)>,
    cache: Mutex<Cache>,
    serial: AtomicU64,
    records: AtomicU64,
    logical: AtomicU64,
    allocated: Arc<AtomicU64>,
    reads: AtomicU64,
    hits: AtomicU64,
    failures: AtomicU64,
    read_errors: AtomicU64,
}
impl Tier {
    pub fn eligible(&self, blob: &Blob) -> bool {
        matches!(blob, Blob::Heap(b) | Blob::Raw(b) if b.len() >= self.minimum)
    }
    pub fn open(
        dir: PathBuf,
        minimum: usize,
        hot_limit: usize,
        key: Option<encryption::Key>,
    ) -> io::Result<Arc<Self>> {
        if minimum < 4096 {
            return Err(io::Error::other(
                "SSD tier minimum must be at least 4096 bytes",
            ));
        }
        std::fs::create_dir_all(&dir)?;
        tempfile::tempfile_in(&dir)?;
        Ok(Arc::new(Self {
            dir,
            minimum,
            hot_limit,
            key,
            segment: Default::default(),
            cache: Default::default(),
            serial: Default::default(),
            records: Default::default(),
            logical: Default::default(),
            allocated: Default::default(),
            reads: Default::default(),
            hits: Default::default(),
            failures: Default::default(),
            read_errors: Default::default(),
        }))
    }
    pub fn spill(self: &Arc<Self>, b: &mut Blob) {
        let (Blob::Heap(data) | Blob::Raw(data)) = b else {
            return;
        };
        if data.len() < self.minimum {
            return;
        }
        match self.write(data) {
            Ok(r) => *b = Blob::Disk(Arc::new(r)),
            Err(_) => {
                self.failures.fetch_add(1, Relaxed);
            }
        }
    }
    fn write(self: &Arc<Self>, data: &[u8]) -> io::Result<Record> {
        let id = self.serial.fetch_add(1, Relaxed);
        let len = data.len() as u64;
        let size = if self.key.is_some() {
            encryption::ciphertext_size(len)?
        } else {
            len
        };
        let mut current = self.segment.lock();
        let segment = match current
            .0
            .upgrade()
            .filter(|_| current.1.saturating_add(size) <= SEGMENT)
        {
            Some(s) => s,
            None => {
                let s = Arc::new(Segment {
                    file: Mutex::new(tempfile::tempfile_in(&self.dir)?),
                    size: Default::default(),
                    total: self.allocated.clone(),
                });
                *current = (Arc::downgrade(&s), 0);
                s
            }
        };
        let offset = current.1;
        let mut file = segment.file.lock();
        file.seek(SeekFrom::Start(offset))?;
        if let Some(key) = &self.key {
            let context = aad(id);
            let mut encoder = encryption::Encoder::new(&mut *file, key, &context)?;
            encoder.write_all(data)?;
            encoder.finish()?;
        } else {
            file.write_all(data)?;
        }
        drop(file);
        current.1 += size;
        segment.size.fetch_add(size, Relaxed);
        self.allocated.fetch_add(size, Relaxed);
        self.records.fetch_add(1, Relaxed);
        self.logical.fetch_add(len, Relaxed);
        Ok(Record {
            tier: self.clone(),
            segment,
            id,
            offset,
            size,
            len: data.len(),
            hash: digest(&SHA256, data).as_ref().try_into().unwrap(),
        })
    }
    pub fn info(&self) -> String {
        format!(
            "rivet_tier_records:{}\r\nrivet_tier_logical_bytes:{}\r\nrivet_tier_segment_bytes:{}\r\nrivet_tier_hot_bytes:{}\r\nrivet_tier_file_reads:{}\r\nrivet_tier_cache_hits:{}\r\nrivet_tier_spill_failures:{}\r\nrivet_tier_read_errors:{}\r\n",
            self.records.load(Relaxed),
            self.logical.load(Relaxed),
            self.allocated.load(Relaxed),
            self.cache.lock().bytes,
            self.reads.load(Relaxed),
            self.hits.load(Relaxed),
            self.failures.load(Relaxed),
            self.read_errors.load(Relaxed)
        )
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_bytes_cache_limits_and_failed_reads() {
        for encrypted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let key = dir.path().join("key");
            std::fs::write(&key, [71; 32]).unwrap();
            let key = encrypted.then(|| encryption::Key::load(&key).unwrap());
            let tier = Tier::open(dir.path().into(), 4096, 8192, key).unwrap();
            let data = Bytes::from(vec![0xb6; 8192]);
            let mut first = Blob::Heap(data.clone());
            tier.spill(&mut first);
            let Blob::Disk(record) = &first else {
                panic!("record should be on disk");
            };
            {
                let mut file = record.segment.file.lock();
                file.seek(SeekFrom::Start(record.offset)).unwrap();
                let mut raw = Vec::new();
                file.read_to_end(&mut raw).unwrap();
                assert_eq!(raw.windows(64).any(|w| w == [0xb6; 64]), !encrypted);
            }
            assert_eq!(tier.cache.lock().bytes, 0);
            assert_eq!(first.read().unwrap(), data);
            assert_eq!(first.read().unwrap(), data);
            assert_eq!(tier.hits.load(Relaxed), 1);
            let mut other = Blob::Heap(vec![9; 8192].into());
            tier.spill(&mut other);
            assert_eq!(other.read().unwrap().len(), 8192);
            assert_eq!(tier.cache.lock().bytes, 8192);
            {
                let mut file = record.segment.file.lock();
                file.seek(SeekFrom::Start(record.offset)).unwrap();
                let mut byte = [0];
                file.read_exact(&mut byte).unwrap();
                file.seek(SeekFrom::Start(record.offset)).unwrap();
                file.write_all(&[byte[0] ^ 1]).unwrap();
            }
            assert!(first.read().is_err());
            assert!(bincode::serialize(&first).is_err());
            assert_eq!(tier.read_errors.load(Relaxed), 2);
            drop(first);
            drop(other);
            assert_eq!(tier.logical.load(Relaxed), 0);
            assert!(tier.segment.lock().0.upgrade().is_none());
        }
    }
    #[test]
    fn failed_placement_keeps_the_heap_value() {
        let base = tempfile::tempdir().unwrap();
        let dir = base.path().join("tier");
        let tier = Tier::open(dir.clone(), 4096, 0, None).unwrap();
        std::fs::remove_dir(&dir).unwrap();
        let mut value = Blob::Heap(vec![13; 4096].into());
        tier.spill(&mut value);
        assert_eq!(value.read().unwrap(), vec![13; 4096]);
        assert_eq!(tier.failures.load(Relaxed), 1);
    }
}
