use super::super::{listpack::Builder, rdb::packed::Packed};
use bytes::Bytes;
use std::{ops::Range, sync::Arc};

pub(super) fn integer(bytes: &[u8]) -> Option<i64> {
    super::super::integer(bytes).ok()
}

#[derive(Clone)]
pub(in crate::server) struct Listpack {
    bytes: Bytes,
    len: usize,
}

impl Default for Listpack {
    fn default() -> Self {
        Self {
            bytes: Bytes::from_static(&[7, 0, 0, 0, 0, 0, 255]),
            len: 0,
        }
    }
}
impl Listpack {
    pub(super) fn len(&self) -> usize {
        self.len
    }
    pub(super) fn end(&self) -> Range<usize> {
        self.bytes.len() - 1..self.bytes.len() - 1
    }
    pub(super) fn ptr_eq(&self, other: &Self) -> bool {
        self.bytes.as_ptr() == other.bytes.as_ptr() && self.bytes.len() == other.bytes.len()
    }
    pub(super) fn iter<const N: usize>(
        &self,
    ) -> impl Iterator<Item = (Range<usize>, [Bytes; N])> + use<N> {
        let mut reader = Packed::listpack(self.bytes.clone());
        (0..self.len / N).map(move |_| {
            let start = reader.position();
            let values =
                std::array::from_fn(|_| reader.listpack_item().expect("stored listpack entry"));
            (start..reader.position(), values)
        })
    }
    pub(super) fn fits(&self, values: &[&[u8]]) -> bool {
        values
            .iter()
            .try_fold(self.bytes.len(), |n, v| {
                n.checked_add(v.len())?.checked_add(10)
            })
            .is_some_and(|size| size <= 1 << 30)
    }
    pub(super) fn replace(&mut self, span: Range<usize>, removed: usize, values: &[&[u8]]) {
        let mut add = Builder::new();
        for value in values {
            if let Some(n) = integer(value) {
                add.integer(n)
            } else {
                add.string(value).expect("bounded listpack value")
            }
        }
        let payload = add.finish().expect("bounded listpack");
        let entries = &payload[6..payload.len() - 1];
        let bytes_len = self.bytes.len() - span.len() + entries.len();
        let mut result = Vec::with_capacity(bytes_len);
        self.len = self.len - removed + values.len();
        result.extend_from_slice(&(bytes_len as u32).to_le_bytes());
        result.extend_from_slice(&u16::try_from(self.len).unwrap_or(u16::MAX).to_le_bytes());
        result.extend_from_slice(&self.bytes[6..span.start]);
        result.extend_from_slice(entries);
        result.extend_from_slice(&self.bytes[span.end..]);
        self.bytes = result.into();
    }
    pub(super) fn collect<I, V>(values: I, limit: usize) -> Option<Self>
    where
        I: IntoIterator<Item = V>,
        V: AsRef<[u8]>,
    {
        let mut builder = Builder::new();
        let mut len = 0usize;
        let mut budget = 7usize;
        for value in values {
            let v = value.as_ref();
            budget = budget.checked_add(v.len())?.checked_add(10)?;
            if v.len() > limit || budget > 1 << 30 {
                return None;
            }
            if let Some(n) = integer(v) {
                builder.integer(n)
            } else {
                builder.string(v).ok()?
            }
            len += 1;
        }
        Some(Self {
            bytes: Bytes::from(builder.finish().ok()?),
            len,
        })
    }
    pub(super) fn size(&self) -> usize {
        self.bytes.len()
    }
}

#[derive(Clone)]
pub(in crate::server) struct Intset {
    width: usize,
    bytes: Arc<Vec<u8>>,
}
impl Default for Intset {
    fn default() -> Self {
        Self {
            width: 2,
            bytes: Arc::default(),
        }
    }
}
impl Intset {
    pub(super) fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.bytes, &other.bytes)
    }
    pub(super) fn len(&self) -> usize {
        self.bytes.len() / self.width
    }
    pub(super) fn size(&self) -> usize {
        self.bytes.len() + 8
    }
    fn at(&self, i: usize) -> i64 {
        let bytes = &self.bytes[i * self.width..(i + 1) * self.width];
        match self.width {
            2 => i16::from_le_bytes(bytes.try_into().unwrap()).into(),
            4 => i32::from_le_bytes(bytes.try_into().unwrap()).into(),
            _ => i64::from_le_bytes(bytes.try_into().unwrap()),
        }
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = i64> + '_ {
        (0..self.len()).map(|i| self.at(i))
    }
    fn locate(&self, value: i64) -> Result<usize, usize> {
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let i = lo + (hi - lo) / 2;
            match self.at(i).cmp(&value) {
                std::cmp::Ordering::Less => lo = i + 1,
                std::cmp::Ordering::Greater => hi = i,
                std::cmp::Ordering::Equal => return Ok(i),
            }
        }
        Err(lo)
    }
    pub(super) fn contains(&self, v: i64) -> bool {
        self.locate(v).is_ok()
    }
    pub(super) fn insert(&mut self, value: i64) -> bool {
        let Err(i) = self.locate(value) else {
            return false;
        };
        let w = if i16::try_from(value).is_ok() {
            2
        } else if i32::try_from(value).is_ok() {
            4
        } else {
            8
        };
        if self.width < w {
            let mut bytes = Vec::with_capacity((self.len() + 1) * w);
            for n in self.iter() {
                bytes.extend_from_slice(&n.to_le_bytes()[..w])
            }
            self.bytes = Arc::new(bytes);
            self.width = w;
        }
        let at = i * self.width;
        Arc::make_mut(&mut self.bytes)
            .splice(at..at, value.to_le_bytes()[..self.width].iter().copied());
        true
    }
    pub(super) fn remove(&mut self, v: i64) -> bool {
        let Ok(i) = self.locate(v) else { return false };
        Arc::make_mut(&mut self.bytes).drain(i * self.width..(i + 1) * self.width);
        true
    }
    pub(in crate::server::db) fn raw(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.size());
        out.extend_from_slice(&(self.width as u32).to_le_bytes());
        out.extend_from_slice(&(self.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.bytes);
        out
    }
}
