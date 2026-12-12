use super::{
    HashFields, Members, Object, Reader, SortedSet, Vector, decimal_score, invalid, sorted_insert,
};
use bytes::Bytes;
use std::io::{self, Read};

pub(in crate::server::db) struct Packed {
    bytes: Bytes,
    pos: usize,
}

impl Packed {
    pub(in crate::server::db) fn listpack(bytes: Bytes) -> Self {
        Self { bytes, pos: 6 }
    }
    pub(in crate::server::db) fn position(&self) -> usize {
        self.pos
    }
    fn take(&mut self, n: usize) -> io::Result<Bytes> {
        if n > self.bytes.len() - self.pos {
            return Err(invalid("truncated packed collection"));
        }
        let bytes = self.bytes.slice(self.pos..self.pos + n);
        self.pos += n;
        Ok(bytes)
    }

    fn byte(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn le(&mut self, n: usize) -> io::Result<u64> {
        let value = self.take(n)?;
        let mut word = [0; 8];
        word[..n].copy_from_slice(&value);
        Ok(u64::from_le_bytes(word))
    }

    fn signed(&mut self, n: usize) -> io::Result<i64> {
        let shift = (8 - n) * 8;
        Ok(((self.le(n)? << shift) as i64) >> shift)
    }

    fn map_len(&mut self) -> io::Result<usize> {
        match self.byte()? {
            254 => Ok(self.le(4)? as usize),
            255 => Err(invalid("invalid zipmap length")),
            v => Ok(v.into()),
        }
    }

    pub(in crate::server::db) fn listpack_item(&mut self) -> io::Result<Bytes> {
        let start = self.pos;
        let tag = self.byte()?;
        let value = match tag {
            0..128 => tag.to_string().into(),
            128..192 => self.take(usize::from(tag & 63))?,
            192..224 => {
                let bits = (u16::from(tag & 31) << 8) | u16::from(self.byte()?);
                (((bits << 3) as i16) >> 3).to_string().into()
            }
            224..240 => {
                let len = (usize::from(tag & 15) << 8) | usize::from(self.byte()?);
                self.take(len)?
            }
            240 => {
                let len = self.le(4)? as usize;
                self.take(len)?
            }
            241 => self.signed(2)?.to_string().into(),
            242 => self.signed(3)?.to_string().into(),
            243 => self.signed(4)?.to_string().into(),
            244 => self.signed(8)?.to_string().into(),
            _ => return Err(invalid("unknown listpack element encoding")),
        };
        let size = self.pos - start;
        let mut n = match size {
            0..=127 => 1,
            128..16383 => 2,
            16383..2097151 => 3,
            2097151..268435455 => 4,
            _ => 5,
        };
        if matches!(size, 16383 | 2097151 | 268435455) && self.bytes.get(self.pos) == Some(&127) {
            n -= 1;
        }
        for i in 0..n {
            let expected = ((size >> (7 * (n - 1 - i))) & 127) as u8 | if i == 0 { 0 } else { 128 };
            if self.byte()? != expected {
                return Err(invalid("incorrect listpack back length"));
            }
        }
        Ok(value)
    }

    fn ziplist_item(&mut self, previous: usize) -> io::Result<Bytes> {
        let tag = self.byte()?;
        let back = if tag == 254 {
            self.le(4)? as usize
        } else {
            usize::from(tag)
        };
        if back != previous {
            return Err(invalid("incorrect ziplist previous length"));
        }
        let tag = self.byte()?;
        Ok(match tag {
            0..64 => self.take(usize::from(tag))?,
            64..128 => {
                let len = (usize::from(tag & 63) << 8) | usize::from(self.byte()?);
                self.take(len)?
            }
            128 => {
                let len = u32::from_be_bytes(self.take(4)?.as_ref().try_into().unwrap());
                self.take(len as usize)?
            }
            192 => self.signed(2)?.to_string().into(),
            208 => self.signed(4)?.to_string().into(),
            224 => self.signed(8)?.to_string().into(),
            240 => self.signed(3)?.to_string().into(),
            241..=253 => (tag - 241).to_string().into(),
            254 => self.signed(1)?.to_string().into(),
            _ => return Err(invalid("unknown ziplist element encoding")),
        })
    }
}

impl<R: Read> Reader<R> {
    pub(in crate::server::db) fn elements(
        &mut self,
        raw: Bytes,
        listpack: bool,
    ) -> io::Result<Vec<Bytes>> {
        let len = raw.len();
        let mut p = Packed { bytes: raw, pos: 0 };
        if p.le(4)? as usize != len {
            return Err(invalid("invalid packed collection size"));
        }
        let tail = if listpack {
            None
        } else {
            Some(p.le(4)? as usize)
        };
        let count = p.le(2)? as usize;
        let mut result = Vec::new();
        let mut previous = 0;
        let mut last = p.pos;
        while p.bytes.get(p.pos) != Some(&255) {
            self.charge(32)?;
            last = p.pos;
            result.push(if listpack {
                p.listpack_item()?
            } else {
                p.ziplist_item(previous)?
            });
            previous = p.pos - last;
        }
        if p.pos + 1 != len
            || tail.is_some_and(|t| t != last)
            || (count != 65535 && result.len() != count)
        {
            return Err(invalid("invalid packed collection footer"));
        }
        Ok(result)
    }

    pub(super) fn packed_object(&mut self, kind: u8) -> io::Result<Object> {
        if matches!(kind, 14 | 18) {
            let nodes = self.count(8)?;
            let mut list = Vector::new();
            for _ in 0..nodes {
                let container = if kind == 18 { self.len()? } else { 2 };
                let raw = self.string()?;
                match container {
                    1 => list.push_back(raw.into()),
                    2 => list.extend(
                        self.elements(raw, kind == 18)?
                            .into_iter()
                            .map(crate::server::tier::Blob::from),
                    ),
                    _ => return Err(invalid("invalid quicklist container")),
                }
            }
            if list.is_empty() {
                return Err(invalid("empty RDB list"));
            }
            return Ok(Object::list(list));
        }
        let raw = self.string()?;
        if kind == 9 {
            let mut p = Packed { bytes: raw, pos: 0 };
            let count = p.byte()?;
            let mut hash = HashFields::new();
            while p.bytes.get(p.pos) != Some(&255) {
                self.charge(64)?;
                let n = p.map_len()?;
                let field = p.take(n)?;
                let n = p.map_len()?;
                let pad = p.byte()?;
                let value = p.take(n)?;
                p.take(usize::from(pad))?;
                if hash.insert(field, value).is_some() {
                    return Err(invalid("duplicate zipmap field"));
                }
            }
            if hash.is_empty()
                || p.pos + 1 != p.bytes.len()
                || (count != 254 && usize::from(count) != hash.len())
            {
                return Err(invalid("invalid zipmap count"));
            }
            return Ok(Object::Hash(hash));
        }
        if kind == 11 {
            let mut p = Packed { bytes: raw, pos: 0 };
            let width = p.le(4)? as usize;
            let count = p.le(4)? as usize;
            if !matches!(width, 2 | 4 | 8)
                || count == 0
                || count.checked_mul(width) != Some(p.bytes.len() - p.pos)
            {
                return Err(invalid("invalid intset size"));
            }
            self.charge(
                count
                    .checked_mul(32)
                    .ok_or_else(|| invalid("invalid intset count"))?,
            )?;
            let mut members = Members::restoring();
            let mut previous = None;
            for _ in 0..count {
                let value = p.signed(width)?;
                if previous.is_some_and(|n| n >= value) {
                    return Err(invalid("invalid intset order"));
                }
                members.insert(value.to_string().into());
                previous = Some(value);
            }
            return Ok(Object::Set(members));
        }
        let items = self.elements(raw, matches!(kind, 16 | 17 | 20))?;
        if items.is_empty() {
            return Err(invalid("empty packed collection"));
        }
        match kind {
            10 => Ok(Object::list(items.into_iter().map(Into::into).collect())),
            20 => {
                let n = items.len();
                let set: Members = items.into_iter().collect();
                if set.len() != n {
                    return Err(invalid("duplicate packed set member"));
                }
                Ok(Object::Set(set))
            }
            12 | 13 | 16 | 17 if items.len().is_multiple_of(2) => {
                let mut pairs = items.into_iter();
                if matches!(kind, 13 | 16) {
                    let mut hash = HashFields::new();
                    while let Some(field) = pairs.next() {
                        if hash.insert(field, pairs.next().unwrap()).is_some() {
                            return Err(invalid("duplicate packed hash field"));
                        }
                    }
                    Ok(Object::Hash(hash))
                } else {
                    let mut set = SortedSet::default();
                    while let Some(member) = pairs.next() {
                        sorted_insert(&mut set, member, decimal_score(&pairs.next().unwrap())?)?;
                    }
                    Ok(Object::Sorted(set.into()))
                }
            }
            _ => Err(invalid("invalid packed collection type or length")),
        }
    }
}
