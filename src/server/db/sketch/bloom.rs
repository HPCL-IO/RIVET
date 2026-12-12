use super::*;
use std::f64::consts::LN_2;

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server::db) struct Link {
    pub capacity: usize,
    pub rate: f64,
    pub bpe: f64,
    pub hashes: u32,
    pub count: usize,
    pub words: Vector<u64>,
}
impl Link {
    fn new(capacity: usize, rate: f64) -> Result<Self> {
        let bpe = -rate.ln() / 0.480453013918201;
        let bits = (capacity as f64 * bpe) as usize;
        let size = bits.max(1).div_ceil(64);
        if size > LIMIT / 8 {
            return Err("ERR Bloom filter exceeds allocation limit");
        }
        let hashes = (bpe * LN_2).ceil() as u32;
        if hashes == 0 || hashes > 1024 {
            return Err(SYNTAX);
        }
        Ok(Self {
            capacity,
            rate,
            bpe,
            hashes,
            count: 0,
            words: std::iter::repeat_n(0, size).collect(),
        })
    }
    fn places(&self, h: (u64, u64)) -> impl Iterator<Item = (usize, u64)> + use<> {
        let bits = (self.words.len() * 64) as u64;
        (0..self.hashes).map(move |n| {
            let i = h.0.wrapping_add(u64::from(n).wrapping_mul(h.1)) % bits;
            ((i / 64) as usize, 1 << (i % 64))
        })
    }
    pub fn raw(&self) -> Vec<u8> {
        self.words.iter().flat_map(|w| w.to_le_bytes()).collect()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct Bloom {
    pub growth: u32,
    pub scalable: bool,
    pub(in crate::server::db) filters: Vector<Link>,
}
impl Bloom {
    fn new(capacity: usize, error: f64, growth: u32, scalable: bool) -> Result<Self> {
        Ok(Self {
            growth,
            scalable,
            filters: Vector::unit(Link::new(
                capacity,
                if scalable { error * 0.5 } else { error },
            )?),
        })
    }
    fn hash(item: &[u8]) -> (u64, u64) {
        let a = hll::hash(item, 0xc6a4a7935bd1e995);
        (a, hll::hash(item, a))
    }
    fn member(&self, h: (u64, u64)) -> bool {
        self.filters
            .iter()
            .rev()
            .any(|s| s.places(h).all(|(i, mask)| s.words[i] & mask != 0))
    }
    fn insert(&mut self, item: &Bytes) -> Result<bool> {
        let h = Self::hash(item);
        if self.member(h) {
            return Ok(false);
        }
        let last = self.filters.back().unwrap();
        if last.count >= last.capacity {
            if !self.scalable {
                return Err(FULL);
            }
            let cap = last
                .capacity
                .checked_mul(self.growth as usize)
                .ok_or(SYNTAX)?;
            let next = Link::new(cap, last.rate * 0.5)?;
            if self.filters.iter().map(|s| s.words.len()).sum::<usize>() + next.words.len()
                > LIMIT / 8
            {
                return Err("ERR Bloom filter exceeds allocation limit");
            }
            self.filters.push_back(next);
        }
        let last = self.filters.back_mut().unwrap();
        for (i, mask) in last.places(h) {
            last.words[i] |= mask;
        }
        last.count += 1;
        Ok(true)
    }
    fn count(&self) -> usize {
        self.filters.iter().map(|s| s.count).sum()
    }
    pub(super) fn info(&self, arg: Option<&Bytes>) -> Result<Reply> {
        let size = 32
            + self
                .filters
                .iter()
                .map(|s| 64 + s.words.len() * 8)
                .sum::<usize>();
        info(
            &[
                (
                    "CAPACITY",
                    "Capacity",
                    Reply::Int(self.filters.iter().map(|s| s.capacity as i64).sum()),
                ),
                ("SIZE", "Size", Reply::Int(size as i64)),
                (
                    "FILTERS",
                    "Number of filters",
                    Reply::Int(self.filters.len() as i64),
                ),
                (
                    "ITEMS",
                    "Number of items inserted",
                    Reply::Int(self.count() as i64),
                ),
                (
                    "EXPANSION",
                    "Expansion rate",
                    if self.scalable {
                        Reply::Int(self.growth.into())
                    } else {
                        Reply::Null
                    },
                ),
            ],
            arg,
        )
    }
    pub fn options(&self) -> u32 {
        if self.scalable { 5 } else { 13 }
    }
    fn header(&self) -> Bytes {
        let mut b = Vec::new();
        b.extend((self.count() as u64).to_le_bytes());
        b.extend((self.filters.len() as u32).to_le_bytes());
        b.extend(self.options().to_le_bytes());
        b.extend(self.growth.to_le_bytes());
        for s in &self.filters {
            for n in [
                (s.words.len() * 8) as u64,
                (s.words.len() * 64) as u64,
                s.count as u64,
                s.rate.to_bits(),
                s.bpe.to_bits(),
            ] {
                b.extend(n.to_le_bytes())
            }
            b.extend(s.hashes.to_le_bytes());
            b.extend((s.capacity as u64).to_le_bytes());
            b.push(0);
        }
        b.into()
    }
    fn load_header(input: &[u8]) -> Result<Self> {
        let get64 = |b: &[u8]| u64::from_le_bytes(b[..8].try_into().unwrap());
        let get32 = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        if input.len() < 20 || !(input.len() - 20).is_multiple_of(53) {
            return Err(SYNTAX);
        }
        let count = get64(input);
        let n = get32(&input[8..]) as usize;
        let flags = get32(&input[12..]);
        let growth = get32(&input[16..]);
        if n == 0 || n != (input.len() - 20) / 53 || !matches!(flags, 5 | 13) || growth == 0 {
            return Err(SYNTAX);
        }
        let mut filters = Vector::new();
        let mut used = 0;
        let mut total = 0u64;
        for p in input[20..].chunks_exact(53) {
            let size = get64(p) as usize;
            let bits = get64(&p[8..]);
            let items = get64(&p[16..]);
            let rate = f64::from_bits(get64(&p[24..]));
            let bpe = f64::from_bits(get64(&p[32..]));
            let hashes = get32(&p[40..]);
            let capacity = get64(&p[44..]);
            if p[52] != 0
                || size == 0
                || size > LIMIT - used
                || !size.is_multiple_of(8)
                || bits != size as u64 * 8
                || !(0.0 < rate && rate < 1.0)
                || !bpe.is_finite()
                || bpe <= 0.0
                || !(1..=1024).contains(&hashes)
                || items > capacity
                || capacity > i64::MAX as u64
            {
                return Err(SYNTAX);
            }
            used += size;
            total = total.checked_add(items).ok_or(SYNTAX)?;
            filters.push_back(Link {
                capacity: capacity as usize,
                rate,
                bpe,
                hashes,
                count: items as usize,
                words: std::iter::repeat_n(0, size / 8).collect(),
            });
        }
        if count != total {
            return Err(SYNTAX);
        }
        Ok(Self {
            growth,
            scalable: flags == 5,
            filters,
        })
    }
    fn scan(&self, cursor: usize) -> Reply {
        let pair = |i, b| Reply::Array(vec![Reply::Int(i), Reply::Bulk(b)]);
        if cursor == 0 {
            return pair(1, self.header());
        }
        let mut start = cursor - 1;
        for s in &self.filters {
            let size = s.words.len() * 8;
            if start < size {
                let n = (16 * 1024 * 1024).min(size - start);
                let data = s.raw();
                return pair(
                    (cursor + n) as i64,
                    Bytes::copy_from_slice(&data[start..start + n]),
                );
            }
            start -= size;
        }
        pair(0, Bytes::new())
    }
    fn load(&mut self, cursor: usize, data: &[u8]) -> Result<()> {
        let mut offset = cursor
            .checked_sub(1)
            .and_then(|n| n.checked_sub(data.len()))
            .ok_or(SYNTAX)?;
        for s in &mut self.filters {
            let size = s.words.len() * 8;
            if offset < size {
                if data.is_empty() || data.len() > size - offset {
                    return Err(SYNTAX);
                }
                for (pos, &byte) in (offset..).zip(data) {
                    let shift = (pos % 8) * 8;
                    let w = &mut s.words[pos / 8];
                    *w = (*w & !(255 << shift)) | (u64::from(byte) << shift);
                }
                return Ok(());
            }
            offset -= size;
        }
        Err(SYNTAX)
    }
}

impl Db {
    pub(in crate::server::db) fn bloom_command(&mut self, op: Op, a: &[Bytes]) -> Result<Reply> {
        use Op::*;
        if !super::super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let k = &a[0];
        let old = match self.get(k) {
            Some(Object::Sketch(s)) => match &**s {
                Sketch::Bloom(b) => Some(b),
                _ => return Err(WRONG),
            },
            None => None,
            _ => return Err(WRONG),
        };
        let publish =
            |db: &mut Self, b: Bloom| db.update(k, Object::Sketch(Box::new(Sketch::Bloom(b))));
        match op {
            Bfinfo => return old.ok_or(MISSING)?.info(a.get(1)),
            Bfcard => return Ok(Reply::Int(old.map_or(0, |s| s.count()) as i64)),
            Bfexists | Bfmexists => {
                let mut rows = a[1..]
                    .iter()
                    .map(|v| Reply::Bool(old.is_some_and(|s| s.member(Bloom::hash(v)))));
                return Ok(if op == Bfexists {
                    rows.next().unwrap()
                } else {
                    Reply::Array(rows.collect())
                });
            }
            Bfscandump => {
                return Ok(old
                    .ok_or(MISSING)?
                    .scan(usize::try_from(integer(&a[1])?).map_err(|_| SYNTAX)?));
            }
            Bfloadchunk => {
                let i = positive(&a[1])?;
                let b = if i == 1 && old.is_none() {
                    Bloom::load_header(&a[2])?
                } else {
                    let mut b = old.ok_or(MISSING)?.clone();
                    b.load(i, &a[2])?;
                    b
                };
                publish(self, b);
                return Ok(Reply::ok());
            }
            _ => {}
        }
        let mut capacity = 100;
        let mut rate = 0.01;
        let mut growth = 2;
        let mut scalable = true;
        let mut create = true;
        let mut i = 1;
        if op == Bfreserve {
            if old.is_some() {
                return Err("ERR item exists");
            }
            rate = probability(&a[1])?;
            capacity = positive(&a[2])?;
            i = 3;
        }
        if matches!(op, Bfreserve | Bfinsert) {
            while i < a.len() {
                let flag = &a[i];
                i += 1;
                if op == Bfinsert && eq(flag, b"ITEMS") {
                    break;
                }
                if op == Bfinsert && eq(flag, b"NOCREATE") {
                    create = false;
                    continue;
                }
                if eq(flag, b"NONSCALING") {
                    scalable = false;
                    continue;
                }
                let raw = a.get(i).ok_or(SYNTAX)?;
                i += 1;
                if eq(flag, b"EXPANSION") {
                    growth = u32::try_from(positive(raw)?).map_err(|_| SYNTAX)?
                } else if op == Bfinsert && eq(flag, b"CAPACITY") {
                    capacity = positive(raw)?
                } else if op == Bfinsert && eq(flag, b"ERROR") {
                    rate = probability(raw)?
                } else {
                    return Err(SYNTAX);
                }
            }
            if op == Bfinsert && i >= a.len() {
                return Err(SYNTAX);
            }
        }
        let fresh = old.is_none();
        let mut b = match old {
            Some(b) => b.clone(),
            None if create => Bloom::new(capacity, rate, growth, scalable)?,
            None => return Err(MISSING),
        };
        if op == Bfreserve {
            publish(self, b);
            return Ok(Reply::ok());
        }
        let mut changed = fresh;
        let mut out = Vec::new();
        for item in &a[i..] {
            match b.insert(item) {
                Ok(added) => {
                    changed |= added;
                    out.push(Reply::Bool(added))
                }
                Err(e) if op == Bfadd => return Err(e),
                Err(e) => {
                    out.push(Reply::error(e));
                    break;
                }
            }
        }
        if changed {
            publish(self, b)
        }
        Ok(if op == Bfadd {
            out.pop().unwrap()
        } else {
            Reply::Array(out)
        })
    }
}
