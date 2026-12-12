use super::*;

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct Cuckoo {
    pub buckets: usize,
    pub bucket_size: usize,
    pub iterations: usize,
    pub expansion: usize,
    pub items: u64,
    pub deletes: u64,
    pub filters: Vector<Vector<u8>>,
}
fn alternate(bucket: usize, fp: u8) -> usize {
    bucket ^ usize::from(fp).wrapping_mul(0x5bd1e995)
}
fn fingerprint(item: &Bytes) -> (usize, u8) {
    let h = hll::hash(item, 0);
    (h as usize, (h % 255 + 1) as u8)
}
fn slots(bytes: usize, size: usize, bucket: usize, fp: u8) -> impl Iterator<Item = usize> {
    let mask = bytes / size - 1;
    [bucket & mask, alternate(bucket, fp) & mask]
        .into_iter()
        .flat_map(move |b| b * size..(b + 1) * size)
}
impl Cuckoo {
    fn new(capacity: usize, size: usize, iterations: usize, expansion: usize) -> Result<Self> {
        if !(1..=255).contains(&size)
            || !(1..=65535).contains(&iterations)
            || expansion > 32768
            || capacity < size * 2
        {
            return Err(SYNTAX);
        }
        let buckets = (capacity / size)
            .checked_next_power_of_two()
            .ok_or(SYNTAX)?;
        let expansion = if expansion == 0 {
            0
        } else {
            expansion.next_power_of_two()
        };
        let mut s = Self {
            buckets,
            bucket_size: size,
            iterations,
            expansion,
            items: 0,
            deletes: 0,
            filters: Vector::new(),
        };
        s.grow()?;
        Ok(s)
    }
    fn grow(&mut self) -> Result<()> {
        let prev = self.filters.back();
        let n = if let Some(old) = prev {
            old.len().checked_mul(self.expansion)
        } else {
            self.buckets.checked_mul(self.bucket_size)
        }
        .ok_or(SYNTAX)?;
        let used: usize = self.filters.iter().map(Vector::len).sum();
        if n == 0 || n > LIMIT - used || self.filters.len() >= 65535 {
            return Err("ERR Cuckoo filter is full");
        }
        self.filters.push_back(std::iter::repeat_n(0, n).collect());
        Ok(())
    }
    fn count(&self, key: (usize, u8)) -> i64 {
        self.filters
            .iter()
            .map(|f| {
                slots(f.len(), self.bucket_size, key.0, key.1)
                    .filter(|&i| f[i] == key.1)
                    .count() as i64
            })
            .sum()
    }
    fn insert(&mut self, (bucket, fp): (usize, u8)) -> Result<()> {
        for filter in self.filters.iter_mut().rev() {
            if let Some(i) =
                slots(filter.len(), self.bucket_size, bucket, fp).find(|&i| filter[i] == 0)
            {
                filter[i] = fp;
                self.items += 1;
                return Ok(());
            }
        }
        let old = self.filters.back().unwrap();
        let mut f = old.clone();
        let mask = f.len() / self.bucket_size - 1;
        let mut bucket_ix = bucket & mask;
        let mut value = fp;
        for step in 0..self.iterations {
            let slot = bucket_ix * self.bucket_size + step % self.bucket_size;
            std::mem::swap(&mut f[slot], &mut value);
            bucket_ix = alternate(bucket_ix, value) & mask;
            let base = bucket_ix * self.bucket_size;
            if let Some(i) = (base..base + self.bucket_size).find(|&i| f[i] == 0) {
                f[i] = value;
                *self.filters.back_mut().unwrap() = f;
                self.items += 1;
                return Ok(());
            }
        }
        self.grow()?;
        let f = self.filters.back_mut().unwrap();
        let i = (bucket & (f.len() / self.bucket_size - 1)) * self.bucket_size;
        f[i] = fp;
        self.items += 1;
        Ok(())
    }
    fn delete(&mut self, (bucket, fp): (usize, u8)) -> bool {
        for f in self.filters.iter_mut().rev() {
            if let Some(i) = slots(f.len(), self.bucket_size, bucket, fp).find(|&i| f[i] == fp) {
                f[i] = 0;
                self.items = self.items.saturating_sub(1);
                self.deletes += 1;
                if self.filters.len() > 1 && self.deletes as f64 > self.items as f64 * 0.1 {
                    self.compact(false)
                }
                return true;
            }
        }
        false
    }
    fn compact(&mut self, all: bool) {
        let size = self.bucket_size;
        for n in (1..self.filters.len()).rev() {
            let mut source = self.filters[n].clone();
            let mut empty = true;
            for i in 0..source.len() {
                let fp = source[i];
                if fp == 0 {
                    continue;
                }
                let slot = self.filters.iter().take(n).enumerate().find_map(|(j, f)| {
                    slots(f.len(), size, i / size, fp)
                        .find(|&k| f[k] == 0)
                        .map(|k| (j, k))
                });
                if let Some((j, k)) = slot {
                    self.filters[j][k] = fp;
                    source[i] = 0
                } else {
                    empty = false
                }
            }
            if empty && n == self.filters.len() - 1 {
                self.filters.pop_back();
            } else {
                self.filters[n] = source;
            }
            if !empty && !all {
                break;
            }
        }
        self.deletes = 0
    }
    pub(super) fn info(&self) -> Reply {
        Reply::Map(
            [
                (
                    "Size",
                    (40 + self.filters.iter().map(|f| 16 + f.len()).sum::<usize>()) as i64,
                ),
                ("Number of buckets", self.buckets as i64),
                ("Number of filters", self.filters.len() as i64),
                ("Number of items inserted", self.items as i64),
                ("Number of items deleted", self.deletes as i64),
                ("Bucket size", self.bucket_size as i64),
                ("Expansion rate", self.expansion as i64),
                ("Max iterations", self.iterations as i64),
            ]
            .into_iter()
            .map(|(k, v)| (Reply::text(k), Reply::Int(v)))
            .collect(),
        )
    }
    fn header(&self) -> Bytes {
        let mut b = Vec::with_capacity(38);
        for n in [
            self.items,
            self.buckets as u64,
            self.deletes,
            self.filters.len() as u64,
        ] {
            b.extend(n.to_le_bytes())
        }
        for n in [self.bucket_size, self.iterations, self.expansion] {
            b.extend((n as u16).to_le_bytes())
        }
        b.into()
    }
    pub(in crate::server::db) fn blank(
        items: u64,
        buckets: usize,
        deletes: u64,
        n: usize,
        size: usize,
        iterations: usize,
        expansion: usize,
    ) -> Result<Self> {
        if n == 0
            || n > 65535
            || !buckets.is_power_of_two()
            || !(1..=255).contains(&size)
            || !(1..=65535).contains(&iterations)
            || expansion > 32768
            || expansion != 0 && !expansion.is_power_of_two()
            || deletes > i64::MAX as u64
        {
            return Err(SYNTAX);
        }
        let mut s = Self {
            items,
            buckets,
            deletes,
            bucket_size: size,
            iterations,
            expansion,
            filters: Vector::new(),
        };
        let mut allocated = 0usize;
        let mut length = buckets.checked_mul(size).ok_or(SYNTAX)?;
        for index in 0..n {
            if index != 0 {
                length = length.checked_mul(expansion).ok_or(SYNTAX)?;
            }
            if length == 0 || length > LIMIT - allocated {
                return Err(SYNTAX);
            }
            allocated += length;
            s.filters
                .push_back(std::iter::repeat_n(0, length).collect());
        }
        if items > allocated as u64 {
            return Err(SYNTAX);
        }
        Ok(s)
    }
    fn from_header(data: &[u8]) -> Result<Self> {
        if data.len() != 38 {
            return Err(SYNTAX);
        }
        let long = |i: usize| u64::from_le_bytes(data[i..i + 8].try_into().unwrap());
        let short = |i: usize| u16::from_le_bytes(data[i..i + 2].try_into().unwrap()) as usize;
        Self::blank(
            long(0),
            long(8) as usize,
            long(16),
            long(24) as usize,
            short(32),
            short(34),
            short(36),
        )
    }
    fn scan(&self, cursor: usize) -> Reply {
        let pair = |i, b| Reply::Array(vec![Reply::Int(i), b]);
        if self.items == 0 {
            return pair(0, Reply::Null);
        }
        if cursor == 0 {
            return pair(1, Reply::Bulk(self.header()));
        }
        let mut off = cursor - 1;
        let limit = 16 * 1024 * 1024;
        for f in &self.filters {
            if off < f.len() {
                if f.len() <= limit {
                    off = 0
                }
                let n = (f.len() - off).min(limit);
                return pair(
                    (cursor + n) as i64,
                    Reply::Bulk(
                        f.iter()
                            .skip(off)
                            .take(n)
                            .copied()
                            .collect::<Vec<_>>()
                            .into(),
                    ),
                );
            }
            off -= f.len()
        }
        pair(0, Reply::Null)
    }
    fn load(&mut self, cursor: usize, data: &[u8]) -> Result<()> {
        let mut offset = cursor
            .checked_sub(1)
            .and_then(|n| n.checked_sub(data.len()))
            .ok_or(SYNTAX)?;
        for f in &mut self.filters {
            if offset < f.len() {
                if data.is_empty() || data.len() > f.len() - offset {
                    return Err(SYNTAX);
                }
                for (i, &v) in (offset..).zip(data) {
                    f[i] = v
                }
                return Ok(());
            }
            offset -= f.len()
        }
        Err(SYNTAX)
    }
}
impl Db {
    pub(in crate::server::db) fn cuckoo_command(&mut self, op: Op, a: &[Bytes]) -> Result<Reply> {
        use Op::*;
        if !super::super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let key = &a[0];
        let old = match self.get(key) {
            Some(Object::Sketch(s)) => match &**s {
                Sketch::Cuckoo(c) => Some(c),
                _ => return Err(WRONG),
            },
            None => None,
            _ => return Err(WRONG),
        };
        let put =
            |db: &mut Self, c: Cuckoo| db.update(key, Object::Sketch(Box::new(Sketch::Cuckoo(c))));
        match op {
            Cfinfo => return Ok(old.ok_or(MISSING)?.info()),
            Cfcount => return Ok(Reply::Int(old.map_or(0, |s| s.count(fingerprint(&a[1]))))),
            Cfexists | Cfmexists => {
                let mut values = a[1..]
                    .iter()
                    .map(|x| Reply::Bool(old.is_some_and(|s| s.count(fingerprint(x)) > 0)));
                return Ok(if op == Cfexists {
                    values.next().unwrap()
                } else {
                    Reply::Array(values.collect())
                });
            }
            Cfdel => {
                let mut s = old.ok_or(MISSING)?.clone();
                let removed = s.delete(fingerprint(&a[1]));
                if removed {
                    put(self, s)
                }
                return Ok(Reply::Bool(removed));
            }
            Cfcompact => {
                let mut s = old.ok_or(MISSING)?.clone();
                s.compact(true);
                put(self, s);
                return Ok(Reply::ok());
            }
            Cfscandump => {
                return Ok(old
                    .ok_or(MISSING)?
                    .scan(usize::try_from(integer(&a[1])?).map_err(|_| SYNTAX)?));
            }
            Cfloadchunk => {
                let i = positive(&a[1])?;
                let s = if old.is_none() && i == 1 {
                    Cuckoo::from_header(&a[2])?
                } else {
                    let mut s = old.ok_or(MISSING)?.clone();
                    s.load(i, &a[2])?;
                    s
                };
                put(self, s);
                return Ok(Reply::ok());
            }
            _ => {}
        }
        let mut capacity = 1024;
        let mut size = 2;
        let mut iterations = 20;
        let mut expansion = 1;
        let mut create = true;
        let mut start = 1;
        if op == Cfreserve {
            if old.is_some() {
                return Err("ERR item exists");
            }
            capacity = positive(&a[1])?;
            if !a.len().is_multiple_of(2) {
                return Err(SYNTAX);
            }
            for p in a[2..].chunks_exact(2) {
                if eq(&p[0], b"BUCKETSIZE") {
                    size = positive(&p[1])?
                } else if eq(&p[0], b"MAXITERATIONS") {
                    iterations = positive(&p[1])?
                } else if eq(&p[0], b"EXPANSION") {
                    expansion = usize::try_from(integer(&p[1])?).map_err(|_| SYNTAX)?
                } else {
                    return Err(SYNTAX);
                }
            }
        }
        let multi = matches!(op, Cfinsert | Cfinsertnx);
        let nx = matches!(op, Cfaddnx | Cfinsertnx);
        if multi {
            loop {
                let flag = a.get(start).ok_or(SYNTAX)?;
                start += 1;
                if eq(flag, b"ITEMS") {
                    break;
                }
                if eq(flag, b"NOCREATE") {
                    create = false
                } else if eq(flag, b"CAPACITY") {
                    capacity = positive(a.get(start).ok_or(SYNTAX)?)?;
                    start += 1
                } else {
                    return Err(SYNTAX);
                }
            }
            if start >= a.len() {
                return Err(SYNTAX);
            }
        }
        let fresh = old.is_none();
        let mut s = match old {
            Some(c) => c.clone(),
            None if create => Cuckoo::new(capacity, size, iterations, expansion)?,
            None => return Err(MISSING),
        };
        if op == Cfreserve {
            put(self, s);
            return Ok(Reply::ok());
        }
        let mut out = Vec::new();
        let mut changed = fresh;
        for v in &a[start..] {
            let key = fingerprint(v);
            let code = if nx && s.count(key) > 0 {
                0
            } else {
                match s.insert(key) {
                    Ok(()) => {
                        changed = true;
                        1
                    }
                    Err(e) if !multi => return Err(e),
                    Err(_) => -1,
                }
            };
            let reply = if !multi || !nx && code >= 0 {
                Reply::Bool(code == 1)
            } else if !nx {
                Reply::Protocol(Box::new(Reply::Int(-1)), Box::new(Reply::Bool(false)))
            } else {
                Reply::Int(code)
            };
            out.push(reply);
        }
        if changed {
            put(self, s)
        }
        Ok(if multi {
            Reply::Array(out)
        } else {
            out.pop().unwrap()
        })
    }
}
