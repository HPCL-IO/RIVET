use super::*;

pub(super) fn hash(item: &[u8], seed: u32) -> u32 {
    const M: u32 = 0x5bd1e995;
    let mut h = seed ^ item.len() as u32;
    let mut chunks = item.chunks_exact(4);
    for chunk in &mut chunks {
        let word = u32::from_le_bytes(chunk.try_into().unwrap()).wrapping_mul(M);
        h = h.wrapping_mul(M) ^ (word ^ (word >> 24)).wrapping_mul(M);
    }
    if !chunks.remainder().is_empty() {
        let mut tail = [0; 4];
        tail[..chunks.remainder().len()].copy_from_slice(chunks.remainder());
        h = (h ^ u32::from_le_bytes(tail)).wrapping_mul(M);
    }
    h = (h ^ (h >> 13)).wrapping_mul(M);
    h ^ (h >> 15)
}

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct CountMin {
    pub(in crate::server::db) width: usize,
    pub(in crate::server::db) depth: usize,
    pub(in crate::server::db) count: u64,
    pub(in crate::server::db) cells: Vector<u32>,
}

impl CountMin {
    fn new(width: usize, depth: usize) -> Result<Self> {
        let n = width
            .checked_mul(depth)
            .filter(|n| *n > 0 && *n <= LIMIT / 4)
            .ok_or(SYNTAX)?;
        Ok(Self {
            width,
            depth,
            count: 0,
            cells: std::iter::repeat_n(0, n).collect(),
        })
    }
    fn indices<'a>(&self, item: &'a [u8]) -> impl Iterator<Item = usize> + use<'a> {
        let width = self.width;
        let depth = self.depth;
        (0..depth).map(move |row| row * width + hash(item, row as u32) as usize % width)
    }
    fn query(&self, item: &[u8]) -> u32 {
        self.indices(item).map(|i| self.cells[i]).min().unwrap()
    }
    fn add(&mut self, item: &Bytes, n: u64) -> Result<Reply> {
        self.count = self
            .count
            .checked_add(n)
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or("ERR CMS: overflow")?;
        let delta = n.min(u32::MAX as u64) as u32;
        let width = self.width;
        let mut min = u32::MAX;
        for row in 0..self.depth {
            let i = row * width + hash(item, row as u32) as usize % width;
            let cell = &mut self.cells[i];
            *cell = cell.saturating_add(delta);
            min = min.min(*cell);
        }
        Ok(if min == u32::MAX {
            Reply::error("ERR CMS: overflow")
        } else {
            Reply::Int(i64::from(min))
        })
    }
    pub(super) fn info(&self) -> Reply {
        Reply::Map(vec![
            (Reply::text("width"), Reply::Int(self.width as i64)),
            (Reply::text("depth"), Reply::Int(self.depth as i64)),
            (Reply::text("count"), Reply::Int(self.count as i64)),
        ])
    }
}
impl Db {
    fn cms(&self, key: &Bytes) -> Result<Option<&CountMin>> {
        match self.get(key) {
            Some(Object::Sketch(s)) => match &**s {
                Sketch::CountMin(c) => Ok(Some(c)),
                _ => Err(WRONG),
            },
            None => Ok(None),
            _ => Err(WRONG),
        }
    }
    pub(in crate::server::db) fn cms_command(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
    ) -> Result<Reply> {
        use Op::*;
        if !super::super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let key = &a[0];
        if matches!(op, Cmsinitbydim | Cmsinitbyprob) {
            if self.get(key).is_some() {
                return Err("ERR CMS: key already exists");
            }
            let (width, depth) = if op == Cmsinitbydim {
                (positive(&a[1])?, positive(&a[2])?)
            } else {
                (
                    (2.0 / probability(&a[1])?).ceil() as usize,
                    (-probability(&a[2])?.log2()).ceil() as usize,
                )
            };
            self.update(
                key,
                Object::Sketch(Box::new(Sketch::CountMin(CountMin::new(width, depth)?))),
            );
            return Ok(Reply::ok());
        }
        let s = self.cms(key)?.ok_or(MISSING)?;
        match op {
            Cmsinfo => Ok(s.info()),
            Cmsquery => Ok(Reply::Array(
                a[1..]
                    .iter()
                    .map(|item| Reply::Int(i64::from(s.query(item))))
                    .collect(),
            )),
            Cmsincrby => {
                if a.len().is_multiple_of(2) {
                    return Err(ARITY);
                }
                let mut next = s.clone();
                let mut rows = Vec::new();
                for p in a[1..].chunks_exact(2) {
                    let n = u64::try_from(integer(&p[1])?).map_err(|_| SYNTAX)?;
                    rows.push(next.add(&p[0], n)?);
                }
                self.update(key, Object::Sketch(Box::new(Sketch::CountMin(next))));
                Ok(Reply::Array(rows))
            }
            Cmsmerge => {
                let (width, depth) = (s.width, s.depth);
                let n = positive(&a[1])?;
                if n > a.len() - 2 {
                    return Err(SYNTAX);
                }
                let weights = &a[2 + n..];
                let weights = if weights.is_empty() {
                    vec![1; n]
                } else if weights.len() == n + 1 && eq(&weights[0], b"WEIGHTS") {
                    weights[1..]
                        .iter()
                        .map(|b| integer(b))
                        .collect::<Result<Vec<_>>>()?
                } else {
                    return Err(SYNTAX);
                };
                let mut sources = Vec::new();
                for (k, w) in a[2..2 + n].iter().zip(weights) {
                    self.expire_key(k, now);
                    let c = self.cms(k)?.ok_or(MISSING)?;
                    if (c.width, c.depth) != (width, depth) {
                        return Err("ERR CMS: incompatible dimensions");
                    }
                    sources.push((c.clone(), i128::from(w)));
                }
                let sum = |field: &dyn Fn(&CountMin) -> u64| -> Result<i128> {
                    sources.iter().try_fold(0i128, |sum, (src, w)| {
                        sum.checked_add(i128::from(field(src)) * w)
                            .ok_or("ERR CMS: MERGE overflow")
                    })
                };
                let count = u64::try_from(sum(&|s| s.count)?)
                    .ok()
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or("ERR CMS: MERGE overflow")?;
                let cells = (0..width * depth)
                    .map(|i| {
                        u32::try_from(sum(&|s| s.cells[i].into())?)
                            .map_err(|_| "ERR CMS: MERGE overflow")
                    })
                    .collect::<Result<Vector<_>>>()?;
                self.update(
                    key,
                    Object::Sketch(Box::new(Sketch::CountMin(CountMin {
                        width,
                        depth,
                        cells,
                        count,
                    }))),
                );
                Ok(Reply::ok())
            }
            _ => Err(ARITY),
        }
    }
}
