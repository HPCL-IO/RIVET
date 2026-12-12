use super::*;

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct Digest {
    pub compression: usize,
    pub min: f64,
    pub max: f64,
    pub nodes: Vector<(f64, u64)>,
    pub merged: usize,
    pub weight: u64,
    pub merged_weight: u64,
    pub passes: u64,
}
impl Digest {
    pub(in crate::server::db) fn new(compression: usize) -> Result<Self> {
        if compression == 0 || compression > (LIMIT / 16 - 10) / 6 {
            return Err(SYNTAX);
        }
        Ok(Self {
            compression,
            min: f64::MAX,
            max: -f64::MAX,
            nodes: Vector::new(),
            merged: 0,
            weight: 0,
            merged_weight: 0,
            passes: 0,
        })
    }
    pub(in crate::server::db) fn capacity(&self) -> usize {
        self.compression * 6 + 10
    }
    pub(in crate::server::db) fn compress(&mut self) {
        if self.merged == self.nodes.len() {
            return;
        }
        let mut sorted = Vec::from_iter(self.nodes.iter().copied());
        sorted.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        let total = self.weight as f64;
        let normal = self.compression as f64 / (std::f64::consts::TAU * total * total.ln());
        let mut out = Vector::new();
        let mut cursor = 0u64;
        for (x, n) in sorted {
            if let Some((mean, w)) = out.back_mut() {
                let combined: u64 = *w + n;
                let left = cursor as f64 / total;
                let right = (cursor + combined) as f64 / total;
                if combined as f64 * normal <= (left * (1.0 - left)).min(right * (1.0 - right)) {
                    let adjusted = *mean + (x - *mean) * n as f64 / combined as f64;
                    *mean = if f64::is_finite(adjusted) {
                        adjusted
                    } else {
                        *mean * (*w as f64 / combined as f64) + x * (n as f64 / combined as f64)
                    };
                    *w = combined;
                    continue;
                }
                cursor += *w;
            }
            out.push_back((x, n));
        }
        self.nodes = out;
        self.merged = self.nodes.len();
        self.merged_weight = self.weight;
        self.passes += 1
    }
    fn add(&mut self, x: f64, n: u64) -> Result<()> {
        if !x.is_finite() || n == 0 {
            return Err(SYNTAX);
        }
        if self.nodes.len() >= self.capacity() - 1 {
            self.compress()
        }
        self.weight = self
            .weight
            .checked_add(n)
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or(SYNTAX)?;
        self.min = self.min.min(x);
        self.max = self.max.max(x);
        self.nodes.push_back((x, n));
        Ok(())
    }
    fn quantile(&self, q: f64) -> f64 {
        let Some(&(lo, l)) = self.nodes.front() else {
            return f64::NAN;
        };
        if self.nodes.len() == 1 {
            return lo;
        }
        let &(hi, h) = self.nodes.back().unwrap();
        let total = self.weight as f64;
        let at = q * total;
        if at < 1. {
            return self.min;
        }
        if at > total - 1. {
            return self.max;
        }
        if l > 1 && at < (l as f64) / 2. {
            return self.min + (at - 1.) / (l as f64 / 2. - 1.) * (lo - self.min);
        }
        if h > 1 && total - at <= h as f64 / 2. {
            return self.max - (total - at - 1.) / (h as f64 / 2. - 1.) * (self.max - hi);
        }
        let mut middle = l as f64 / 2.;
        for (&(a, n), &(b, m)) in self.nodes.iter().zip(self.nodes.iter().skip(1)) {
            let span = (n + m) as f64 / 2.;
            if at < middle + span {
                let left = at - middle;
                let right = span - left;
                if n == 1 && left < 0.5 {
                    return a;
                }
                if m == 1 && right <= 0.5 {
                    return b;
                }
                let aw = right - if m == 1 { 0.5 } else { 0. };
                let bw = left - if n == 1 { 0.5 } else { 0. };
                return ((a * aw + b * bw) / (aw + bw)).clamp(a, b);
            }
            middle += span
        }
        self.max
    }
    fn cdf(&self, x: f64) -> f64 {
        let Some(&(lo, l)) = self.nodes.front() else {
            return f64::NAN;
        };
        let &(hi, h) = self.nodes.back().unwrap();
        let total = self.weight as f64;
        if x < self.min {
            return 0.;
        }
        if x > self.max {
            return 1.;
        }
        if self.nodes.len() == 1 {
            return 0.5;
        }
        if x < lo {
            return if x == self.min {
                0.5 / total
            } else {
                (1. + (x - self.min) / (lo - self.min) * (l as f64 / 2. - 1.)) / total
            };
        }
        if x > hi {
            return if x == self.max {
                1. - 0.5 / total
            } else {
                1. - (1. + (self.max - x) / (self.max - hi) * (h as f64 / 2. - 1.)) / total
            };
        }
        let mut cursor = 0u64;
        for (i, (&(a, n), &(b, m))) in self.nodes.iter().zip(self.nodes.iter().skip(1)).enumerate()
        {
            if x == a {
                let group: u64 = self
                    .nodes
                    .iter()
                    .skip(i)
                    .take_while(|(v, _)| *v == x)
                    .map(|(_, n)| n)
                    .sum();
                return (cursor as f64 + group as f64 / 2.) / total;
            }
            if x > a && x < b {
                if n == 1 && m == 1 {
                    return (cursor + 1) as f64 / total;
                }
                let left = if n == 1 { 0.5 } else { 0. };
                let right = if m == 1 { 0.5 } else { 0. };
                let base = cursor as f64 + n as f64 / 2. + left;
                let span = (n + m) as f64 / 2. - left - right;
                return (base + span * (x - a) / (b - a)) / total;
            }
            cursor += n;
        }
        1. - 0.5 / total
    }
    fn trimmed(&self, lo: f64, hi: f64) -> f64 {
        let lower = (lo * self.weight as f64).floor() as u64;
        let upper = (hi * self.weight as f64).ceil() as u64;
        let mut taken = 0;
        let mut sum = 0.;
        let mut cursor = 0;
        for &(mean, weight) in &self.nodes {
            let next = cursor + weight;
            let n = next.min(upper).saturating_sub(cursor.max(lower));
            sum += mean * n as f64;
            taken += n;
            cursor = next;
            if next >= upper {
                break;
            }
        }
        sum / taken as f64
    }
    pub(super) fn info(&self) -> Reply {
        Reply::Map(
            [
                ("Compression", self.compression as u64),
                ("Capacity", self.capacity() as u64),
                ("Merged nodes", self.merged as u64),
                ("Unmerged nodes", (self.nodes.len() - self.merged) as u64),
                ("Merged weight", self.merged_weight),
                ("Unmerged weight", self.weight - self.merged_weight),
                ("Observations", self.weight),
                ("Total compressions", self.passes),
                ("Memory usage", (80 + self.capacity() * 16) as u64),
            ]
            .into_iter()
            .map(|(k, v)| (Reply::text(k), Reply::Int(v as i64)))
            .collect(),
        )
    }
}
fn numeric(v: &Bytes) -> Result<f64> {
    std::str::from_utf8(v)
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|x| !x.is_nan())
        .ok_or(SYNTAX)
}
impl Db {
    fn digest(&self, k: &Bytes) -> Result<&Digest> {
        match self.get(k) {
            Some(Object::Sketch(s)) => match &**s {
                Sketch::Digest(d) => Ok(d),
                _ => Err(WRONG),
            },
            Some(_) => Err(WRONG),
            None => Err(MISSING),
        }
    }
    fn compact_digest(&mut self, k: &Bytes) -> Result<&Digest> {
        let initial = self.digest(k)?;
        if initial.merged == initial.nodes.len() {
            return self.digest(k);
        }
        let entry = self.data.entries.get_mut(k).unwrap();
        if let Object::Sketch(s) = &mut entry.value
            && let Sketch::Digest(d) = s.as_mut()
        {
            d.compress()
        }
        self.digest(k)
    }
    pub(in crate::server::db) fn digest_command(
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
        let put = |db: &mut Self, d| db.update(key, Object::Sketch(Box::new(Sketch::Digest(d))));
        match op {
            Tdigestcreate => {
                if self.get(key).is_some() {
                    return Err("ERR T-Digest: key already exists");
                }
                let c = match &a[1..] {
                    [] => 100,
                    [flag, n] if eq(flag, b"COMPRESSION") => positive(n)?,
                    _ => return Err(SYNTAX),
                };
                put(self, Digest::new(c)?);
                return Ok(Reply::ok());
            }
            Tdigestmerge => {
                let dest = if self.get(key).is_none() {
                    None
                } else {
                    Some(self.digest(key)?.clone())
                };
                let n = positive(&a[1])?;
                let keys = a.get(2..).and_then(|x| x.get(..n)).ok_or(ARITY)?;
                let mut flags = a[2 + n..].iter();
                let mut c = None;
                let mut replace = false;
                while let Some(flag) = flags.next() {
                    if eq(flag, b"OVERRIDE") {
                        replace = true
                    } else if eq(flag, b"COMPRESSION") {
                        c = Some(positive(flags.next().ok_or(SYNTAX)?)?)
                    } else {
                        return Err(SYNTAX);
                    }
                }
                let mut inputs = Vec::with_capacity(n);
                for k in keys {
                    self.expire_key(k, now);
                    inputs.push(self.compact_digest(k)?.clone())
                }
                let default = if !replace {
                    dest.as_ref().map(|d| d.compression)
                } else {
                    None
                };
                let mut out = Digest::new(
                    c.or(default)
                        .unwrap_or_else(|| inputs.iter().map(|d| d.compression).max().unwrap()),
                )?;
                for mut source in dest.into_iter().filter(|_| !replace).chain(inputs) {
                    out.compress();
                    source.compress();
                    for &(mean, weight) in &source.nodes {
                        out.add(mean, weight)?
                    }
                }
                put(self, out);
                return Ok(Reply::ok());
            }
            Tdigestadd => {
                let mut d = self.digest(key)?.clone();
                for v in &a[1..] {
                    d.add(numeric(v)?, 1)?
                }
                put(self, d);
                return Ok(Reply::ok());
            }
            Tdigestreset => {
                let d = Digest::new(self.digest(key)?.compression)?;
                put(self, d);
                return Ok(Reply::ok());
            }
            Tdigestinfo => return Ok(self.digest(key)?.info()),
            Tdigestmin | Tdigestmax => {
                let d = self.digest(key)?;
                return Ok(Reply::Double(if d.weight == 0 {
                    f64::NAN
                } else if op == Tdigestmin {
                    d.min
                } else {
                    d.max
                }));
            }
            _ => {}
        }
        let vals = a[1..].iter().map(numeric).collect::<Result<Vec<_>>>()?;
        if matches!(op, Tdigestquantile | Tdigesttrimmedmean)
            && vals.iter().any(|n| !(0.0..=1.0).contains(n))
        {
            return Err(SYNTAX);
        }
        if op == Tdigesttrimmedmean && vals[0] >= vals[1] {
            return Err(SYNTAX);
        }
        let ranks = if matches!(op, Tdigestbyrank | Tdigestbyrevrank) {
            a[1..]
                .iter()
                .map(|v| integer(v).and_then(|i| u64::try_from(i).map_err(|_| SYNTAX)))
                .collect::<Result<Vec<_>>>()?
        } else {
            vec![]
        };
        let d = self.compact_digest(key)?;
        if op == Tdigesttrimmedmean {
            return Ok(Reply::Double(d.trimmed(vals[0], vals[1])));
        }
        let size = d.weight as f64;
        let mut out = Vec::new();
        for (i, v) in vals.into_iter().enumerate() {
            let reply = match op {
                Tdigestquantile => Reply::Double(d.quantile(v)),
                Tdigestcdf => Reply::Double(d.cdf(v)),
                Tdigestrank | Tdigestrevrank => {
                    let rev = op == Tdigestrevrank;
                    let rank = if d.weight == 0 {
                        -2
                    } else if v < d.min {
                        if rev { d.weight as i64 } else { -1 }
                    } else if v > d.max {
                        if rev { -1 } else { d.weight as i64 }
                    } else {
                        let pos = d.cdf(v) * size;
                        if rev {
                            (size - pos.round()) as i64
                        } else {
                            (pos - 0.5).ceil() as i64
                        }
                    };
                    Reply::Int(rank)
                }
                Tdigestbyrank | Tdigestbyrevrank => {
                    let rank = ranks[i];
                    let rev = op == Tdigestbyrevrank;
                    Reply::Double(if d.weight == 0 {
                        f64::NAN
                    } else if rank >= d.weight {
                        if rev {
                            f64::NEG_INFINITY
                        } else {
                            f64::INFINITY
                        }
                    } else if rank == 0 {
                        if rev { d.max } else { d.min }
                    } else {
                        d.quantile((if rev { d.weight - rank - 1 } else { rank }) as f64 / size)
                    })
                }
                _ => return Err(ARITY),
            };
            out.push(reply)
        }
        Ok(Reply::Array(out))
    }
}
