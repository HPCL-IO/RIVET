use super::*;
use imbl::{OrdMap, OrdSet, Vector};
mod aggregate;
pub(super) mod gorilla;
mod indexed;
mod range;
mod rules;
use aggregate::Aggregation;
pub(super) use indexed::LabelIndex;

type Labels = Vector<(Bytes, Bytes)>;
const MISSING: &str = "ERR TSDB: the key does not exist";
const DUP: &str = "ERR TSDB: update is not supported when DUPLICATE_POLICY is set to BLOCK mode";
#[derive(Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub(super) enum Policy {
    #[default]
    Block,
    First,
    Last,
    Min,
    Max,
    Sum,
}
impl Policy {
    fn parse(s: &[u8]) -> Result<Self> {
        [
            Self::Block,
            Self::First,
            Self::Last,
            Self::Min,
            Self::Max,
            Self::Sum,
        ]
        .into_iter()
        .find(|p| eq(s, p.name().as_bytes()))
        .ok_or(SYNTAX)
    }
    fn name(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::First => "first",
            Self::Last => "last",
            Self::Min => "min",
            Self::Max => "max",
            Self::Sum => "sum",
        }
    }
    fn update(self, old: f64, new: f64) -> Result<f64> {
        Ok(match self {
            Self::Block => return Err(DUP),
            Self::First => old,
            Self::Last => new,
            Self::Min => old.min(new),
            Self::Max => old.max(new),
            Self::Sum => {
                if old.is_nan() {
                    new
                } else if new.is_nan() {
                    old
                } else {
                    old + new
                }
            }
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct Series {
    pub(super) samples: OrdMap<i64, f64>,
    pub(super) labels: Labels,
    pub(super) retention: i64,
    pub(super) policy: Policy,
    pub(super) chunk: usize,
    pub(super) compressed: bool,
    pub(super) ignore: (i64, f64),
    source: Option<Bytes>,
    rules: OrdMap<Bytes, rules::Rule>,
}
impl Default for Series {
    fn default() -> Self {
        Self {
            samples: Default::default(),
            labels: Default::default(),
            retention: 0,
            policy: Policy::Block,
            chunk: 4096,
            compressed: true,
            ignore: (0, 0.0),
            source: None,
            rules: Default::default(),
        }
    }
}
fn number(b: &[u8]) -> Result<f64> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|x| !x.is_infinite())
        .ok_or("ERR TSDB: invalid value")
}
fn natural(b: &Bytes) -> Result<i64> {
    let n = integer(b)?;
    if n < 0 {
        return Err(SYNTAX);
    }
    Ok(n)
}
fn sample(ts: i64, v: f64) -> Reply {
    Reply::Array(vec![Reply::Int(ts), Reply::Double(v)])
}
fn dual(two: Reply, three: Reply) -> Reply {
    Reply::Protocol(Box::new(two), Box::new(three))
}
fn ts(b: &Bytes, now: i64) -> Result<i64> {
    if b == b"*".as_slice() {
        Ok(now)
    } else {
        natural(b)
    }
}
fn bound(b: &Bytes) -> Result<i64> {
    match b.as_ref() {
        b"-" => Ok(0),
        b"+" => Ok(i64::MAX),
        _ => natural(b),
    }
}

#[derive(Default)]
struct Options {
    retention: Option<i64>,
    policy: Option<Policy>,
    on_duplicate: Option<Policy>,
    chunk: Option<usize>,
    compressed: Option<bool>,
    labels: Option<Labels>,
    ignore: Option<(i64, f64)>,
    timestamp: Option<i64>,
}
impl Options {
    fn parse(mut a: &[Bytes], op: Op, now: i64) -> Result<Self> {
        let mut x = Self::default();
        while let Some((flag, tail)) = a.split_first() {
            if eq(flag, b"LABELS") {
                if !tail.len().is_multiple_of(2) {
                    return Err(SYNTAX);
                }
                let mut labels = Labels::new();
                for p in tail.chunks_exact(2) {
                    if p[0].is_empty() || p[1].is_empty() {
                        return Err(SYNTAX);
                    }
                    labels.push_back((p[0].clone(), p[1].clone()));
                }
                x.labels = Some(labels);
                break;
            }
            let (raw, tail) = tail.split_first().ok_or(SYNTAX)?;
            a = tail;
            if eq(flag, b"RETENTION") {
                x.retention = Some(natural(raw)?)
            } else if eq(flag, b"CHUNK_SIZE") {
                let n = natural(raw)?;
                if !(48..=1048576).contains(&n) || n % 8 != 0 {
                    return Err(SYNTAX);
                }
                x.chunk = Some(n as usize)
            } else if eq(flag, b"ENCODING") && op != Op::Tsalter {
                x.compressed = Some(if eq(raw, b"COMPRESSED") {
                    true
                } else if eq(raw, b"UNCOMPRESSED") {
                    false
                } else {
                    return Err(SYNTAX);
                })
            } else if eq(flag, b"DUPLICATE_POLICY") {
                x.policy = Some(Policy::parse(raw)?)
            } else if eq(flag, b"ON_DUPLICATE") && op == Op::Tsadd {
                x.on_duplicate = Some(Policy::parse(raw)?)
            } else if eq(flag, b"TIMESTAMP") && matches!(op, Op::Tsincrby | Op::Tsdecrby) {
                x.timestamp = Some(ts(raw, now)?)
            } else if eq(flag, b"IGNORE") {
                let (value, tail) = a.split_first().ok_or(SYNTAX)?;
                let v = number(value)?;
                if v.is_nan() || v < 0.0 {
                    return Err(SYNTAX);
                }
                x.ignore = Some((natural(raw)?, v));
                a = tail;
            } else {
                return Err(SYNTAX);
            }
        }
        Ok(x)
    }
    fn apply(self, s: &mut Series) {
        if let Some(v) = self.retention {
            s.retention = v
        }
        if let Some(v) = self.policy {
            s.policy = v
        }
        if let Some(v) = self.chunk {
            s.chunk = v
        }
        if let Some(v) = self.compressed {
            s.compressed = v
        }
        if let Some(v) = self.labels {
            s.labels = v
        }
        if let Some(v) = self.ignore {
            s.ignore = v
        }
    }
}
impl Series {
    pub(super) fn has_links(&self) -> bool {
        self.source.is_some() || !self.rules.is_empty()
    }
    pub(in crate::server) fn drop_links(&mut self) {
        self.source = None;
        self.rules.clear();
    }
    pub(super) fn reply(&self) -> Reply {
        Reply::Array(self.samples.iter().map(|(&t, &v)| sample(t, v)).collect())
    }
    fn add(&mut self, t: i64, v: f64, policy: Option<Policy>) -> Result<Option<i64>> {
        let policy = policy.unwrap_or(self.policy);
        if let Some(&(last, prev)) = self.samples.get_max() {
            if self.retention > 0 && t < last.saturating_sub(self.retention) {
                return Err("ERR TSDB: timestamp is older than retention");
            }
            if t >= last
                && policy == Policy::Last
                && self.ignore != (0, 0.0)
                && t - last <= self.ignore.0
                && (prev - v).abs() <= self.ignore.1
            {
                return Ok(Some(last));
            }
        }
        let value = if let Some(&old) = self.samples.get(&t) {
            policy.update(old, v)?
        } else {
            v
        };
        self.samples.insert(t, value);
        Ok(None)
    }
    pub(super) fn trim(&mut self) {
        if self.retention != 0
            && let Some(&(last, _)) = self.samples.get_max()
        {
            let min = last.saturating_sub(self.retention);
            while let Some(&(t, _)) = self.samples.get_min()
                && t < min
            {
                self.samples.remove(&t);
            }
        }
    }
}
impl Db {
    fn series(&self, key: &Bytes) -> Result<Option<&Series>> {
        match self.get(key) {
            None => Ok(None),
            Some(Object::Series(s)) => Ok(Some(s)),
            _ => Err(WRONG),
        }
    }
    fn put_series(&mut self, key: &Bytes, s: Series) {
        self.update(key, Object::Series(Box::new(s)));
    }
    fn put_sample(
        &mut self,
        key: &Bytes,
        mut s: Series,
        t: i64,
        v: f64,
        policy: Option<Policy>,
    ) -> Result<Reply> {
        if let Some(old) = s.add(t, v, policy)? {
            return Ok(Reply::Int(old));
        }
        self.compact_sample(key, &mut s, t);
        s.trim();
        self.put_series(key, s);
        Ok(Reply::Int(t))
    }
    pub(super) fn series_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let key = &a[0];
        if matches!(op, Tsqueryindex | Tsmget | Tsmrange | Tsmrevrange) {
            return self.series_query(op, a, now);
        }
        if op == Tsmadd {
            if !a.len().is_multiple_of(3) {
                return Err(ARITY);
            }
            let mut out = Vec::new();
            for p in a.chunks_exact(3) {
                self.expire_key(&p[0], now);
                let result = (|| {
                    let s = self.series(&p[0])?.ok_or(MISSING)?.clone();
                    self.put_sample(&p[0], s, ts(&p[1], now)?, number(&p[2])?, None)
                })();
                out.push(result.unwrap_or_else(Reply::error));
            }
            return Ok(Reply::Array(out));
        }
        if matches!(op, Tscreaterule | Tsdeleterule) {
            return self.rule_command(op, a, now);
        }
        let existing = self.series(key)?;
        if matches!(op, Tscreate | Tsalter) {
            if op == Tscreate && existing.is_some() {
                return Err("ERR TSDB: key already exists");
            }
            if op == Tsalter && existing.is_none() {
                return Err(MISSING);
            }
            let mut s = existing.cloned().unwrap_or_default();
            Options::parse(&a[1..], op, now)?.apply(&mut s);
            s.trim();
            self.put_series(key, s);
            return Ok(Reply::ok());
        }
        if matches!(op, Tsadd | Tsincrby | Tsdecrby) {
            let incr = op != Tsadd;
            let opts = Options::parse(&a[if incr { 2 } else { 3 }..], op, now)?;
            let t = if incr {
                opts.timestamp.unwrap_or(now)
            } else {
                ts(&a[1], now)?
            };
            let mut value = number(&a[if incr { 1 } else { 2 }])?;
            if incr && let Some(&(last, prev)) = existing.and_then(|s| s.samples.get_max()) {
                if t < last {
                    return Err("ERR TSDB: timestamp is lower than the latest timestamp");
                }
                value = prev + if op == Tsdecrby { -value } else { value }
            } else if op == Tsdecrby {
                value = -value
            }
            let policy = if incr {
                Some(Policy::Last)
            } else {
                opts.on_duplicate
            };
            let mut s = existing.cloned().unwrap_or_default();
            if existing.is_none() {
                opts.apply(&mut s)
            }
            return self.put_sample(key, s, t, value, policy);
        }
        let s = existing.ok_or(MISSING)?;
        match op {
            Tsinfo => self.series_info(key, s, a.get(1)),
            Tsget => {
                if a.len() > 1 && !eq(&a[1], b"LATEST") {
                    return Err(SYNTAX);
                }
                let last = if a.len() > 1 {
                    self.latest(key, s)
                } else {
                    None
                }
                .or_else(|| s.samples.get_max().copied());
                Ok(last.map_or(Reply::Array(vec![]), |(t, v)| sample(t, v)))
            }
            Tsrange | Tsrevrange => {
                let query = range::Range::parse(a, 1)?;
                Ok(query.reply(self, key, s, op == Tsrevrange)?)
            }
            Tsdel => {
                let (lo, hi) = (bound(&a[1])?, bound(&a[2])?);
                if lo > hi {
                    return Ok(Reply::Int(0));
                }
                let mut s = s.clone();
                let ids: Vec<_> = s.samples.range(lo..=hi).map(|(&id, _)| id).collect();
                for id in &ids {
                    s.samples.remove(id);
                }
                if !ids.is_empty() {
                    self.compact_delete(key, &mut s, lo, hi);
                    self.put_series(key, s);
                }
                Ok(Reply::Int(ids.len() as i64))
            }
            _ => Err(ARITY),
        }
    }
}
