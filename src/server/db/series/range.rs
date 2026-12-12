use super::*;
#[derive(Default)]
pub(super) struct Range {
    pub lo: i64,
    pub hi: i64,
    pub count: Option<usize>,
    times: Option<OrdSet<i64>>,
    values: Option<(f64, f64)>,
    pub latest: bool,
    agg: Option<(Aggregation, i64)>,
    align: i64,
    stamp: i8,
    empty: bool,
}
impl Range {
    pub fn parse(a: &[Bytes], start: usize) -> Result<Self> {
        let lo = bound(&a[start])?;
        let hi = bound(&a[start + 1])?;
        let open_left = a[start] == b"-".as_slice();
        let open_right = a[start + 1] == b"+".as_slice();
        let mut q = Self {
            lo,
            hi,
            ..Default::default()
        };
        let mut a = &a[start + 2..];
        let mut aligned = false;
        while let Some((flag, rest)) = a.split_first() {
            a = rest;
            if eq(flag, b"LATEST") {
                q.latest = true;
                continue;
            }
            if eq(flag, b"EMPTY") {
                q.empty = true;
                continue;
            }
            let (raw, rest) = a.split_first().ok_or(SYNTAX)?;
            a = rest;
            if eq(flag, b"COUNT") {
                let n = natural(raw)?;
                if n == 0 {
                    return Err(SYNTAX);
                }
                q.count = Some(n as usize)
            } else if eq(flag, b"ALIGN") {
                aligned = true;
                q.align = match raw.as_ref() {
                    b"start" | b"START" | b"-" => {
                        if open_left {
                            return Err(SYNTAX);
                        }
                        lo
                    }
                    b"end" | b"END" | b"+" => {
                        if open_right {
                            return Err(SYNTAX);
                        }
                        hi
                    }
                    _ => natural(raw)?,
                }
            } else if eq(flag, b"AGGREGATION") {
                let (width, rest) = a.split_first().ok_or(SYNTAX)?;
                let width = natural(width)?;
                if width == 0 {
                    return Err(SYNTAX);
                }
                q.agg = Some((Aggregation::parse(raw)?, width));
                a = rest
            } else if eq(flag, b"BUCKETTIMESTAMP") {
                q.stamp = if raw == b"-".as_slice() || eq(raw, b"start") {
                    0
                } else if raw == b"+".as_slice() || eq(raw, b"end") {
                    2
                } else if raw == b"~".as_slice() || eq(raw, b"mid") {
                    1
                } else {
                    return Err(SYNTAX);
                };
            } else if eq(flag, b"FILTER_BY_VALUE") {
                let (upper, rest) = a.split_first().ok_or(SYNTAX)?;
                q.values = Some((number(raw)?, number(upper)?));
                a = rest
            } else if eq(flag, b"FILTER_BY_TS") {
                let mut times = OrdSet::new();
                times.insert(natural(raw)?);
                while let Some((n, rest)) = a.split_first()
                    && let Ok(t) = natural(n)
                {
                    times.insert(t);
                    a = rest
                }
                q.times = Some(times);
            } else {
                return Err(SYNTAX);
            }
        }
        if q.agg.is_none() && (aligned || q.empty || q.stamp != 0) {
            return Err(SYNTAX);
        }
        Ok(q)
    }
    pub fn agg_name(&self) -> Option<&'static str> {
        self.agg.map(|(a, _)| a.name())
    }
    pub fn rows(&self, db: &Db, key: &Bytes, s: &Series, rev: bool) -> Result<Vec<(i64, f64)>> {
        if self.lo > self.hi {
            return Ok(Vec::new());
        }
        let mut data = s.samples.clone();
        if self.latest
            && let Some((t, v)) = db.latest(key, s)
        {
            data.insert(t, v);
        }
        let selected = data
            .range(self.lo..=self.hi)
            .filter(|(t, v)| {
                self.times.as_ref().is_none_or(|times| times.contains(t))
                    && self.values.is_none_or(|(lo, hi)| **v >= lo && **v <= hi)
            })
            .map(|(&t, &v)| (t, v));
        let mut result = if let Some((agg, width)) = self.agg {
            let mut grouped = std::collections::BTreeMap::<i64, Vec<(i64, f64)>>::new();
            for row in selected {
                grouped
                    .entry(aggregate::bucket(row.0, width, self.align))
                    .or_default()
                    .push(row)
            }
            let mut out = Vec::new();
            let mut previous: Option<(i64, f64)> = None;
            let stamp = |start: i64| {
                start.saturating_add(match self.stamp {
                    1 => width / 2,
                    2 => width,
                    _ => 0,
                })
            };
            for (start, points) in grouped {
                if self.empty
                    && let Some((before, last)) = previous
                {
                    let mut t = before.saturating_add(width);
                    while t < start {
                        if out.len() >= 1_000_000 {
                            return Err("ERR too many empty buckets");
                        }
                        out.push((stamp(t), agg.empty(last)));
                        t = t.saturating_add(width);
                    }
                }
                let value = if agg == Aggregation::Twa {
                    aggregate::weighted(&data, start, start.saturating_add(width), &points)
                } else {
                    agg.calc(&points)
                };
                if let Some(v) = value {
                    out.push((stamp(start), v));
                    previous = Some((start, v))
                }
            }
            out
        } else if rev {
            selected
                .rev()
                .take(self.count.unwrap_or(usize::MAX))
                .collect()
        } else {
            return Ok(selected.take(self.count.unwrap_or(usize::MAX)).collect());
        };
        if rev && self.agg.is_some() {
            result.reverse()
        }
        if let Some(n) = self.count {
            result.truncate(n)
        }
        Ok(result)
    }
    pub fn reply(&self, db: &Db, key: &Bytes, s: &Series, rev: bool) -> Result<Reply> {
        Ok(Reply::Array(
            self.rows(db, key, s, rev)?
                .into_iter()
                .map(|(t, v)| sample(t, v))
                .collect(),
        ))
    }
}
