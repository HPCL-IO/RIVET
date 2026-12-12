use super::super::Members;
use super::{
    Db, Object, Op, Reply, Result, SYNTAX, SortedSet, WRONG, collection, compare, eq, integer,
    score,
};
use bytes::Bytes;
use std::collections::HashMap;

enum Source<'a> {
    Empty,
    Sorted(SortedSet),
    Set(&'a Members),
}

impl Source<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Sorted(z) => z.order.len(),
            Self::Set(s) => s.len(),
        }
    }
    fn items(&self) -> Box<dyn Iterator<Item = (Bytes, f64)> + '_> {
        match self {
            Self::Empty => Box::new(std::iter::empty()),
            Self::Sorted(z) => Box::new(z.scores.iter().map(|(m, s)| (m.clone(), *s))),
            Self::Set(s) => Box::new(s.iter().map(|m| (m, 1.0))),
        }
    }
    fn score(&self, member: &Bytes) -> Option<f64> {
        match self {
            Self::Empty => None,
            Self::Sorted(z) => z.scores.get(member).copied(),
            Self::Set(s) => s.contains(member).then_some(1.0),
        }
    }
}

enum Aggregate {
    Sum,
    Min,
    Max,
    Count,
}

impl Aggregate {
    fn weighted(&self, value: f64, weight: f64) -> f64 {
        if matches!(self, Self::Count) {
            weight
        } else {
            value * weight
        }
    }
    fn non_nan(value: f64) -> f64 {
        if value.is_nan() { 0.0 } else { value }
    }
    fn add(&self, accumulated: f64, next: f64) -> f64 {
        match self {
            Self::Count | Self::Sum => Self::non_nan(accumulated + next),
            Self::Min => accumulated.min(next),
            Self::Max => accumulated.max(next),
        }
    }
}

impl Db {
    pub(super) fn combine(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        let store = matches!(op, Zunionstore | Zinterstore | Zdiffstore);
        let diff = matches!(op, Zdiff | Zdiffstore);
        let union = matches!(op, Zunion | Zunionstore);
        let cardinality = op == Zintercard;
        let start = usize::from(store);
        let count = integer(&a[start])?;
        if count <= 0 {
            macro_rules! no_keys {
                ($command:literal) => {
                    concat!(
                        "ERR at least 1 input key is needed for '",
                        $command,
                        "' command"
                    )
                };
            }
            return Err(match op {
                Zunion => no_keys!("zunion"),
                Zinter => no_keys!("zinter"),
                Zdiff => no_keys!("zdiff"),
                Zunionstore => no_keys!("zunionstore"),
                Zinterstore => no_keys!("zinterstore"),
                Zdiffstore => no_keys!("zdiffstore"),
                Zintercard => no_keys!("zintercard"),
                _ => unreachable!(),
            });
        }
        let n = usize::try_from(count).map_err(|_| SYNTAX)?;
        let keys = a[start + 1..].get(..n).ok_or(SYNTAX)?;
        for key in keys {
            self.expire_key(key, now);
        }
        let mut inputs = keys
            .iter()
            .map(|key| {
                Ok((
                    match self.get(key) {
                        None => Source::Empty,
                        Some(Object::Set(s)) => Source::Set(s),
                        Some(Object::Sorted(z)) => Source::Sorted(z.expanded()),
                        _ => return Err(WRONG),
                    },
                    1.0,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut aggregate = Aggregate::Sum;
        let mut scores = false;
        let mut limit = 0;
        let mut options = a[start + 1 + n..].iter();
        while let Some(option) = options.next() {
            if !cardinality && !diff && eq(option, b"WEIGHTS") {
                for (_, weight) in &mut inputs {
                    *weight = score(options.next().ok_or(SYNTAX)?)
                        .map_err(|_| "ERR weight value is not a float")?;
                }
            } else if !cardinality && !diff && eq(option, b"AGGREGATE") {
                let kind = options.next().ok_or(SYNTAX)?;
                aggregate = if eq(kind, b"SUM") {
                    Aggregate::Sum
                } else if eq(kind, b"MIN") {
                    Aggregate::Min
                } else if eq(kind, b"MAX") {
                    Aggregate::Max
                } else if eq(kind, b"COUNT") {
                    Aggregate::Count
                } else {
                    return Err(SYNTAX);
                };
            } else if cardinality && eq(option, b"LIMIT") {
                limit = integer(options.next().ok_or(SYNTAX)?)
                    .ok()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or("ERR LIMIT can't be negative")?;
            } else if !store && !cardinality && eq(option, b"WITHSCORES") {
                scores = true;
            } else {
                return Err(SYNTAX);
            }
        }
        if !diff {
            inputs.sort_by_key(|(s, _)| s.len());
        }
        let mut rows = if union {
            let mut merged = HashMap::new();
            for (source, weight) in inputs {
                for (member, raw) in source.items() {
                    let value = Aggregate::non_nan(aggregate.weighted(raw, weight));
                    merged
                        .entry(member)
                        .and_modify(|s| *s = aggregate.add(*s, value))
                        .or_insert(value);
                }
            }
            merged.into_iter().collect::<Vec<_>>()
        } else {
            let mut rows = Vec::new();
            let mut count = 0;
            let (first, weight) = &inputs[0];
            'members: for (member, raw) in first.items() {
                let mut result = Aggregate::non_nan(aggregate.weighted(raw, *weight));
                for (other, weight) in &inputs[1..] {
                    match (other.score(&member), diff) {
                        (Some(_), true) | (None, false) => continue 'members,
                        (Some(value), false) => {
                            result = aggregate.add(result, aggregate.weighted(value, *weight))
                        }
                        (None, true) => {}
                    }
                }
                if cardinality {
                    count += 1;
                    if count == limit {
                        break;
                    }
                } else {
                    rows.push((member, result));
                }
            }
            if cardinality {
                return Ok(Reply::Int(count as i64));
            }
            rows
        };
        rows.sort_unstable_by(compare);
        if store {
            let len = rows.len();
            let z = SortedSet {
                scores: rows.iter().cloned().collect(),
                order: rows.into_iter().collect(),
            };
            self.store_sorted(&a[0], z, true);
            Ok(Reply::Int(len as i64))
        } else if scores {
            Ok(Reply::Scored(rows))
        } else {
            Ok(collection(rows.into_iter().map(|(m, _)| m)))
        }
    }
}
