use super::{ARITY, Db, Object, Op, Reply, Result, SYNTAX, WRONG, collection, eq, integer};
use bytes::Bytes;
use imbl::{HashMap, Vector};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::ops::Range;

mod combine;
mod number;
mod storage;
use number::score;
pub(super) use number::score as numeric_score;
pub(in crate::server) use storage::{Limits, StoredSet};
pub(super) mod random;
mod ranges;
#[cfg(test)]
mod tests;
type Row = (Bytes, f64);

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(try_from = "Vector<Row>", into = "Vector<Row>")]
pub(in crate::server) struct SortedSet {
    pub(super) order: Vector<Row>,
    pub(super) scores: HashMap<Bytes, f64>,
}

impl From<SortedSet> for Vector<Row> {
    fn from(set: SortedSet) -> Self {
        set.order
    }
}

impl TryFrom<Vector<Row>> for SortedSet {
    type Error = &'static str;
    fn try_from(order: Vector<Row>) -> Result<Self> {
        let mut scores = HashMap::new();
        let mut previous: Option<&Row> = None;
        for row in &order {
            if row.1.is_nan()
                || previous.is_some_and(|p| compare(p, row) != Ordering::Less)
                || scores.insert(row.0.clone(), row.1).is_some()
            {
                return Err("invalid sorted set in snapshot");
            }
            previous = Some(row);
        }
        Ok(Self { order, scores })
    }
}

fn compare(a: &Row, b: &Row) -> Ordering {
    a.1.partial_cmp(&b.1).unwrap().then_with(|| a.0.cmp(&b.0))
}

impl SortedSet {
    pub(super) fn reply(&self) -> Reply {
        Reply::Scored(self.order.iter().cloned().collect())
    }
    fn rank(&self, member: &Bytes, score: f64) -> usize {
        self.order
            .binary_search_by(|row| {
                row.1
                    .partial_cmp(&score)
                    .unwrap()
                    .then_with(|| row.0.cmp(member))
            })
            .unwrap()
    }
    pub(super) fn put(&mut self, member: Bytes, score: f64) {
        let old = self.scores.get(&member).copied();
        if old != Some(score) {
            self.put_changed(member, score, old);
        }
    }
    fn put_changed(&mut self, member: Bytes, score: f64, old: Option<f64>) {
        let row = (member, score);
        let len = self.order.len();
        let destination = if self
            .order
            .back()
            .is_none_or(|last| compare(last, &row).is_lt())
        {
            len
        } else if self
            .order
            .front()
            .is_some_and(|first| compare(first, &row).is_gt())
        {
            0
        } else {
            self.order
                .binary_search_by(|item| compare(item, &row))
                .unwrap_err()
        };
        self.scores.insert(row.0.clone(), score);
        if let Some(old) = old {
            let previous = self.rank(&row.0, old);
            let destination = destination - usize::from(previous < destination);
            if previous.abs_diff(destination) <= 32 {
                let mut focus = self.order.focus_mut();
                let mut carry = row;
                if previous < destination {
                    for i in (previous + 1..=destination).rev() {
                        std::mem::swap(&mut carry, focus.index_mut(i));
                    }
                } else {
                    for i in destination..previous {
                        std::mem::swap(&mut carry, focus.index_mut(i));
                    }
                }
                *focus.index_mut(previous) = carry;
                return;
            }
            self.order.remove(previous);
            self.order.insert(destination, row);
        } else {
            self.order.insert(destination, row);
        }
    }
    fn remove(&mut self, member: &Bytes) -> bool {
        let Some(score) = self.scores.remove(member) else {
            return false;
        };
        self.order.remove(self.rank(member, score));
        true
    }
    fn pop(&mut self, maximum: bool) -> Option<Row> {
        let row = if maximum {
            self.order.pop_back()?
        } else {
            self.order.pop_front()?
        };
        self.scores.remove(&row.0);
        Some(row)
    }
    fn slice(&self, range: Range<usize>, rev: bool) -> Vec<Row> {
        let rows = self.order.focus().narrow(range).into_iter().cloned();
        if rev {
            rows.rev().collect()
        } else {
            rows.collect()
        }
    }
}

impl Db {
    pub(super) fn sorted(&self, key: &Bytes) -> Result<SortedSet> {
        match self.get(key) {
            None => Ok(SortedSet::default()),
            Some(Object::Sorted(z)) => Ok(z.expanded()),
            _ => Err(WRONG),
        }
    }
    fn sorted_object(&self, key: &Bytes, set: SortedSet, replace: bool, force: bool) -> Object {
        let old = if replace { None } else { self.get(key) };
        let indexed = force || matches!(old,Some(Object::Sorted(old)) if old.is_indexed());
        let limits = if matches!(old, Some(Object::Sorted(_))) {
            Limits {
                entries: usize::MAX,
                value: usize::MAX,
            }
        } else {
            self.zset_limits
        };
        Object::Sorted(StoredSet::new(set, limits, indexed))
    }
    pub(super) fn store_sorted(&mut self, key: &Bytes, z: SortedSet, replace: bool) {
        if z.order.is_empty() {
            self.delete(key);
        } else if replace {
            self.store(key, self.sorted_object(key, z, true, false), None);
        } else {
            self.update(key, self.sorted_object(key, z, false, false));
        }
    }
    pub(super) fn take_sorted(
        &mut self,
        key: &Bytes,
        maximum: bool,
        count: Option<usize>,
    ) -> Result<Option<Reply>> {
        let mut z = self.sorted(key)?;
        if z.order.is_empty() {
            return Ok(None);
        }
        let reply = if let Some(count) = count {
            self.dirty_adjustment += count.min(z.order.len()) as i128 - 1;
            let rows = (0..count.min(z.order.len()))
                .map(|_| {
                    let (member, score) = z.pop(maximum).unwrap();
                    Reply::Array(vec![Reply::Bulk(member), Reply::Double(score)])
                })
                .collect();
            Reply::Array(vec![Reply::Bulk(key.clone()), Reply::Array(rows)])
        } else {
            let (member, score) = z.pop(maximum).unwrap();
            Reply::Array(vec![
                Reply::Bulk(key.clone()),
                Reply::Bulk(member),
                Reply::Double(score),
            ])
        };
        self.store_sorted(key, z, false);
        Ok(Some(reply))
    }
    pub(super) fn sorted_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        match op {
            Zunion | Zinter | Zdiff | Zunionstore | Zinterstore | Zdiffstore | Zintercard => {
                return self.combine(op, a, now);
            }
            Zrangestore => {
                self.expire_key(&a[1], now);
                let source = self.sorted(&a[1])?;
                let range = ranges::selection(op, &a[2..], &source)?;
                let order: Vector<_> = source
                    .order
                    .focus()
                    .narrow(range.span)
                    .into_iter()
                    .cloned()
                    .collect();
                let result = SortedSet {
                    scores: order.iter().cloned().collect(),
                    order,
                };
                let len = result.order.len();
                self.store_sorted(&a[0], result, true);
                return Ok(Reply::Int(len as i64));
            }
            _ => {}
        }
        let key = &a[0];
        if matches!(op, Zcard | Zscore | Zmscore) {
            let set = match self.get(key) {
                Some(Object::Sorted(set)) => Some(set),
                None => None,
                _ => return Err(WRONG),
            };
            let score = |m: &Bytes| {
                set.and_then(|z| z.score(m))
                    .map(Reply::Double)
                    .unwrap_or(Reply::Null)
            };
            return Ok(match op {
                Zcard => Reply::Int(set.map_or(0, StoredSet::len) as i64),
                Zscore => score(&a[1]),
                _ => Reply::Array(a[1..].iter().map(score).collect()),
            });
        }
        if matches!(op, Zpopmin | Zpopmax) {
            let invalid = "ERR value is out of range, must be positive";
            let requested = a
                .get(1)
                .map(|v| {
                    integer(v)
                        .ok()
                        .and_then(|v| usize::try_from(v).ok())
                        .ok_or(invalid)
                })
                .transpose()?
                .unwrap_or(1);
            let mut z = self.sorted(key)?;
            let count = requested.min(z.order.len());
            let reply = {
                if count == 0 {
                    return Ok(Reply::Array(vec![]));
                }
                let rows: Vec<_> = (0..count).map(|_| z.pop(op == Zpopmax).unwrap()).collect();
                if a.len() == 2 {
                    Reply::Scored(rows)
                } else {
                    let (member, score) = rows.into_iter().next().unwrap();
                    Reply::Array(vec![Reply::Bulk(member), Reply::Double(score)])
                }
            };
            self.store_sorted(key, z, false);
            self.dirty_adjustment += count as i128 - 1;
            return Ok(reply);
        }
        if op == Zrandmember {
            return random::sample(self, key, &a[1..]);
        }
        let mut z = self.sorted(key)?;
        let result = match op {
            Zadd | Zincrby => return self.zadd(op, a, z),
            Zscan => {
                let pattern = super::scan_options(&a[1..])?;
                return Ok(super::scan_result(
                    z.order
                        .iter()
                        .filter(|(m, _)| super::redis_glob(pattern, m))
                        .flat_map(|(m, s)| [m.clone(), crate::protocol::double_text(*s).into()]),
                ));
            }
            Zrank | Zrevrank => {
                if a.len() == 3 && !eq(&a[2], b"WITHSCORE") {
                    return Err(SYNTAX);
                }
                let Some(score) = z.scores.get(&a[1]) else {
                    return Ok(if a.len() == 3 {
                        Reply::NullArray
                    } else {
                        Reply::Null
                    });
                };
                let rank = z.rank(&a[1], *score);
                let rank = Reply::Int(if op == Zrank {
                    rank
                } else {
                    z.order.len() - 1 - rank
                } as i64);
                return Ok(if a.len() == 3 {
                    Reply::Array(vec![rank, Reply::Double(*score)])
                } else {
                    rank
                });
            }
            Zrem => {
                let removed = a[1..].iter().filter(|m| z.remove(m)).count();
                if removed == 0 {
                    return Ok(Reply::Int(0));
                }
                Reply::Int(removed as i64)
            }
            _ => {
                let range = ranges::selection(op, &a[1..], &z)?;
                let len = range.span.len();
                if matches!(op, Zcount | Zlexcount) {
                    return Ok(Reply::Int(len as i64));
                }
                if matches!(op, Zremrangebyrank | Zremrangebylex | Zremrangebyscore) {
                    if len == 0 {
                        return Ok(Reply::Int(0));
                    }
                    for (member, _) in z.order.slice(range.span) {
                        z.scores.remove(&member);
                    }
                    Reply::Int(len as i64)
                } else {
                    let rows = z.slice(range.span, range.rev);
                    return Ok(if range.scores {
                        Reply::Scored(rows)
                    } else {
                        collection(rows.into_iter().map(|r| r.0))
                    });
                }
            }
        };
        if let Reply::Int(removed) = &result {
            self.dirty_adjustment += i128::from(*removed) - 1;
        }
        self.store_sorted(key, z, false);
        Ok(result)
    }

    fn zadd(&mut self, op: Op, a: &[Bytes], mut z: SortedSet) -> Result<Reply> {
        let (mut nx, mut xx, mut gt, mut lt, mut changed) = (false, false, false, false, false);
        let mut increment = op == Op::Zincrby;
        let mut i = 1;
        if op == Op::Zadd {
            while i < a.len() {
                let opt = &a[i];
                if eq(opt, b"NX") {
                    nx = true;
                } else if eq(opt, b"XX") {
                    xx = true;
                } else if eq(opt, b"GT") {
                    gt = true;
                } else if eq(opt, b"LT") {
                    lt = true;
                } else if eq(opt, b"CH") {
                    changed = true;
                } else if eq(opt, b"INCR") {
                    increment = true;
                } else {
                    break;
                }
                i += 1;
            }
        }
        if i == a.len() || !(a.len() - i).is_multiple_of(2) {
            return Err(SYNTAX);
        }
        if nx && xx {
            return Err("ERR XX and NX options at the same time are not compatible");
        }
        if (nx && (gt || lt)) || gt && lt {
            return Err("ERR GT, LT, and/or NX options at the same time are not compatible");
        }
        if increment && a.len() - i != 2 {
            return Err("ERR INCR option supports a single increment-element pair");
        }
        let pairs = (a.len() - i) / 2;
        let rebuild = pairs >= 32 && pairs >= z.order.len().div_ceil(4);
        let mut promote = pairs > self.zset_limits.entries;
        let mut additions = 0;
        let mut changes = 0;
        let mut value = None;
        for pair in a[i..].chunks_exact(2) {
            let mut next = score(&pair[0])?;
            let member = &pair[1];
            let old = z.scores.get(member).copied();
            if nx && old.is_some() || xx && old.is_none() {
                continue;
            }
            if increment {
                next += old.unwrap_or(0.0);
                if next.is_nan() {
                    return Err("ERR resulting score is not a number (NaN)");
                }
            }
            if old.is_some_and(|n| (gt && next <= n) || (lt && next >= n)) {
                continue;
            }
            value = Some(next);
            if old != value {
                changes += 1;
                if old.is_none()
                    && (z.scores.len() >= self.zset_limits.entries
                        || member.len() > self.zset_limits.value)
                {
                    promote = true;
                }
                additions += i64::from(old.is_none());
                if rebuild {
                    z.scores.insert(member.clone(), next);
                } else {
                    z.put_changed(member.clone(), next, old);
                }
            }
        }
        if changes > 0 {
            if rebuild {
                let mut rows: Vec<_> = z
                    .scores
                    .iter()
                    .map(|(member, score)| (member.clone(), *score))
                    .collect();
                rows.sort_unstable_by(compare);
                z.order = rows.into_iter().collect();
            }
            self.dirty_adjustment += i128::from(changes) - 1;
            self.store_elements(
                &a[0],
                self.sorted_object(&a[0], z, false, promote),
                self.deadlines.get(&a[0]).copied(),
                Some(&a[i..]),
            );
        } else if promote
            && matches!(self.get(&a[0]), Some(Object::Sorted(old)) if !old.is_indexed())
        {
            let object = self.sorted_object(&a[0], z, false, true);
            self.replace_encoding(&a[0], object);
        }
        Ok(if increment {
            value.map(Reply::Double).unwrap_or(Reply::Null)
        } else {
            Reply::Int(if changed { changes } else { additions })
        })
    }
}
