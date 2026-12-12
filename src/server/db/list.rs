use super::pop::{Take, blocking, request};
use super::{
    ARITY, Db, INTEGER, Object, Op, Reply, Result, SYNTAX, WRONG, collection, eq, integer, optional,
};
use bytes::Bytes;
use imbl::Vector;
use std::ops::Range;

#[derive(Clone, Copy)]
pub(in crate::server) enum End {
    Left,
    Right,
}

impl End {
    pub(super) fn parse(value: &[u8]) -> Result<Self> {
        if eq(value, b"LEFT") {
            Ok(Self::Left)
        } else if eq(value, b"RIGHT") {
            Ok(Self::Right)
        } else {
            Err(SYNTAX)
        }
    }

    fn pop(self, list: &mut Vector<Bytes>) -> Option<Bytes> {
        match self {
            Self::Left => list.pop_front(),
            Self::Right => list.pop_back(),
        }
    }

    fn push(self, list: &mut Vector<Bytes>, value: Bytes) {
        match self {
            Self::Left => list.push_front(value),
            Self::Right => list.push_back(value),
        }
    }
}

fn index(value: i64, len: usize) -> i64 {
    if value < 0 { len as i64 + value } else { value }
}

pub(super) fn range(start: i64, stop: i64, len: usize) -> Range<usize> {
    let start = index(start, len).clamp(0, len as i64) as usize;
    let end = index(stop, len)
        .saturating_add(1)
        .clamp(start as i64, len as i64) as usize;
    start..end
}

fn pop_many(list: &mut Vector<Bytes>, end: End, count: usize) -> Reply {
    collection((0..count.min(list.len())).map(|_| end.pop(list).unwrap()))
}

impl Db {
    fn list(&self, key: &Bytes) -> Result<Vector<Bytes>> {
        match self.get(key) {
            Some(Object::List(list)) => Ok(list.clone()),
            None => Ok(Vector::new()),
            _ => Err(WRONG),
        }
    }

    fn store_list(&mut self, key: &Bytes, list: Vector<Bytes>) {
        if list.is_empty() {
            self.delete(key);
        } else {
            self.update(key, Object::List(list));
        }
    }

    pub(in crate::server) fn take_ready(
        &mut self,
        key: &Bytes,
        take: &Take,
        now: i64,
    ) -> Result<Option<Reply>> {
        self.expire_key(key, now);
        if let Take::Sorted { maximum, count } = take {
            return self.take_sorted(key, *maximum, *count);
        }
        let mut list = self.list(key)?;
        if list.is_empty() {
            return Ok(None);
        }
        let prior = self.notice_cause;
        let pop = |end: &End| {
            super::super::notifications::Cause::Command(if matches!(end, End::Left) {
                Op::Lpop
            } else {
                Op::Rpop
            })
        };
        let push = |end: &End| {
            super::super::notifications::Cause::Command(if matches!(end, End::Left) {
                Op::Lpush
            } else {
                Op::Rpush
            })
        };
        let reply = match take {
            Take::Sorted { .. } | Take::Streams(_) => unreachable!(),
            Take::Single(end) => {
                self.notice_cause = pop(end);
                Reply::Array(vec![Reply::Bulk(key.clone()), optional(end.pop(&mut list))])
            }
            Take::Multiple(end, count) => {
                self.notice_cause = pop(end);
                Reply::Array(vec![
                    Reply::Bulk(key.clone()),
                    pop_many(&mut list, *end, *count),
                ])
            }
            Take::Move { target, from, to } => {
                let value = from.pop(&mut list).unwrap();
                if target == key {
                    to.push(&mut list, value.clone());
                    self.notice_cause = pop(from);
                } else {
                    self.expire_key(target, now);
                    let mut dest = self.list(target)?;
                    to.push(&mut dest, value.clone());
                    self.notice_cause = push(to);
                    self.store_list(target, dest);
                    self.notice_cause = pop(from);
                    self.store_list(key, list);
                    self.notice_cause = prior;
                    return Ok(Some(Reply::Bulk(value)));
                }
                Reply::Bulk(value)
            }
        };
        self.store_list(key, list);
        self.notice_cause = prior;
        Ok(Some(reply))
    }

    pub(super) fn list_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        if blocking(op) || matches!(op, Lmpop | Lmove | Rpoplpush | Zmpop) {
            let request = request(op, a)?;
            for key in request.keys {
                if let Some(reply) = self.take_ready(key, &request.take, now)? {
                    return Ok(reply);
                }
            }
            return Ok(request.take.empty());
        }
        let key = &a[0];
        let mut list = self.list(key)?;
        let len = list.len();
        let result = match op {
            Llen => return Ok(Reply::Int(len as i64)),
            Lpush | Rpush | Lpushx | Rpushx => {
                if len == 0 && matches!(op, Lpushx | Rpushx) {
                    return Ok(Reply::Int(0));
                }
                let end = if matches!(op, Lpush | Lpushx) {
                    End::Left
                } else {
                    End::Right
                };
                for val in &a[1..] {
                    end.push(&mut list, val.clone());
                }
                Reply::Int(list.len() as i64)
            }
            Lpop | Rpop => {
                let end = if op == Lpop { End::Left } else { End::Right };
                if let Some(count) = a.get(1) {
                    let count = usize::try_from(integer(count)?)
                        .map_err(|_| "ERR value is out of range, must be positive")?;
                    if list.is_empty() {
                        return Ok(Reply::NullArray);
                    }
                    if count == 0 {
                        return Ok(Reply::Array(vec![]));
                    }
                    pop_many(&mut list, end, count)
                } else {
                    optional(end.pop(&mut list))
                }
            }
            Lrange | Ltrim => {
                let range = range(integer(&a[1])?, integer(&a[2])?, len);
                if op == Lrange {
                    return Ok(collection(
                        list.iter().skip(range.start).take(range.len()).cloned(),
                    ));
                }
                list = list.slice(range);
                Reply::ok()
            }
            Lindex | Lset => {
                let i = index(integer(&a[1])?, len);
                if op == Lindex {
                    return Ok(optional(list.get(i as usize).cloned()));
                }
                if len == 0 {
                    return Err("ERR no such key");
                }
                *list.get_mut(i as usize).ok_or("ERR index out of range")? = a[2].clone();
                Reply::ok()
            }
            Linsert => {
                let after = if eq(&a[1], b"AFTER") {
                    true
                } else if eq(&a[1], b"BEFORE") {
                    false
                } else {
                    return Err(SYNTAX);
                };
                if len == 0 {
                    return Ok(Reply::Int(0));
                }
                let Some(i) = list.iter().position(|v| v == &a[2]) else {
                    return Ok(Reply::Int(-1));
                };
                list.insert(i + usize::from(after), a[3].clone());
                Reply::Int(list.len() as i64)
            }
            Lrem => {
                let count = integer(&a[1])?;
                let mut skip = if count < 0 {
                    (list.iter().filter(|v| *v == &a[2]).count() as u64)
                        .saturating_sub(count.unsigned_abs())
                } else {
                    0
                };
                let mut remaining = if count == 0 {
                    u64::MAX
                } else {
                    count.unsigned_abs()
                };
                list.retain(|v| {
                    if v != &a[2] || remaining == 0 {
                        return true;
                    }
                    if skip > 0 {
                        skip -= 1;
                        return true;
                    }
                    remaining -= 1;
                    false
                });
                if list.len() == len {
                    return Ok(Reply::Int(0));
                }
                Reply::Int((len - list.len()) as i64)
            }
            Lpos => return positions(&list, &a[1..]),
            _ => return Err(ARITY),
        };
        if matches!(op, Rpush | Rpushx | Rpop | Lset) && !list.is_empty() {
            let positions = if op == Lset {
                let i = index(integer(&a[1])?, len) as usize;
                i..i + 1
            } else {
                len.min(list.len())..len.max(list.len())
            };
            let fields: Vec<_> = positions.map(|i| Bytes::from(i.to_string())).collect();
            self.store_elements(
                key,
                Object::List(list),
                self.deadlines.get(key).copied(),
                Some(&fields),
            );
        } else {
            self.store_list(key, list);
        }
        Ok(result)
    }
}

fn positions(list: &Vector<Bytes>, a: &[Bytes]) -> Result<Reply> {
    let mut rank = 1i64;
    let mut count = None;
    let mut maxlen = 0usize;
    let opts = a[1..].chunks_exact(2);
    if !opts.remainder().is_empty() {
        return Err(SYNTAX);
    }
    for opt in opts {
        let n = integer(&opt[1])?;
        if eq(&opt[0], b"RANK") && n != 0 {
            rank = n;
        } else if eq(&opt[0], b"COUNT") {
            count = Some(usize::try_from(n).map_err(|_| INTEGER)?);
        } else if eq(&opt[0], b"MAXLEN") {
            maxlen = usize::try_from(n).map_err(|_| INTEGER)?;
        } else {
            return Err(SYNTAX);
        }
    }
    let mut matches = Vec::new();
    let mut skip = rank.unsigned_abs() - 1;
    for offset in 0..if maxlen == 0 {
        list.len()
    } else {
        maxlen.min(list.len())
    } {
        let i = if rank < 0 {
            list.len() - offset - 1
        } else {
            offset
        };
        if list[i] != a[0] {
            continue;
        }
        if skip > 0 {
            skip -= 1;
            continue;
        }
        if count.is_none() {
            return Ok(Reply::Int(i as i64));
        }
        matches.push(Reply::Int(i as i64));
        if count == Some(matches.len()) {
            break;
        }
    }
    Ok(if count.is_some() {
        Reply::Array(matches)
    } else {
        Reply::Null
    })
}
