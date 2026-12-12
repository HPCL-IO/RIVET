use super::{
    ARITY, Db, INTEGER, Object, Op, Reply, Result, SYNTAX, WRONG, collection, eq, integer, optional,
};
use bytes::Bytes;
use imbl::Vector;
use std::ops::Range;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub(in crate::server) enum End {
    Left,
    Right,
}

impl End {
    fn parse(value: &[u8]) -> Result<Self> {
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

pub(in crate::server) enum Take {
    Single(End),
    Multiple(End, usize),
    Move { target: Bytes, from: End, to: End },
}

pub(in crate::server) struct ListRequest<'a> {
    pub keys: &'a [Bytes],
    pub take: Take,
    pub deadline: Option<Instant>,
}

impl Take {
    pub(in crate::server) fn empty(&self) -> Reply {
        match self {
            Self::Move { .. } => Reply::Null,
            _ => Reply::NullArray,
        }
    }
}

pub(in crate::server) fn blocking(op: Op) -> bool {
    matches!(
        op,
        Op::Blpop | Op::Brpop | Op::Blmove | Op::Brpoplpush | Op::Blmpop
    )
}

fn deadline(raw: &[u8]) -> Result<Option<Instant>> {
    let seconds: f64 = std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|s: &f64| s.is_finite())
        .ok_or("ERR timeout is not a float or out of range")?;
    if seconds < 0.0 {
        return Err("ERR timeout is negative");
    }
    if seconds == 0.0 {
        return Ok(None);
    }
    let duration =
        Duration::try_from_secs_f64(seconds).map_err(|_| "ERR timeout is out of range")?;
    Instant::now()
        .checked_add(duration)
        .map(Some)
        .ok_or("ERR timeout is out of range")
}

pub(in crate::server) fn list_request(op: Op, a: &[Bytes]) -> Result<ListRequest<'_>> {
    use Op::*;
    if !super::super::arity(op, a.len()) {
        return Err(ARITY);
    }
    let (args, timeout) = match op {
        Blmpop => (&a[1..], deadline(&a[0])?),
        _ if blocking(op) => (&a[..a.len() - 1], deadline(&a[a.len() - 1])?),
        _ => (a, None),
    };
    let (keys, take) = match op {
        Blpop | Brpop => (
            args,
            Take::Single(if op == Blpop { End::Left } else { End::Right }),
        ),
        Lmove | Blmove | Rpoplpush | Brpoplpush => {
            let (from, to) = if args.len() == 4 {
                (End::parse(&args[2])?, End::parse(&args[3])?)
            } else {
                (End::Right, End::Left)
            };
            (
                &args[..1],
                Take::Move {
                    target: args[1].clone(),
                    from,
                    to,
                },
            )
        }
        Lmpop | Blmpop => {
            let n = usize::try_from(integer(&args[0])?)
                .ok()
                .filter(|n| *n > 0)
                .ok_or("ERR numkeys should be greater than 0")?;
            if n >= args.len() - 1 {
                return Err(SYNTAX);
            }
            let keys = &args[1..=n];
            let end = End::parse(&args[1 + n])?;
            let count = match &args[2 + n..] {
                [] => 1,
                [c, value] if eq(c, b"COUNT") => usize::try_from(integer(value)?)
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or("ERR COUNT should be greater than 0")?,
                _ => return Err(SYNTAX),
            };
            (keys, Take::Multiple(end, count))
        }
        _ => return Err(SYNTAX),
    };
    Ok(ListRequest {
        keys,
        take,
        deadline: timeout,
    })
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

    pub(in crate::server) fn take_list(
        &mut self,
        key: &Bytes,
        take: &Take,
        now: i64,
    ) -> Result<Option<Reply>> {
        self.expire_key(key, now);
        let mut list = self.list(key)?;
        if list.is_empty() {
            return Ok(None);
        }
        let reply = match take {
            Take::Single(end) => {
                Reply::Array(vec![Reply::Bulk(key.clone()), optional(end.pop(&mut list))])
            }
            Take::Multiple(end, count) => Reply::Array(vec![
                Reply::Bulk(key.clone()),
                pop_many(&mut list, *end, *count),
            ]),
            Take::Move { target, from, to } => {
                let value = from.pop(&mut list).unwrap();
                if target == key {
                    to.push(&mut list, value.clone());
                } else {
                    self.expire_key(target, now);
                    let mut dest = self.list(target)?;
                    to.push(&mut dest, value.clone());
                    self.store_list(key, list);
                    self.store_list(target, dest);
                    return Ok(Some(Reply::Bulk(value)));
                }
                Reply::Bulk(value)
            }
        };
        self.store_list(key, list);
        Ok(Some(reply))
    }

    pub(super) fn list_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        if blocking(op) || matches!(op, Lmpop | Lmove | Rpoplpush) {
            let request = list_request(op, a)?;
            for key in request.keys {
                if let Some(reply) = self.take_list(key, &request.take, now)? {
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
        self.store_list(key, list);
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
