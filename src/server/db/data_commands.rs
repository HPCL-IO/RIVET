use super::{
    ARITY, Db, Members, Object, Op, Reply, Result, SYNTAX, WRONG, bitmap::byte_range, eq, integer,
    string,
};
use bytes::Bytes;

pub(in crate::server) fn copy_options(a: &[Bytes]) -> Result<(Option<usize>, bool)> {
    let mut options = a.iter();
    let (mut db, mut replace) = (None, false);
    while let Some(opt) = options.next() {
        if eq(opt, b"REPLACE") {
            replace = true;
        } else if eq(opt, b"DB") {
            db = Some(
                usize::try_from(integer(options.next().ok_or(SYNTAX)?)?)
                    .ok()
                    .filter(|v| *v < 16)
                    .ok_or("ERR DB index is out of range")?,
            );
        } else {
            return Err(SYNTAX);
        }
    }
    Ok((db, replace))
}

use super::decimal::add_float;

impl Db {
    pub(in crate::server) fn remove_moved(&mut self, key: &Bytes) {
        self.detach_series(key, None);
        self.delete(key);
    }
    pub(in crate::server) fn copy_value(
        &mut self,
        key: &Bytes,
        now: i64,
    ) -> Option<(Object, Option<i64>)> {
        self.expire_key(key, now);
        Some((self.get(key)?.clone(), self.deadlines.get(key).copied()))
    }

    pub(in crate::server) fn paste_value(
        &mut self,
        key: &Bytes,
        value: (Object, Option<i64>),
        replace: bool,
        now: i64,
    ) -> Reply {
        self.expire_key(key, now);
        if !replace && self.get(key).is_some() {
            return Reply::Int(0);
        }
        self.detach_series(key, None);
        self.store(key, value.0, value.1);
        Reply::Int(1)
    }

    pub(super) fn members(&mut self, key: &Bytes, now: i64) -> Result<Members> {
        self.expire_key(key, now);
        match self.get(key) {
            None => Ok(Members::new()),
            Some(Object::Set(set)) => Ok(set.clone()),
            _ => Err(WRONG),
        }
    }

    fn set_algebra(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        let store = matches!(op, Sunionstore | Sdiffstore | Sinterstore);
        let (keys, limit) = if op == Sintercard {
            let n = integer(&a[0])
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or("ERR numkeys should be greater than 0")?;
            if n >= a.len() {
                return Err("ERR Number of keys can't be greater than number of args");
            }
            let limit = match &a[n + 1..] {
                [] => 0,
                [opt, v] if eq(opt, b"LIMIT") => integer(v)
                    .ok()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or("ERR LIMIT can't be negative")?,
                _ => return Err(SYNTAX),
            };
            (&a[1..=n], limit)
        } else {
            (&a[usize::from(store)..], 0)
        };
        let mut sets = keys
            .iter()
            .map(|k| self.members(k, now))
            .collect::<Result<Vec<_>>>()?;
        if matches!(op, Sinter | Sinterstore | Sintercard) {
            sets.sort_unstable_by_key(|s| s.len());
        }
        let mut sets = sets.into_iter();
        let mut result = sets.next().ok_or(ARITY)?;
        for set in sets {
            match op {
                Sunion | Sunionstore => result = result.union(set, self.collection_limits),
                Sdiff | Sdiffstore => result.retain(|v| !set.contains(v)),
                _ => result.retain(|v| set.contains(v)),
            }
        }
        let len = result.len();
        if op == Sintercard {
            return Ok(Reply::Int(
                if limit == 0 { len } else { limit.min(len) } as i64
            ));
        }
        if store {
            if result.is_empty() {
                self.delete(&a[0]);
            } else {
                self.store(
                    &a[0],
                    Object::Set(result.compact_result(self.collection_limits)),
                    None,
                );
            }
            Ok(Reply::Int(len as i64))
        } else {
            Ok(Object::Set(result).reply())
        }
    }

    pub(super) fn data_command(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
        limit: usize,
    ) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let key = &a[0];
        match op {
            Getrange | Substr => {
                let val = string(self.get(key))?.unwrap_or_default();
                let span = byte_range(integer(&a[1])?, integer(&a[2])?, val.len(), true);
                Ok(Reply::Bulk(val.slice(span)))
            }
            Setrange => {
                let offset =
                    usize::try_from(integer(&a[1])?).map_err(|_| "ERR offset is out of range")?;
                let val = string(self.get(key))?.unwrap_or_default();
                if a[2].is_empty() {
                    return Ok(Reply::Int(val.len() as i64));
                }
                let end = offset
                    .checked_add(a[2].len())
                    .filter(|n| *n <= limit)
                    .ok_or("ERR string exceeds maximum allowed size")?;
                let mut value = val.to_vec();
                value.resize(value.len().max(end), 0);
                value[offset..end].copy_from_slice(&a[2]);
                let len = value.len();
                self.update(
                    key,
                    Object::String(crate::server::tier::Blob::Raw(value.into())),
                );
                Ok(Reply::Int(len as i64))
            }
            Incrbyfloat => {
                let new = add_float(string(self.get(key))?.as_ref(), &a[1])?;
                self.update(key, Object::string(new.clone()));
                Ok(Reply::Bulk(new))
            }
            Hincrbyfloat | Hstrlen => {
                let mut h = self.field_hash(key)?;
                if op == Hstrlen {
                    return Ok(Reply::Int(h.values.get(&a[1]).map_or(0, |v| v.len()) as i64));
                }
                let new = add_float(h.values.get(&a[1]).as_ref(), &a[2]).map_err(|err| {
                    if err == "ERR increment would produce NaN or Infinity" {
                        "ERR value is NaN or Infinity"
                    } else {
                        err
                    }
                })?;
                h.values
                    .insert_with(a[1].clone(), new.clone(), self.collection_limits);
                self.store_hash(key, h, &a[1..2]);
                Ok(Reply::Bulk(new))
            }
            Rename | Renamenx | Copy => {
                let (db, replace) = if op == Copy {
                    copy_options(&a[2..])?
                } else {
                    (None, op == Rename)
                };
                if db.is_some() {
                    return Err("ERR cross-database COPY unavailable in this context");
                }
                if key == &a[1] && op == Copy {
                    return Err("ERR source and destination objects are the same");
                }
                let Some(mut value) = self.copy_value(key, now) else {
                    return if op == Copy {
                        Ok(Reply::Int(0))
                    } else {
                        Err("ERR no such key")
                    };
                };
                if key == &a[1] {
                    return Ok(if op == Rename {
                        Reply::ok()
                    } else {
                        Reply::Int(0)
                    });
                }
                if op == Copy
                    && let Object::Series(s) = &mut value.0
                {
                    s.drop_links();
                }
                let pasted = self.paste_value(&a[1], value, replace, now);
                if op != Copy && pasted == Reply::Int(1) {
                    self.detach_series(key, Some(&a[1]));
                    self.delete(key);
                }
                Ok(if op == Rename { Reply::ok() } else { pasted })
            }
            Smismember => {
                let s = self.members(key, now)?;
                Ok(Reply::Array(
                    a[1..]
                        .iter()
                        .map(|m| Reply::Int(i64::from(s.contains(m))))
                        .collect(),
                ))
            }
            Smove => {
                let mut src = self.members(key, now)?;
                let mut dst = self.members(&a[1], now)?;
                if !src.contains(&a[2]) {
                    return Ok(Reply::Int(0));
                }
                if key != &a[1] {
                    src.remove(&a[2]);
                    if src.is_empty() {
                        self.delete(key);
                    } else {
                        self.update(key, Object::Set(src));
                    }
                    if dst
                        .insert_with(a[2].clone(), self.collection_limits)
                        .is_none()
                    {
                        self.update(&a[1], Object::Set(dst));
                    }
                }
                Ok(Reply::Int(1))
            }
            Lcs => {
                self.expire_key(&a[1], now);
                super::lcs::run(
                    string(self.get(key))?.unwrap_or_default(),
                    string(self.get(&a[1]))?.unwrap_or_default(),
                    &a[2..],
                )
            }
            _ => self.set_algebra(op, a, now),
        }
    }
}
