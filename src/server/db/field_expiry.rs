use super::*;
use imbl::OrdSet;
use serde::{Deserializer, de::Error};

pub(super) const MAX_FIELD_TIME: i64 = (1_i64 << 46) - 1;

#[derive(Clone, Default, Serialize)]
pub(in crate::server) struct FieldHash {
    pub(super) values: HashFields,
    pub(super) deadlines: Fields<Bytes, i64>,
    #[serde(skip)]
    due: OrdSet<(i64, Bytes)>,
}

impl<'de> Deserialize<'de> for FieldHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let (values, deadlines) = <(HashFields, Fields<Bytes, i64>)>::deserialize(deserializer)?;
        let mut h = Self {
            values,
            ..Self::default()
        };
        for (field, at) in deadlines {
            if !(0..=MAX_FIELD_TIME).contains(&at) || !h.values.contains_key(&field) {
                return Err(D::Error::custom("invalid hash field expiration"));
            }
            h.set_expiry(&field, Some(at));
        }
        Ok(h)
    }
}

impl FieldHash {
    pub(super) fn all_expired(&self, now: i64) -> bool {
        self.deadlines.len() == self.values.len()
            && self.due.get_max().is_some_and(|(at, _)| *at <= now)
    }

    pub(super) fn omit_expired(&mut self, now: i64) {
        while let Some((_, key)) = self.due.get_min().filter(|(at, _)| *at <= now).cloned() {
            self.remove(&key);
        }
    }
    pub(super) fn restoring() -> Self {
        Self {
            values: HashFields::new(),
            ..Self::default()
        }
    }
    pub(in crate::server) fn memory(&self) -> u64 {
        self.values.memory()
            + self
                .deadlines
                .keys()
                .map(|k| 96 + k.len() as u64)
                .sum::<u64>()
    }
    pub(super) fn set_expiry(&mut self, field: &Bytes, at: Option<i64>) -> bool {
        if self.deadlines.get(field).copied() == at {
            return false;
        }
        if let Some(old) = self.deadlines.remove(field) {
            self.due.remove(&(old, field.clone()));
        }
        if let Some(at) = at {
            self.deadlines.insert(field.clone(), at);
            self.due.insert((at, field.clone()));
        }
        true
    }
    pub(super) fn remove(&mut self, field: &Bytes) -> Option<Bytes> {
        self.set_expiry(field, None);
        self.values.remove(field)
    }
}

impl Object {
    pub(super) fn first_field_deadline(&self) -> Option<i64> {
        match self {
            Self::HashWithExpiry(h) => h.due.get_min().map(|(at, _)| *at),
            _ => None,
        }
    }
}

fn field_time(value: &Bytes, seconds: bool, absolute: bool, now: i64) -> Result<i64> {
    let n = integer(value)?;
    if n < 0 {
        return Err("ERR invalid expire time, must be >= 0");
    }
    n.checked_mul(if seconds { 1000 } else { 1 })
        .and_then(|ms| ms.checked_add(if absolute { 0 } else { now }))
        .filter(|at| *at <= MAX_FIELD_TIME)
        .ok_or("ERR invalid expire time")
}

fn fields(args: &[Bytes], width: usize) -> Result<&[Bytes]> {
    let [flag, count, items @ ..] = args else {
        return Err(ARITY);
    };
    if !eq(flag, b"FIELDS") {
        return Err("ERR Mandatory argument FIELDS is missing");
    }
    let count = integer(count)
        .ok()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| *n > 0)
        .ok_or("ERR Number of fields must be a positive integer")?;
    if count.checked_mul(width) != Some(items.len()) {
        return Err("ERR The `numfields` parameter must match the number of arguments");
    }
    Ok(items)
}

#[derive(Clone, Copy)]
enum Expiration {
    Keep,
    Persist,
    At(i64),
}

impl Db {
    pub(in crate::server) fn subexpiries(&self) -> usize {
        self.field_due.len()
    }

    pub(super) fn field_hash(&self, key: &Bytes) -> Result<FieldHash> {
        match self.get(key) {
            None => Ok(FieldHash::default()),
            Some(Object::Hash(values)) => Ok(FieldHash {
                values: values.clone(),
                ..Default::default()
            }),
            Some(Object::HashWithExpiry(h)) => {
                let mut fields = (**h).clone();
                if let Some((_, now)) = self.expiry_pause {
                    fields.omit_expired(now);
                }
                Ok(fields)
            }
            _ => Err(WRONG),
        }
    }
    pub(super) fn store_hash(&mut self, key: &Bytes, mut h: FieldHash, fields: &[Bytes]) {
        if h.values.is_empty() {
            self.delete(key);
            return;
        }
        let value = if h.deadlines.is_empty() {
            h.values.sync_expiry(&h.deadlines);
            Object::Hash(h.values)
        } else {
            Object::HashWithExpiry(Box::new(h))
        };
        self.store_elements(key, value, self.deadlines.get(key).copied(), Some(fields));
    }
    pub(super) fn expire_fields(
        &mut self,
        key: &Bytes,
        now: i64,
        command: Option<(Op, &[Bytes], super::Semantics)>,
    ) {
        use Op::*;
        if let Some((op, args, rules)) = command {
            let named = match op {
                Hget | Hexists | Hstrlen | Hincrby | Hincrbyfloat => {
                    Some((&args[..args.len().min(1)], 1))
                }
                Hmget => Some((args, 1)),
                Hdel | Hlen | Exists | Touch | Del | Unlink | Hkeys | Hvals | Hgetall | Hscan
                    if matches!(rules, super::Semantics::Redis { .. }) =>
                {
                    return;
                }
                Hdel => Some((args, 1)),
                Hset | Hmset | Hsetnx => Some((args, 2)),
                Hexpire | Hpexpire | Hexpireat | Hpexpireat | Httl | Hpttl | Hexpiretime
                | Hpexpiretime | Hpersist | Hgetex | Hsetex | Hgetdel => return,
                _ => None,
            };
            if let Some((fields, width)) = named {
                self.expire_named_fields(key, now, fields, width);
                return;
            }
        }
        let Some(Object::HashWithExpiry(h)) = self.get(key) else {
            return;
        };
        if h.due.get_min().is_none_or(|(at, _)| *at > now) {
            return;
        }
        let mut h = (**h).clone();
        let mut expired = Vec::new();
        while let Some((at, field)) = h.due.get_min() {
            if *at > now {
                break;
            }
            let field = field.clone();
            h.remove(&field);
            expired.push(field);
        }
        self.store_expired_fields(key, h, &expired);
    }

    fn expire_named_fields(&mut self, key: &Bytes, now: i64, fields: &[Bytes], width: usize) {
        if self.defer_expiry(now) {
            return;
        }
        let Some(Object::HashWithExpiry(h)) = self.get(key) else {
            return;
        };
        if h.due.get_min().is_none_or(|(at, _)| *at > now) {
            return;
        }
        let mut h = (**h).clone();
        let mut expired = Vec::new();
        for field in fields.iter().step_by(width) {
            if h.deadlines.get(field).is_some_and(|at| *at <= now) {
                h.remove(field);
                expired.push(field.clone());
            }
        }
        if !expired.is_empty() {
            self.store_expired_fields(key, h, &expired);
        }
    }

    fn store_expired_fields(&mut self, key: &Bytes, h: FieldHash, expired: &[Bytes]) {
        self.expired_subkeys = self.expired_subkeys.saturating_add(expired.len() as u64);
        let before = self.notice_cause;
        self.notice_cause = super::super::notifications::Cause::FieldExpired;
        self.store_hash(key, h, expired);
        self.notice_cause = before;
    }
    pub(super) fn field_command(&mut self, op: Op, args: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        let (key, args) = args.split_first().ok_or(ARITY)?;
        if matches!(op, Hsetex | Hgetex | Hgetdel) {
            return self.field_values(op, key, args, now);
        }
        let set = matches!(op, Hexpire | Hpexpire | Hexpireat | Hpexpireat);
        let (at, condition, f) = if set {
            let (raw, mut args) = args.split_first().ok_or(SYNTAX)?;
            let at = field_time(
                raw,
                matches!(op, Hexpire | Hexpireat),
                matches!(op, Hexpireat | Hpexpireat),
                now,
            )?;
            let mut condition = None;
            if let Some((flag, tail)) = args.split_first()
                && let Some(mode) = [b"NX", b"XX", b"GT", b"LT"]
                    .into_iter()
                    .find(|w| eq(flag, *w))
            {
                condition = Some(mode);
                args = tail;
            }
            (at, condition, fields(args, 1)?)
        } else {
            (0, None, fields(args, 1)?)
        };
        self.expire_named_fields(key, now, f, 1);
        let mut h = self.field_hash(key)?;
        let mut changed = false;
        let mut out = Vec::with_capacity(f.len());
        for field in f {
            let previous = h.deadlines.get(field).copied();
            let status = if !h.values.contains_key(field) {
                -2
            } else if set {
                let allowed = match condition {
                    Some(b"NX") => previous.is_none(),
                    Some(b"XX") => previous.is_some(),
                    Some(b"GT") => previous.is_some_and(|prev| at > prev),
                    Some(b"LT") => previous.is_none_or(|prev| at < prev),
                    _ => true,
                };
                if !allowed {
                    0
                } else if at <= now {
                    h.remove(field);
                    self.expired_subkeys = self.expired_subkeys.saturating_add(1);
                    changed = true;
                    2
                } else {
                    changed |= h.set_expiry(field, Some(at));
                    1
                }
            } else if let Some(at) = previous {
                match op {
                    Hpersist => {
                        changed |= h.set_expiry(field, None);
                        1
                    }
                    Httl => (at - now + 999) / 1000,
                    Hpttl => at - now,
                    Hexpiretime => (at + 999) / 1000,
                    Hpexpiretime => at,
                    _ => return Err(SYNTAX),
                }
            } else {
                -1
            };
            out.push(Reply::Int(status));
        }
        if changed {
            let change = if set && at <= now {
                "hdel"
            } else if set {
                "hexpire"
            } else {
                "hpersist"
            };
            let previous = std::mem::replace(
                &mut self.notice_cause,
                super::super::notifications::Cause::HashFields {
                    write: false,
                    change: Some(change),
                },
            );
            self.store_hash(key, h, f);
            self.notice_cause = previous;
        }
        Ok(Reply::Array(out))
    }
    fn field_values(&mut self, op: Op, key: &Bytes, mut args: &[Bytes], now: i64) -> Result<Reply> {
        let writing = op == Op::Hsetex;
        let mut nx = None;
        let mut expiry = None;
        while let Some((flag, tail)) = args.split_first() {
            if eq(flag, b"FIELDS") {
                break;
            }
            if writing && (eq(flag, b"FNX") || eq(flag, b"FXX")) && nx.is_none() {
                nx = Some(eq(flag, b"FNX"));
                args = tail;
                continue;
            }
            if op == Op::Hgetdel {
                return Err("ERR Mandatory argument FIELDS is missing");
            }
            if expiry.is_some() {
                return Err(SYNTAX);
            }
            let (mode, rest) = if writing && eq(flag, b"KEEPTTL") {
                (Expiration::Keep, tail)
            } else if !writing && eq(flag, b"PERSIST") {
                (Expiration::Persist, tail)
            } else {
                let seconds = eq(flag, b"EX") || eq(flag, b"EXAT");
                if !seconds && !eq(flag, b"PX") && !eq(flag, b"PXAT") {
                    return Err(SYNTAX);
                }
                let (n, rest) = tail.split_first().ok_or(SYNTAX)?;
                (
                    Expiration::At(field_time(
                        n,
                        seconds,
                        eq(flag, b"EXAT") || eq(flag, b"PXAT"),
                        now,
                    )?),
                    rest,
                )
            };
            expiry = Some(mode);
            args = rest;
        }
        let width = if writing { 2 } else { 1 };
        let args = fields(args, width)?;
        self.expire_named_fields(key, now, args, width);
        let expiry = expiry.unwrap_or(if writing {
            Expiration::Persist
        } else {
            Expiration::Keep
        });
        let mut h = self.field_hash(key)?;
        if let Some(nx) = nx
            && args
                .chunks_exact(width)
                .any(|p| h.values.contains_key(&p[0]) == nx)
        {
            return Ok(Reply::Int(0));
        }
        if writing {
            h.values.hint(args.len() / width, self.collection_limits);
        }
        let mut out = Vec::new();
        let mut changed = false;
        for p in args.chunks_exact(width) {
            let f = &p[0];
            if writing {
                h.values
                    .insert_with(f.clone(), p[1].clone(), self.collection_limits);
                changed = true;
            } else {
                let old = h.values.get(f);
                out.push(optional(old.clone()));
                if old.is_none() {
                    continue;
                }
            }
            if op == Op::Hgetdel || matches!(expiry, Expiration::At(at) if at <= now) {
                if h.remove(f).is_some() {
                    changed = true;
                    if op != Op::Hgetdel {
                        self.expired_subkeys = self.expired_subkeys.saturating_add(1);
                    }
                }
            } else {
                match expiry {
                    Expiration::Persist => changed |= h.set_expiry(f, None),
                    Expiration::At(at) => changed |= h.set_expiry(f, Some(at)),
                    Expiration::Keep => {}
                }
            }
        }
        if changed {
            let change = match (op, expiry) {
                (Op::Hgetdel, _) => Some("hdel"),
                (_, Expiration::At(at)) => Some(if at <= now { "hdel" } else { "hexpire" }),
                (Op::Hgetex, Expiration::Persist) => Some("hpersist"),
                _ => None,
            };
            let previous = std::mem::replace(
                &mut self.notice_cause,
                super::super::notifications::Cause::HashFields {
                    write: writing,
                    change,
                },
            );
            self.store_hash(key, h, args);
            self.notice_cause = previous;
        }
        Ok(if writing {
            Reply::Int(1)
        } else {
            Reply::Array(out)
        })
    }
}
