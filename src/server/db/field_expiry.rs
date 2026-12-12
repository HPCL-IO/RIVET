use super::*;
use imbl::OrdSet;
use serde::{Deserializer, de::Error};

const MAX_FIELD_TIME: i64 = (1_i64 << 46) - 1;

#[derive(Clone, Default, Serialize)]
pub(in crate::server) struct FieldHash {
    pub(super) values: Fields<Bytes, Bytes>,
    pub(super) deadlines: Fields<Bytes, i64>,
    #[serde(skip)]
    due: OrdSet<(i64, Bytes)>,
}

impl<'de> Deserialize<'de> for FieldHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let (values, deadlines) =
            <(Fields<Bytes, Bytes>, Fields<Bytes, i64>)>::deserialize(deserializer)?;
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
        return Err(SYNTAX);
    };
    if !eq(flag, b"FIELDS")
        || items.is_empty()
        || !items.len().is_multiple_of(width)
        || integer(count)? != (items.len() / width) as i64
    {
        return Err(SYNTAX);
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
    pub(super) fn field_hash(&self, key: &Bytes) -> Result<FieldHash> {
        match self.get(key) {
            None => Ok(FieldHash::default()),
            Some(Object::Hash(values)) => Ok(FieldHash {
                values: values.clone(),
                ..Default::default()
            }),
            Some(Object::HashWithExpiry(h)) => Ok((**h).clone()),
            _ => Err(WRONG),
        }
    }
    pub(super) fn store_hash(&mut self, key: &Bytes, h: FieldHash, fields: &[Bytes]) {
        if h.values.is_empty() {
            self.delete(key);
            return;
        }
        let value = if h.deadlines.is_empty() {
            Object::Hash(h.values)
        } else {
            Object::HashWithExpiry(Box::new(h))
        };
        self.store_elements(key, value, self.deadlines.get(key).copied(), Some(fields));
    }
    pub(super) fn expire_fields(&mut self, key: &Bytes, now: i64) {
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
        let before = self.notice_cause;
        self.notice_cause = super::super::notifications::Cause::FieldExpired;
        self.store_hash(key, h, &expired);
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
            self.store_hash(key, h, f);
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
            if expiry.is_some() || op == Op::Hgetdel {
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
        let mut out = Vec::new();
        let mut changed = false;
        for p in args.chunks_exact(width) {
            let f = &p[0];
            if writing {
                h.values.insert(f.clone(), p[1].clone());
                changed = true;
            } else {
                let old = h.values.get(f).cloned();
                out.push(optional(old.clone()));
                if old.is_none() {
                    continue;
                }
            }
            if op == Op::Hgetdel || matches!(expiry, Expiration::At(at) if at <= now) {
                changed |= h.remove(f).is_some();
            } else {
                match expiry {
                    Expiration::Persist => changed |= h.set_expiry(f, None),
                    Expiration::At(at) => changed |= h.set_expiry(f, Some(at)),
                    Expiration::Keep => {}
                }
            }
        }
        if changed {
            self.store_hash(key, h, args);
        }
        Ok(if writing {
            Reply::Int(1)
        } else {
            Reply::Array(out)
        })
    }
}
