use crate::number::{MAX_NUMBER, number, python_int};
use blake2::{Blake2b, Digest, digest::consts::U8};
use rivet_wire::rvt1::{Client, Error, Value};
use std::{
    io,
    time::{SystemTime, UNIX_EPOCH},
};

pub const MAX_VALUE: usize = 1 << 20;
pub const HEADER_SIZE: usize = 12;
pub const STATE_SIZE: usize = 11;
pub const ITEM_PREFIX: &[u8] = b"\0memcached:item:";
pub const META_PREFIX: &[u8] = b"\0memcached:meta:";
pub const FLUSH_KEY: &[u8] = b"\0memcached:flush";
pub const CAS_KEY: &[u8] = b"\0memcached:next-cas";
const THIRTY_DAYS: i64 = 30 * 24 * 3600;
const ATTEMPTS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheError {
    pub status: u16,
    pub message: &'static str,
}

pub const CAS_MISMATCH: CacheError = CacheError {
    status: 2,
    message: "CAS mismatch",
};
pub const CAS_MISSING: CacheError = CacheError {
    status: 1,
    message: "CAS mismatch",
};
pub const ITEM_EXISTS: CacheError = CacheError {
    status: 2,
    message: "item exists",
};
pub const ITEM_MISSING: CacheError = CacheError {
    status: 1,
    message: "item missing",
};
pub const TOO_LARGE: CacheError = CacheError {
    status: 3,
    message: "object too large for cache",
};
pub const NON_NUMERIC: CacheError = CacheError {
    status: 6,
    message: "cannot increment or decrement non-numeric value",
};
pub const CONCURRENT: CacheError = CacheError {
    status: 0x86,
    message: "concurrent update; retry",
};
pub const INVALID_ITEM: CacheError = CacheError {
    status: 0x84,
    message: "invalid cache item",
};

#[derive(Debug)]
pub enum Fault {
    Invalid,
    Malformed,
    Cache(CacheError),
    Upstream(Error),
    Disconnected,
}

impl From<CacheError> for Fault {
    fn from(error: CacheError) -> Self {
        Self::Cache(error)
    }
}

impl From<Error> for Fault {
    fn from(error: Error) -> Self {
        Self::Upstream(error)
    }
}

impl From<io::Error> for Fault {
    fn from(_: io::Error) -> Self {
        Self::Disconnected
    }
}

pub fn unexpected_reply(what: &str) -> Fault {
    Fault::Upstream(Error::Io(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("unexpected {what} reply"),
    )))
}

pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

fn unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos())
}

pub fn item_key(key: &[u8]) -> Vec<u8> {
    [ITEM_PREFIX, key].concat()
}

pub fn meta_key(key: &[u8]) -> Vec<u8> {
    [META_PREFIX, key].concat()
}

pub fn encode_header(flags: u32, cas: u64) -> [u8; HEADER_SIZE] {
    let mut header = [0; HEADER_SIZE];
    header[..4].copy_from_slice(&flags.to_be_bytes());
    header[4..].copy_from_slice(&cas.to_be_bytes());
    header
}

pub fn decode_header(raw: &[u8]) -> Option<(u32, u64)> {
    let flags = u32::from_be_bytes(raw.get(..4)?.try_into().ok()?);
    let cas = u64::from_be_bytes(raw.get(4..HEADER_SIZE)?.try_into().ok()?);
    Some((flags, cas))
}

pub fn derived_cas(epoch: &[u8], revision: u64) -> u64 {
    let mut hasher = Blake2b::<U8>::new();
    hasher.update(epoch);
    hasher.update(revision.to_be_bytes());
    let digest: [u8; 8] = hasher.finalize().into();
    u64::from_be_bytes(digest).max(1)
}

pub fn expiry(seconds: i64) -> Vec<Vec<u8>> {
    if seconds == 0 {
        Vec::new()
    } else if seconds <= THIRTY_DAYS {
        if seconds > 0 {
            vec![b"EX".to_vec(), seconds.to_string().into_bytes()]
        } else {
            vec![b"EXAT".to_vec(), b"1".to_vec()]
        }
    } else {
        vec![b"EXAT".to_vec(), seconds.to_string().into_bytes()]
    }
}

pub fn expiry_at(until: i64) -> Vec<Vec<u8>> {
    if until < 0 {
        Vec::new()
    } else {
        vec![b"EXAT".to_vec(), until.to_string().into_bytes()]
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub value: Vec<u8>,
    pub flags: u32,
    pub cas: u64,
}

impl Item {
    pub fn decode(reply: Value) -> Result<Option<Self>, Fault> {
        let Some([epoch, Value::Int(revision), value]) = reply.items() else {
            return Err(unexpected_reply("RVGET"));
        };
        if value.is_null() {
            return Ok(None);
        }
        let Some(stored) = value.bulk().filter(|stored| stored.len() >= HEADER_SIZE) else {
            return Err(INVALID_ITEM.into());
        };
        let (flags, mut cas) = decode_header(stored).ok_or(Fault::Cache(INVALID_ITEM))?;
        if cas == 0 {
            let epoch = epoch.text().ok_or_else(|| unexpected_reply("RVGET"))?;
            let revision = u64::try_from(*revision).map_err(|_| unexpected_reply("RVGET"))?;
            cas = derived_cas(epoch, revision);
        }
        Ok(Some(Self {
            value: stored[HEADER_SIZE..].to_vec(),
            flags,
            cas,
        }))
    }

    pub fn encode(&self) -> Vec<u8> {
        [&encode_header(self.flags, self.cas)[..], &self.value].concat()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct State {
    pub at: u64,
    pub hit: u8,
    pub won: u8,
    pub stale: u8,
}

impl State {
    pub fn fresh(now: i64) -> Self {
        Self {
            at: now as u64,
            hit: 0,
            won: 0,
            stale: 0,
        }
    }

    pub fn encode(&self) -> [u8; STATE_SIZE] {
        let mut raw = [0; STATE_SIZE];
        raw[..8].copy_from_slice(&self.at.to_be_bytes());
        raw[8] = self.hit;
        raw[9] = self.won;
        raw[10] = self.stale;
        raw
    }

    pub fn decode(raw: &[u8]) -> Option<Self> {
        let raw: &[u8; STATE_SIZE] = raw.try_into().ok()?;
        Some(Self {
            at: u64::from_be_bytes(raw[..8].try_into().ok()?),
            hit: raw[8],
            won: raw[9],
            stale: raw[10],
        })
    }

    pub fn load(reply: Value, now: i64) -> Result<Self, Fault> {
        match reply {
            Value::Null => Ok(Self::fresh(now)),
            Value::Bulk(raw) => Self::decode(&raw).ok_or(Fault::Malformed),
            _ => Err(Fault::Malformed),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Set,
    Add,
    Replace,
    Cas,
    Append,
    Prepend,
    Touch,
    Incr,
    Decr,
    Delete,
}

impl Op {
    pub fn is_store(self) -> bool {
        matches!(
            self,
            Self::Set | Self::Add | Self::Replace | Self::Cas | Self::Append | Self::Prepend
        )
    }
}

#[derive(Clone, Debug)]
pub struct Mutation<'a> {
    pub op: Op,
    pub value: &'a [u8],
    pub flags: u32,
    pub seconds: i64,
    pub cas: u64,
    pub delta: u64,
    pub initial: Option<u64>,
}

impl<'a> Mutation<'a> {
    pub fn new(op: Op) -> Self {
        Self {
            op,
            value: b"",
            flags: 0,
            seconds: 0,
            cas: 0,
            delta: 0,
            initial: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Plan {
    Delete,
    Set {
        payload: Vec<u8>,
        keep_ttl: bool,
        seconds: i64,
    },
}

pub fn strip_padding(value: &[u8]) -> &[u8] {
    let end = value.iter().rposition(|b| *b != b' ').map_or(0, |i| i + 1);
    &value[..end]
}

pub fn counter(value: &[u8]) -> Option<u64> {
    number(strip_padding(value), MAX_NUMBER)
}

pub fn pad(digits: String, width: usize) -> Vec<u8> {
    let mut value = digits.into_bytes();
    if value.len() < width {
        value.resize(width, b' ');
    }
    value
}

pub fn plan(old: Option<&Item>, mutation: &Mutation) -> Result<Plan, CacheError> {
    let op = mutation.op;
    if mutation.cas != 0 {
        match old {
            None => return Err(CAS_MISSING),
            Some(old) if old.cas != mutation.cas => return Err(CAS_MISMATCH),
            Some(_) => {}
        }
    }
    if op == Op::Add && old.is_some() {
        return Err(ITEM_EXISTS);
    }
    let Some(old) = old else {
        return match op {
            Op::Replace | Op::Append | Op::Prepend | Op::Touch | Op::Delete => Err(ITEM_MISSING),
            Op::Incr | Op::Decr => match mutation.initial {
                None => Err(ITEM_MISSING),
                Some(initial) => finish(
                    initial.to_string().into_bytes(),
                    mutation.flags,
                    0,
                    false,
                    mutation,
                ),
            },
            Op::Set | Op::Add | Op::Cas => {
                finish(mutation.value.to_vec(), mutation.flags, 0, false, mutation)
            }
        };
    };
    match op {
        Op::Delete => Ok(Plan::Delete),
        Op::Touch => finish(old.value.clone(), old.flags, old.cas, false, mutation),
        Op::Append => finish(
            [&old.value[..], mutation.value].concat(),
            old.flags,
            0,
            true,
            mutation,
        ),
        Op::Prepend => finish(
            [mutation.value, &old.value[..]].concat(),
            old.flags,
            0,
            true,
            mutation,
        ),
        Op::Incr | Op::Decr => {
            let current = counter(&old.value).ok_or(NON_NUMERIC)?;
            let next = if op == Op::Incr {
                current.wrapping_add(mutation.delta)
            } else {
                current.saturating_sub(mutation.delta)
            };
            finish(
                pad(next.to_string(), old.value.len()),
                old.flags,
                0,
                true,
                mutation,
            )
        }
        Op::Set | Op::Add | Op::Replace | Op::Cas => {
            finish(mutation.value.to_vec(), mutation.flags, 0, false, mutation)
        }
    }
}

fn finish(
    value: Vec<u8>,
    flags: u32,
    saved_cas: u64,
    keep_ttl: bool,
    mutation: &Mutation,
) -> Result<Plan, CacheError> {
    if value.len() > MAX_VALUE {
        return Err(TOO_LARGE);
    }
    Ok(Plan::Set {
        payload: [&encode_header(flags, saved_cas)[..], &value].concat(),
        keep_ttl,
        seconds: mutation.seconds,
    })
}

pub struct Cache {
    client: Client,
}

impl Cache {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    pub async fn call(&mut self, name: &str, args: &[&[u8]]) -> Result<Value, Fault> {
        Ok(self.client.call(name, args).await?)
    }

    pub async fn call_owned(&mut self, name: &str, args: &[Vec<u8>]) -> Result<Value, Fault> {
        let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
        self.call(name, &args).await
    }

    async fn integer(&mut self, name: &str, args: &[&[u8]]) -> Result<i64, Fault> {
        self.call(name, args)
            .await?
            .int()
            .ok_or_else(|| unexpected_reply(name))
    }

    pub async fn stamp(&mut self) -> Result<u64, Fault> {
        let seed = unix_nanos().to_string();
        self.call("SET", &[CAS_KEY, seed.as_bytes(), b"NX"]).await?;
        let next = self.integer("INCR", &[CAS_KEY]).await?;
        u64::try_from(next).map_err(|_| Fault::Malformed)
    }

    pub async fn advance_flush(&mut self) -> Result<(), Fault> {
        let reply = self.call("RVGET", &[FLUSH_KEY]).await?;
        let Some([epoch, Value::Int(revision), due]) = reply.items() else {
            return Err(unexpected_reply("RVGET"));
        };
        if due.is_null() {
            return Ok(());
        }
        let due = due.text().and_then(python_int).ok_or(Fault::Invalid)?;
        if due > i128::from(unix_now()) {
            return Ok(());
        }
        let epoch = epoch.text().ok_or_else(|| unexpected_reply("RVGET"))?;
        let revision = revision.to_string();
        let guarded = self
            .call(
                "RVCAS",
                &[epoch, b"1", FLUSH_KEY, revision.as_bytes(), b"FLUSHDB"],
            )
            .await;
        match guarded {
            Err(Fault::Upstream(Error::Server(message) | Error::Lagged(message)))
                if message.starts_with("STALE") =>
            {
                Ok(())
            }
            other => other.map(drop),
        }
    }

    pub async fn flush(&mut self, delay: u64) -> Result<(), Fault> {
        if delay == 0 {
            self.call("FLUSHDB", &[]).await?;
            return Ok(());
        }
        let due = if delay <= THIRTY_DAYS as u64 {
            unix_now() as u64 + delay
        } else {
            delay
        };
        self.call("SET", &[FLUSH_KEY, due.to_string().as_bytes()])
            .await?;
        self.advance_flush().await
    }

    pub async fn get(&mut self, key: &[u8]) -> Result<Option<Item>, Fault> {
        let target = item_key(key);
        let aux = meta_key(key);
        for _ in 0..ATTEMPTS {
            self.call("WATCH", &[&target, &aux]).await?;
            let Some(item) = Item::decode(self.call("RVGET", &[&target]).await?)? else {
                self.call("UNWATCH", &[]).await?;
                return Ok(None);
            };
            let now = unix_now();
            let mut state = State::load(self.call("GET", &[&aux]).await?, now)?;
            state.at = now as u64;
            state.hit = 1;
            let deadline = self.integer("PEXPIRETIME", &[&target]).await?;
            self.call("MULTI", &[b"ROLLBACK"]).await?;
            let encoded = state.encode();
            if deadline >= 0 {
                let deadline = deadline.to_string();
                self.call("SET", &[&aux, &encoded, b"PXAT", deadline.as_bytes()])
                    .await?;
            } else {
                self.call("SET", &[&aux, &encoded]).await?;
            }
            if !self.call("EXEC", &[]).await?.is_null() {
                return Ok(Some(item));
            }
        }
        Err(CONCURRENT.into())
    }

    pub async fn mutate(
        &mut self,
        key: &[u8],
        mutation: &Mutation<'_>,
    ) -> Result<Option<Item>, Fault> {
        let target = item_key(key);
        let aux = meta_key(key);
        for _ in 0..ATTEMPTS {
            self.call("WATCH", &[&target, &aux]).await?;
            let current = Item::decode(self.call("RVGET", &[&target]).await?)?;
            let plan = match plan(current.as_ref(), mutation) {
                Ok(plan) => plan,
                Err(error) => {
                    self.call("UNWATCH", &[]).await?;
                    return Err(error.into());
                }
            };
            let plan = match plan {
                Plan::Set {
                    mut payload,
                    keep_ttl,
                    seconds,
                } => {
                    if decode_header(&payload).is_some_and(|(_, saved)| saved == 0) {
                        let stamp = self.stamp().await?;
                        payload[4..HEADER_SIZE].copy_from_slice(&stamp.to_be_bytes());
                    }
                    Plan::Set {
                        payload,
                        keep_ttl,
                        seconds,
                    }
                }
                Plan::Delete => Plan::Delete,
            };
            let deadline = match &plan {
                Plan::Set { keep_ttl: true, .. } => {
                    Some(self.integer("PEXPIRETIME", &[&target]).await?)
                }
                _ => None,
            };
            self.call("MULTI", &[b"ROLLBACK"]).await?;
            match &plan {
                Plan::Delete => {
                    self.call("DEL", &[&target]).await?;
                }
                Plan::Set {
                    payload,
                    keep_ttl,
                    seconds,
                } => {
                    let mut args = vec![target.clone(), payload.clone()];
                    if *keep_ttl {
                        args.push(b"KEEPTTL".to_vec());
                    } else {
                        args.extend(expiry(*seconds));
                    }
                    self.call_owned("SET", &args).await?;
                }
            }
            self.call("RVGET", &[&target]).await?;
            match &plan {
                Plan::Delete => {
                    self.call("DEL", &[&aux]).await?;
                }
                Plan::Set { seconds, .. } => {
                    let ttl = match deadline {
                        Some(deadline) => {
                            expiry_at(if deadline >= 0 { deadline / 1000 } else { -1 })
                        }
                        None => expiry(*seconds),
                    };
                    let mut args = vec![aux.clone(), State::fresh(unix_now()).encode().to_vec()];
                    args.extend(ttl);
                    self.call_owned("SET", &args).await?;
                }
            }
            let result = self.call("EXEC", &[]).await?;
            if !result.is_null() {
                let mut replies = result
                    .into_items()
                    .ok_or_else(|| unexpected_reply("EXEC"))?;
                if replies.len() < 2 {
                    return Err(unexpected_reply("EXEC"));
                }
                return Item::decode(replies.swap_remove(1));
            }
        }
        Err(CONCURRENT.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(data: &[u8]) -> Value {
        Value::Bulk(data.to_vec().into())
    }

    fn rvget(epoch: &[u8], revision: i64, value: Option<&[u8]>) -> Value {
        Value::Array(vec![
            bulk(epoch),
            Value::Int(revision),
            value.map_or(Value::Null, bulk),
        ])
    }

    #[test]
    fn item_header_is_big_endian_flags_then_cas() {
        assert_eq!(
            encode_header(0x01020304, 0x05060708090a0b0c),
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
        );
        assert_eq!(
            decode_header(&[0, 0, 0, 57, 0, 0, 0, 0, 0, 0, 1, 0, b'x']),
            Some((57, 256))
        );
        assert_eq!(decode_header(&[0; 11]), None);
        let item = Item {
            value: b"hi".to_vec(),
            flags: 24,
            cas: 42,
        };
        assert_eq!(item.encode(), b"\0\0\0\x18\0\0\0\0\0\0\0\x2ahi");
    }

    #[test]
    fn state_record_packs_time_and_three_markers() {
        let state = State {
            at: 1_700_000_000,
            hit: 1,
            won: 0,
            stale: 1,
        };
        let raw = state.encode();
        assert_eq!(raw, *b"\0\0\0\0\x65\x53\xf1\x00\x01\x00\x01");
        assert_eq!(State::decode(&raw), Some(state));
        assert_eq!(State::decode(&raw[..10]), None);
        assert_eq!(State::load(Value::Null, 5).unwrap(), State::fresh(5));
        assert!(matches!(
            State::load(bulk(b"short"), 5),
            Err(Fault::Malformed)
        ));
    }

    #[test]
    fn decoding_items_derives_a_cas_for_unstamped_values() {
        let stored = item_bytes(19, 42, b"12");
        let item = Item::decode(rvget(b"e", 3, Some(&stored)))
            .unwrap()
            .unwrap();
        assert_eq!(
            (item.value.as_slice(), item.flags, item.cas),
            (&b"12"[..], 19, 42)
        );
        let unstamped = item_bytes(0, 0, b"v");
        let item = Item::decode(rvget(b"0123456789abcdef", 7, Some(&unstamped)))
            .unwrap()
            .unwrap();
        assert_eq!(item.cas, 3633344444775250722);
        assert_eq!(derived_cas(b"e", 0), 10980573815749279318);
        assert_eq!(Item::decode(rvget(b"e", 1, None)).unwrap(), None);
        assert!(matches!(
            Item::decode(rvget(b"e", 1, Some(b"short"))),
            Err(Fault::Cache(INVALID_ITEM))
        ));
    }

    fn item_bytes(flags: u32, cas: u64, value: &[u8]) -> Vec<u8> {
        Item {
            value: value.to_vec(),
            flags,
            cas,
        }
        .encode()
    }

    #[test]
    fn expiry_arguments_match_memcached_relative_and_absolute_times() {
        assert!(expiry(0).is_empty());
        assert_eq!(expiry(10), vec![b"EX".to_vec(), b"10".to_vec()]);
        assert_eq!(expiry(-1), vec![b"EXAT".to_vec(), b"1".to_vec()]);
        assert_eq!(expiry(2592000), vec![b"EX".to_vec(), b"2592000".to_vec()]);
        assert_eq!(expiry(2592001), vec![b"EXAT".to_vec(), b"2592001".to_vec()]);
        assert!(expiry_at(-1).is_empty());
        assert_eq!(expiry_at(7), vec![b"EXAT".to_vec(), b"7".to_vec()]);
    }

    fn existing(value: &[u8]) -> Item {
        Item {
            value: value.to_vec(),
            flags: 9,
            cas: 77,
        }
    }

    fn payload(flags: u32, cas: u64, value: &[u8]) -> Vec<u8> {
        [&encode_header(flags, cas)[..], value].concat()
    }

    #[test]
    fn plans_follow_memcached_storage_rules() {
        let old = existing(b"100");
        let set = Mutation {
            value: b"new",
            flags: 3,
            seconds: 5,
            ..Mutation::new(Op::Set)
        };
        assert_eq!(
            plan(Some(&old), &set),
            Ok(Plan::Set {
                payload: payload(3, 0, b"new"),
                keep_ttl: false,
                seconds: 5
            })
        );
        assert_eq!(plan(Some(&old), &Mutation::new(Op::Add)), Err(ITEM_EXISTS));
        assert_eq!(plan(None, &Mutation::new(Op::Replace)), Err(ITEM_MISSING));
        assert_eq!(plan(None, &Mutation::new(Op::Touch)), Err(ITEM_MISSING));
        assert_eq!(plan(None, &Mutation::new(Op::Incr)), Err(ITEM_MISSING));
        let cas = Mutation {
            cas: 76,
            ..Mutation::new(Op::Cas)
        };
        assert_eq!(plan(Some(&old), &cas), Err(CAS_MISMATCH));
        assert_eq!(plan(None, &cas), Err(CAS_MISSING));
        let append = Mutation {
            value: b"x",
            ..Mutation::new(Op::Append)
        };
        assert_eq!(
            plan(Some(&old), &append),
            Ok(Plan::Set {
                payload: payload(9, 0, b"100x"),
                keep_ttl: true,
                seconds: 0
            })
        );
        let prepend = Mutation {
            value: b"x",
            ..Mutation::new(Op::Prepend)
        };
        assert!(matches!(
            plan(Some(&old), &prepend),
            Ok(Plan::Set { payload, .. }) if payload.ends_with(b"x100")
        ));
        let touch = Mutation {
            seconds: 9,
            ..Mutation::new(Op::Touch)
        };
        assert_eq!(
            plan(Some(&old), &touch),
            Ok(Plan::Set {
                payload: payload(9, 77, b"100"),
                keep_ttl: false,
                seconds: 9
            })
        );
        assert_eq!(
            plan(Some(&old), &Mutation::new(Op::Delete)),
            Ok(Plan::Delete)
        );
        let big = vec![0; MAX_VALUE + 1];
        let oversized = Mutation {
            value: &big,
            ..Mutation::new(Op::Set)
        };
        assert_eq!(plan(None, &oversized), Err(TOO_LARGE));
    }

    #[test]
    fn arithmetic_pads_wraps_and_saturates() {
        let decr = Mutation {
            delta: 99,
            ..Mutation::new(Op::Decr)
        };
        assert!(matches!(
            plan(Some(&existing(b"100")), &decr),
            Ok(Plan::Set { payload, keep_ttl: true, .. }) if &payload[HEADER_SIZE..] == b"1  "
        ));
        let incr = Mutation {
            delta: u64::MAX,
            ..Mutation::new(Op::Incr)
        };
        assert!(matches!(
            plan(Some(&existing(b"1  ")), &incr),
            Ok(Plan::Set { payload, .. }) if &payload[HEADER_SIZE..] == b"0  "
        ));
        let floor = Mutation {
            delta: 5,
            ..Mutation::new(Op::Decr)
        };
        assert!(matches!(
            plan(Some(&existing(b"3")), &floor),
            Ok(Plan::Set { payload, .. }) if &payload[HEADER_SIZE..] == b"0"
        ));
        assert_eq!(plan(Some(&existing(b"abc")), &incr), Err(NON_NUMERIC));
        assert_eq!(plan(Some(&existing(b" 1")), &incr), Err(NON_NUMERIC));
        assert_eq!(plan(Some(&existing(b"")), &incr), Err(NON_NUMERIC));
        let seeded = Mutation {
            initial: Some(97),
            seconds: 4,
            ..Mutation::new(Op::Decr)
        };
        assert_eq!(
            plan(None, &seeded),
            Ok(Plan::Set {
                payload: payload(0, 0, b"97"),
                keep_ttl: false,
                seconds: 4
            })
        );
        assert_eq!(strip_padding(b"12  "), b"12");
        assert_eq!(pad("7".into(), 3), b"7  ");
    }
}
