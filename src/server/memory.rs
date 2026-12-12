use super::{
    Db, Engine, Op, Reply, Request, Session,
    db::{Object, SYNTAX, eq, integer},
};
use bytes::Bytes;
use std::{collections::hash_map::RandomState, hash::BuildHasher, time::Instant};

pub(super) const POLICIES: [&str; 8] = [
    "noeviction",
    "allkeys-lru",
    "allkeys-lfu",
    "allkeys-random",
    "volatile-lru",
    "volatile-lfu",
    "volatile-random",
    "volatile-ttl",
];
const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";

#[derive(Clone, Copy)]
pub(super) struct Access {
    count: u64,
    seen: u64,
    pub(super) last: Instant,
    initial_idle: u32,
}

impl Access {
    fn idle(self, now: Instant) -> std::time::Duration {
        now.saturating_duration_since(self.last)
            + std::time::Duration::from_secs(self.initial_idle.into())
    }
    pub(in crate::server) fn moved_to(&mut self, sequence: u64) {
        self.seen = sequence;
    }

    pub(in crate::server) fn observe(
        slot: &mut Option<Self>,
        sequence: u64,
        clock: impl FnOnce() -> Instant,
    ) {
        match slot {
            Some(access) if access.seen != sequence => {
                access.count = access.count.saturating_add(1);
                access.seen = sequence;
                access.last = clock();
                access.initial_idle = 0;
            }
            None => {
                *slot = Some(Self {
                    count: 1,
                    seen: sequence,
                    last: clock(),
                    initial_idle: 0,
                })
            }
            _ => {}
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::server) struct Observation {
    pub sequence: u64,
    pub started: Option<Instant>,
}
impl Observation {
    pub fn apply(self, slot: &mut Option<Access>) {
        Access::observe(slot, self.sequence, || {
            self.started.unwrap_or_else(Instant::now)
        });
    }
}

fn charge(key: &Bytes, value: &Object) -> u64 {
    let size = match value {
        Object::String(bytes) => bytes.len() as u64 + 12,
        Object::List(items) => 12 + items.iter().map(|v| 8 + v.len() as u64).sum::<u64>(),
        Object::Custom(c) => 24 + c.name.len() as u64 + c.payload.len() as u64,
        Object::Set(set) => set.memory(),
        Object::Hash(hash) => hash.memory(),
        Object::HashWithExpiry(hash) => hash.memory(),
        Object::Sorted(set) => set.memory(),
        Object::Json(doc) => doc.size() as u64,
        _ => bincode::serialized_size(value).unwrap_or(u64::MAX),
    };
    size.saturating_add(key.len() as u64 + 32)
}

pub(super) fn size_limit(value: &[u8]) -> Result<u64, &'static str> {
    let end = value
        .iter()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(value.len());
    let n = std::str::from_utf8(&value[..end])
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or(SYNTAX)?;
    let factor = match value[end..].to_ascii_lowercase().as_slice() {
        b"" | b"b" => 1,
        b"k" => 1000,
        b"m" => 1_000_000,
        b"g" => 1_000_000_000,
        b"kb" => 1024,
        b"mb" => 1 << 20,
        b"gb" => 1 << 30,
        _ => return Err(SYNTAX),
    };
    n.checked_mul(factor).ok_or(SYNTAX)
}

impl Db {
    pub(super) fn record_access(&mut self, key: &Bytes) {
        if let Some(observation) = self.observation
            && let Some((_, access)) = self.data.entries.get_with_access(key)
        {
            observation.apply(&mut access.lock());
        }
    }

    pub(super) fn access_idle_seconds(&self, key: &[u8]) -> u64 {
        self.data
            .entries
            .access(key)
            .map_or(0, |v| v.idle(Instant::now()).as_secs())
    }

    pub(super) fn restore_access(&self, key: &Bytes, idle: Option<u64>, frequency: Option<u8>) {
        if let Some((_, slot)) = self.data.entries.get_with_access(key) {
            let mut slot = slot.lock();
            let access = slot.get_or_insert_with(|| Access {
                count: 1,
                seen: self.sequence,
                last: Instant::now(),
                initial_idle: 0,
            });
            if let Some(idle) = idle {
                access.last = Instant::now();
                access.initial_idle = (idle % (1 << 24)) as u32;
            }
            if let Some(freq) = frequency {
                access.count = u64::from(freq);
            }
        }
    }

    fn key_usage(&self, key: &Bytes) -> Option<u64> {
        self.data.entries.get(key).map(|e| charge(key, &e.value))
    }
    fn bytes_used(&self) -> u64 {
        if let Some(bytes) = self.memory_bytes {
            return bytes;
        }
        self.data
            .entries
            .iter()
            .map(|(k, v)| charge(k, &v.value))
            .fold(0, u64::saturating_add)
    }
    pub(super) fn resize_key(&mut self, key: &Bytes, next: Option<&Object>) {
        if let Some(total) = self.memory_bytes {
            self.memory_bytes = Some(
                total
                    .saturating_sub(self.key_usage(key).unwrap_or(0))
                    .saturating_add(next.map_or(0, |v| charge(key, v))),
            );
        }
    }
    pub(super) fn inspect_memory(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
    ) -> Result<Reply, &'static str> {
        use Op::*;
        if matches!(a,[cmd] if eq(cmd,b"HELP")) {
            let items: &[&str] = match op {
                Memory => &[
                    "MEMORY <subcommand> [<arg> ...]",
                    "USAGE <key> [SAMPLES <count>]",
                    "STATS",
                    "DOCTOR",
                    "MALLOC-STATS",
                    "PURGE",
                ],
                ObjectInfo => &[
                    "OBJECT <subcommand> [<arg> ...]",
                    "ENCODING <key>",
                    "FREQ <key>",
                    "IDLETIME <key>",
                    "REFCOUNT <key>",
                ],
                _ => return Err(SYNTAX),
            };
            return Ok(Reply::Array(items.iter().map(|s| Reply::text(s)).collect()));
        }
        if matches!(op, Rvhotkeys | Rvbigkeys) {
            let n = usize::try_from(integer(&a[0])?)
                .ok()
                .filter(|n| *n <= 4096)
                .ok_or(SYNTAX)?;
            self.expire_due(now, usize::MAX);
            let mut rows: Vec<_> = self
                .data
                .entries
                .iter()
                .filter(|(key, _)| !self.hidden_key(key))
                .map(|(key, e)| {
                    let value = if op == Rvbigkeys {
                        charge(key, &e.value)
                    } else {
                        self.data.entries.access(key).map_or(0, |v| v.count)
                    };
                    (value, key.clone())
                })
                .collect();
            rows.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            return Ok(Reply::Array(
                rows.into_iter()
                    .take(n)
                    .map(|(n, k)| Reply::Array(vec![Reply::Bulk(k), Reply::Int(n as i64)]))
                    .collect(),
            ));
        }
        let [cmd, key, rest @ ..] = a else {
            return Err(SYNTAX);
        };
        self.expire_key(key, now);
        match op {
            Memory if eq(cmd, b"USAGE") => {
                if !rest.is_empty()
                    && !matches!(rest, [flag,n] if eq(flag,b"SAMPLES") && integer(n).is_ok_and(|v|v>=0))
                {
                    return Err(SYNTAX);
                }
                Ok(self
                    .visible_entry(key)
                    .map_or(Reply::Null, |e| Reply::Int(charge(key, &e.value) as i64)))
            }
            ObjectInfo if rest.is_empty() => {
                if !(eq(cmd, b"FREQ")
                    || eq(cmd, b"IDLETIME")
                    || eq(cmd, b"ENCODING")
                    || eq(cmd, b"REFCOUNT"))
                {
                    return Err(SYNTAX);
                }
                let Some(entry) = self.visible_entry(key) else {
                    return Ok(Reply::Null);
                };
                if eq(cmd, b"REFCOUNT") {
                    return Ok(Reply::Int(entry.value.refcount()));
                }
                let access = self.data.entries.access(key);
                if eq(cmd, b"FREQ") {
                    return Ok(Reply::Int(access.map_or(0, |v| v.count as i64)));
                }
                if eq(cmd, b"IDLETIME") {
                    return Ok(Reply::Int(self.access_idle_seconds(key) as i64));
                }
                Ok(Reply::text(entry.value.encoding()))
            }
            _ => Err(SYNTAX),
        }
    }
}

impl Engine {
    pub(super) fn redis_session(&self, s: &Session) -> bool {
        s.format != super::wire::Format::Native
            && self.admin.standalone_redis
            && self.tenant_rate.is_none()
            && self.cluster.is_none()
    }

    pub(super) fn memory_overhead(&self) -> u64 {
        (size_of::<Engine>() + self.dbs.capacity() * size_of::<Db>()) as u64
    }

    pub(super) fn redis_preflight(&mut self, s: &mut Session, r: &Request) -> Result<bool, Reply> {
        if self.admin.memory_limit().0 == 0
            || !self.redis_session(s)
            || self.replication.upstream.is_some()
            || s.queue.is_some()
            || self.dbs[s.db].in_transaction()
            || r.op.name().as_bytes().starts_with(b"Rv")
        {
            return Ok(false);
        }
        let allocate = redis_allocates(r.op, r.args.first().map(Bytes::as_ref));
        let evicted = self.evicted_keys;
        let overhead = r.args.iter().fold(self.memory_overhead(), |n, a| {
            n.saturating_add(a.len() as u64)
        });
        let result = self.evict_to_limit(0, overhead);
        if self.evicted_keys != evicted {
            if let Some(revision) = self
                .commit_journal()
                .map_err(|e| Reply::Error(format!("MISCONF {e}")))?
            {
                s.last_journal = revision;
            }
            s.pre_reply_pushes = s.peer.tx.max_capacity() - s.peer.tx.capacity();
        }
        if allocate && let Err(reason) = result {
            return Err(Reply::error(reason));
        }
        Ok(allocate)
    }

    pub(super) fn track_memory(&mut self, enabled: bool) {
        for db in &mut self.dbs[..16] {
            db.memory_bytes = enabled.then(|| db.bytes_used());
        }
    }
    pub(super) fn tenant_remaining(&self) -> Option<u64> {
        self.tenant_rate.as_ref().map(|_| {
            self.admin
                .memory_limit()
                .0
                .saturating_sub(self.live_bytes())
        })
    }
    pub(super) fn live_bytes(&self) -> u64 {
        let scripts = self
            .functions
            .memory_bytes()
            .saturating_add(self.released_functions.retained_bytes())
            .saturating_add(self.script_bytes as u64);
        let metadata = if self.tenant_rate.is_some() {
            scripts
                .saturating_add(self.dbs[super::wasm::PROGRAM_DB].bytes_used())
                .saturating_add(
                    self.dbs[super::triggers::TRIGGER_DB].data.entries.len() as u64
                        * super::triggers::RESERVATION,
                )
        } else {
            scripts
        };
        self.dbs[..16]
            .iter()
            .map(|db| {
                db.searches
                    .values()
                    .map(|i| i.bytes)
                    .fold(db.bytes_used(), u64::saturating_add)
            })
            .fold(
                metadata.saturating_add(self.dbs[super::search::CATALOG_DB].bytes_used()),
                u64::saturating_add,
            )
    }
    pub(super) fn enforce_memory(&mut self, before: u64) -> Result<(), &'static str> {
        self.evict_to_limit(before, 0)
    }

    fn evict_to_limit(&mut self, before: u64, overhead: u64) -> Result<(), &'static str> {
        let (limit, policy) = self.admin.memory_limit();
        if limit == 0 {
            return Ok(());
        }
        let used = self.live_bytes().saturating_add(overhead);
        if used <= limit || used < before {
            return Ok(());
        }
        if policy == "noeviction" {
            return Err(OOM);
        }
        let volatile = policy.starts_with("volatile-");
        let random = RandomState::new();
        let current = Instant::now();
        let mut candidates = Vec::new();
        for (i, db) in self.dbs[..16].iter().enumerate() {
            for (k, e) in &db.data.entries {
                let expiry = db.deadlines.get(k);
                if volatile && expiry.is_none() || db.transaction_touched(k) {
                    continue;
                }
                let access = db.data.entries.access(k);
                let rank = if policy.ends_with("random") {
                    random.hash_one((i, k))
                } else if policy.ends_with("lfu") {
                    access.map_or(0, |v| v.count)
                } else if policy.ends_with("ttl") {
                    expiry.copied().unwrap_or(i64::MAX) as u64
                } else {
                    0
                };
                candidates.push((
                    rank,
                    std::cmp::Reverse(access.map_or_else(
                        || current.saturating_duration_since(self.started),
                        |v| v.idle(current),
                    )),
                    i,
                    k.clone(),
                    charge(k, &e.value),
                ));
            }
        }
        let samples = self.admin.memory_samples();
        if samples == 0 {
            candidates.sort_unstable();
        } else {
            for sample in candidates.chunks_mut(samples) {
                sample.sort_unstable();
            }
        }
        let mut excess = used - limit;
        let mut evicted = 0;
        for (_, _, i, key, bytes) in candidates {
            self.dbs[i].delete_because(&key, super::notifications::Cause::Evicted);
            evicted += 1;
            excess = excess.saturating_sub(bytes);
            if excess == 0 {
                self.evicted_keys += evicted;
                return Ok(());
            }
        }
        if self.dbs.iter().all(|db| !db.in_transaction()) {
            self.evicted_keys += evicted;
        }
        Err(OOM)
    }
    pub(super) fn budgeted_command(&mut self, s: &mut Session, r: &Request, now: i64) -> Reply {
        let before = self.live_bytes();
        for db in &mut self.dbs {
            db.begin_transaction();
        }
        let reply = self.command_inner(s, r, now);
        // Legacy scripts without a shebang may read in an over-budget
        // database. Caching source alone must not evict user data.
        let result = if matches!(r.op, Op::Eval | Op::Evalsha)
            && !self.dbs.iter().any(Db::transaction_changed)
        {
            Ok(())
        } else {
            self.enforce_memory(before)
        };
        for db in &mut self.dbs {
            db.end_transaction(result.is_ok());
        }
        result.map_or_else(Reply::error, |_| reply)
    }
}

pub(super) fn redis_allocates(op: Op, sub: Option<&[u8]>) -> bool {
    use Op::*;
    super::compat::queue_allocates(op)
        || matches!(
            op,
            RestoreAsking
                | Bitfield
                | Bitop
                | Blmove
                | Brpoplpush
                | Decr
                | Decrby
                | Geoadd
                | Georadius
                | Georadiusbymember
                | Geosearchstore
                | Getset
                | Hincrby
                | Hincrbyfloat
                | Hsetex
                | Incr
                | Incrby
                | Incrbyfloat
                | Lmove
                | Lset
                | Pfadd
                | Pfdebug
                | Pfmerge
                | Rpoplpush
                | Sdiffstore
                | Sinterstore
                | Sort
                | Sunionstore
                | Xsetid
                | Zdiffstore
                | Zincrby
                | Zinterstore
                | Zrangestore
                | Zunionstore
        )
        || matches!((op, sub), (Xgroup, Some(c)) if eq(c,b"CREATE") || eq(c,b"CREATECONSUMER"))
}

#[cfg(test)]
mod access_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn plain_string_access_uses_the_supplied_monotonic_time() {
        let mut db = Db::new(4, "epoch".into());
        let args = [Bytes::from_static(b"key"), Bytes::from_static(b"value")];
        let first = Instant::now() - Duration::from_secs(5);
        assert!(db.set_plain(&args, 1, Some(first)).is_ok());
        assert_eq!(db.data.entries.access(&args[0]).unwrap().last, first);
        let second = first + Duration::from_secs(1);
        assert_eq!(
            db.get_heap_string(&args[0], 2, || second),
            Some(Some(&args[1]))
        );
        let access = db.data.entries.access(&args[0]).unwrap();
        assert_eq!((access.count, access.last), (2, second));
        assert_eq!(
            db.get_heap_string(b"missing", 3, || panic!("unexpected clock read")),
            Some(None)
        );
        let third = second + Duration::from_secs(1);
        db.set_plain(&args, 4, Some(third)).unwrap();
        let access = db.data.entries.access(&args[0]).unwrap();
        assert_eq!((access.count, access.last), (3, third));
        db.store(
            &args[0],
            crate::server::db::Object::string(args[1].clone()),
            Some(100),
        );
        let fourth = third + Duration::from_secs(1);
        db.set_plain(&args, 5, Some(fourth)).unwrap();
        let access = db.data.entries.access(&args[0]).unwrap();
        assert_eq!((access.count, access.last), (4, fourth));
    }
}
