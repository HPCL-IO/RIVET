use super::{Change, Connection, Cut, Lineage, Value, committed, validate_epoch};
use crate::server::{
    Engine, Op, Request,
    db::{Semantics, rdb},
    wire,
};
use bytes::{BufMut, Bytes, BytesMut};
use std::{
    io::{self, BufRead, Read},
    time::{Duration, Instant},
};

const LIMIT: usize = 16 << 20;
const DATASET_LIMIT: u64 = 512 << 20;

#[derive(Clone)]
pub(in crate::server::replication) struct RedisCursor {
    pub id: Bytes,
    pub offset: u64,
    database: usize,
}

struct SnapshotInput<'a, R> {
    reader: R,
    db: &'a super::Shared,
    stop: &'a tokio::sync::watch::Receiver<bool>,
    generation: u64,
    started: Instant,
}
impl<R: Read> Read for SnapshotInput<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if *self.stop.borrow()
            || self.db.lock().replication.generation != self.generation
            || self.started.elapsed() > Duration::from_secs(180)
        {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "Redis snapshot transfer cancelled",
            ));
        }
        self.reader.read(buf)
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn number(bytes: &[u8]) -> io::Result<u64> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| invalid("invalid Redis replication offset"))
}

fn config<'a>(body: &'a [u8], name: &[u8]) -> Option<&'a [u8]> {
    body.split(|b| *b == b'\n').find_map(|line| {
        line.strip_suffix(b"\r")
            .unwrap_or(line)
            .strip_prefix(name)?
            .strip_prefix(b":")
    })
}

fn allowed(r: &Request) -> bool {
    use Op::*;
    let a = &r.args;
    match r.op {
        Set => {
            matches!(a.len(), 2..=4)
                && (a.len() == 2
                    || a.len() == 3 && a[2].eq_ignore_ascii_case(b"KEEPTTL")
                    || a.len() == 4 && a[2].eq_ignore_ascii_case(b"PXAT"))
        }
        Restore => {
            a.len() >= 3
                && (a[1].as_ref() == b"0"
                    || a[3..].iter().any(|v| v.eq_ignore_ascii_case(b"ABSTTL")))
        }
        Pexpireat | Expireat | Persist | Del | Unlink | Mset | Append | Setrange | Setbit
        | Incr | Decr | Incrby | Decrby | Hset | Hmset | Hdel | Hincrby | Hpersist | Hpexpireat
        | Hexpireat | Lpush | Rpush | Lpushx | Rpushx | Lpop | Rpop | Lset | Lrem | Ltrim
        | Linsert | Lmove | Rpoplpush | Sadd | Srem | Smove | Zadd | Zrem | Zremrangebyrank
        | Zremrangebyscore | Zremrangebylex | Zpopmin | Zpopmax | Zincrby | Xdel | Xtrim | Xack
        | Xgroup | Xclaim | Xsetid | Sinterstore | Sunionstore | Sdiffstore | Zunionstore
        | Zinterstore | Zdiffstore | Bitop | Bitfield | Pfadd | Pfmerge | Rename | Renamenx
        | Publish | Spublish => true,
        Hgetex | Hsetex => {
            let start = usize::from(
                r.op == Hsetex
                    && a.get(1).is_some_and(|v| {
                        v.eq_ignore_ascii_case(b"FNX") || v.eq_ignore_ascii_case(b"FXX")
                    }),
            ) + 1;
            a.get(start).is_some_and(|v| {
                [
                    b"FIELDS".as_slice(),
                    b"PXAT",
                    b"EXAT",
                    b"KEEPTTL",
                    b"PERSIST",
                ]
                .iter()
                .any(|k| v.eq_ignore_ascii_case(k))
            })
        }
        Xadd => a.get(1).is_some_and(|id| {
            let mut parts = id.split(|b| *b == b'-');
            matches!((parts.next(), parts.next(), parts.next()), (Some(ms),Some(seq),None)
                if number(ms).is_ok() && number(seq).is_ok())
        }),
        Flushdb | Flushall => {
            a.is_empty()
                || a.len() == 1
                    && (a[0].eq_ignore_ascii_case(b"SYNC") || a[0].eq_ignore_ascii_case(b"ASYNC"))
        }
        Select => a.len() == 1 && number(&a[0]).is_ok_and(|v| v < 16),
        _ => false,
    }
}

fn memory_limit(engine: &Engine) -> u64 {
    let max = engine.admin.memory_limit().0;
    if max == 0 {
        DATASET_LIMIT
    } else {
        max.min(DATASET_LIMIT)
    }
}

impl Connection {
    pub(super) fn redis_fallback_allowed(&self) -> bool {
        let e = self.db.lock();
        e.cluster.is_none()
            && e.tenant_rate.is_none()
            && !e.replication.failover.fenced()
            && e.replication
                .failover
                .candidate()
                .is_ok_and(|decision| decision.is_none())
    }

    fn header(&mut self) -> io::Result<Vec<u8>> {
        let start = Instant::now();
        let mut line = Vec::new();
        loop {
            self.check(&self.db.lock())?;
            if start.elapsed() > Duration::from_secs(90) {
                return Err(invalid("Redis handshake timed out"));
            }
            let reader = self.peer.reader();
            match reader.fill_buf() {
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
                Ok([]) => return Err(invalid("Redis replication handshake ended")),
                Ok(buf) => {
                    let n = buf
                        .iter()
                        .position(|v| *v == b'\n')
                        .map_or(buf.len(), |n| n + 1);
                    if line.len() + n > 1024 {
                        return Err(invalid("oversized Redis handshake"));
                    }
                    line.extend_from_slice(&buf[..n]);
                    reader.consume(n);
                }
            }
            if line == b"\n" || line == b"\r\n" {
                line.clear();
            }
            if line.ends_with(b"\r\n") {
                line.truncate(line.len() - 2);
                return Ok(line);
            }
        }
    }

    pub(super) fn follow_redis(&mut self, port: &str) -> io::Result<()> {
        let server = self.peer.call(&[b"INFO", b"server"])?;
        let server = server.bytes()?;
        if config(server, b"redis_mode") != Some(b"standalone")
            || config(server, b"rivet_version").is_some()
            || !config(server, b"redis_version")
                .is_some_and(|v| v.first().is_some_and(u8::is_ascii_digit))
            || config(server, b"server_name").is_some_and(|v| v != b"redis")
        {
            return Err(invalid("expected a standalone Redis upstream"));
        }
        let info = self.peer.call(&[b"INFO", b"replication"])?;
        if config(info.bytes()?, b"role") != Some(b"master") {
            return Err(invalid("Redis upstream is not a primary"));
        }
        for options in [
            [b"listening-port".as_slice(), port.as_bytes()],
            [b"capa", b"psync2"],
        ] {
            if !matches!(self.peer.call(&[b"REPLCONF", options[0], options[1]])?, Value::Status(v) if v == b"OK")
            {
                return Err(invalid("Redis replication negotiation failed"));
            }
        }
        let old = self
            .db
            .lock()
            .replication
            .upstream
            .as_ref()
            .and_then(|l| l.redis.clone())
            .filter(|r| !r.id.is_empty());
        let next = old
            .as_ref()
            .map_or_else(|| "-1".into(), |c| (c.offset + 1).to_string());
        self.peer.send(&[
            b"PSYNC",
            old.as_ref().map_or(b"?", |c| c.id.as_ref()),
            next.as_bytes(),
        ])?;
        let line = self.header()?;
        let parts: Vec<_> = line.split(|b| *b == b' ').collect();
        let cursor = match parts.as_slice() {
            [b"+FULLRESYNC", id, offset] => {
                let id = Bytes::copy_from_slice(id);
                validate_epoch(&id)?;
                let offset = number(offset)?;
                if offset > i64::MAX as u64 {
                    return Err(invalid("invalid Redis replication offset"));
                }
                self.redis_full(id, offset)?
            }
            [b"+CONTINUE"] | [b"+CONTINUE", _] => {
                let mut cursor = old.ok_or_else(|| invalid("unexpected Redis CONTINUE"))?;
                if let Some(id) = parts.get(1) {
                    cursor.id = Bytes::copy_from_slice(id);
                    validate_epoch(&cursor.id)?;
                }
                let mut engine = self.db.lock();
                self.check(&engine)?;
                let link = engine.replication.upstream.as_mut().unwrap();
                link.redis = Some(cursor.clone());
                link.connected = true;
                link.partial_syncs += 1;
                cursor
            }
            _ if line
                .to_ascii_lowercase()
                .starts_with(b"-err unknown command 'psync'") =>
            {
                self.peer.send(&[b"SYNC"])?;
                self.redis_full(Bytes::new(), 0)?
            }
            _ => return Err(invalid("Redis primary declined synchronization")),
        };
        self.redis_stream(cursor)
    }

    fn redis_full(&mut self, id: Bytes, offset: u64) -> io::Result<RedisCursor> {
        let line = self.header()?;
        let n = number(
            line.strip_prefix(b"$")
                .ok_or_else(|| invalid("expected sized Redis RDB"))?,
        )?;
        if n > DATASET_LIMIT {
            return Err(invalid("Redis snapshot exceeds wire limit"));
        }
        let (mut staging, old) = self.staging()?;
        let limit = memory_limit(&self.db.lock());
        let guarded = SnapshotInput {
            reader: self.peer.reader().take(n),
            db: &self.db,
            stop: &self.stop,
            generation: self.generation,
            started: Instant::now(),
        };
        let mut input = io::BufReader::with_capacity(64 << 10, guarded);
        let database = rdb::read_replica(&mut input, &mut staging, limit)?;
        if input.get_ref().reader.limit() != 0 {
            return Err(invalid("incomplete Redis RDB"));
        }
        let epoch = staging.replication.epoch.clone();
        let cursor = RedisCursor {
            id: id.clone(),
            offset,
            database,
        };
        let ancestors = if id.is_empty() { Vec::new() } else { vec![id] };
        let cut = Cut {
            epoch: epoch.clone(),
            revision: 0,
            origin: (epoch, 0),
            ancestors,
            lineage: Lineage::default(),
            redis: Some(cursor.clone()),
        };
        self.install(staging, old, cut)?;
        Ok(cursor)
    }

    fn acknowledge(&mut self, cursor: &RedisCursor) -> io::Result<()> {
        if cursor.id.is_empty() {
            return Ok(());
        }
        let synced = {
            let engine = self.db.lock();
            self.check(&engine)?;
            engine
                .replication
                .upstream
                .as_ref()
                .unwrap()
                .journal_at
                .is_some_and(|revision| engine.locally_synced(revision))
        };
        let offset = cursor.offset.to_string();
        let mut args: Vec<&[u8]> = vec![b"REPLCONF", b"ACK", offset.as_bytes()];
        if synced {
            args.extend([b"FACK".as_slice(), offset.as_bytes()]);
        }
        self.peer.send(&args)
    }

    fn redis_stream(&mut self, mut cursor: RedisCursor) -> io::Result<()> {
        let mut received = cursor.offset;
        let mut input = BytesMut::new();
        let mut batch = None::<Vec<Request>>;
        let mut bytes = 0;
        let mut ack = Instant::now();
        let mut last = Instant::now();
        self.acknowledge(&cursor)?;
        loop {
            self.check(&self.db.lock())?;
            if ack.elapsed() >= Duration::from_secs(1) {
                self.acknowledge(&cursor)?;
                ack = Instant::now();
            }
            if last.elapsed() > Duration::from_secs(60) {
                return Err(invalid("Redis stream timed out"));
            }
            let before = input.len();
            if before > 0 && input[0] != b'*' {
                return Err(invalid("invalid Redis effect frame"));
            }
            if let Some(req) = wire::request_named(&mut input, false)? {
                let size = before - input.len();
                received = received
                    .checked_add(size as u64)
                    .ok_or_else(|| invalid("Redis byte offset exhausted"))?;
                match req.op {
                    Op::Multi if batch.is_none() && req.args.is_empty() => {
                        batch = Some(Vec::new());
                        bytes = size;
                        continue;
                    }
                    Op::Exec if req.args.is_empty() => {
                        let commands =
                            batch.take().ok_or_else(|| invalid("unpaired Redis EXEC"))?;
                        self.redis_apply(&commands, received, &mut cursor)?;
                    }
                    _ if batch.is_some() => {
                        let commands = batch.as_mut().unwrap();
                        bytes += size;
                        if bytes > LIMIT || commands.len() >= 4096 {
                            return Err(invalid("Redis transaction exceeds limit"));
                        }
                        commands.push(req);
                    }
                    Op::Ping if req.args.is_empty() => self.redis_control(received, &mut cursor)?,
                    Op::Replconf if matches!(&req.args[..], [cmd, arg] if cmd.eq_ignore_ascii_case(b"GETACK") && arg.as_ref() == b"*") =>
                    {
                        self.acknowledge(&cursor)?;
                        self.redis_control(received, &mut cursor)?;
                        ack = Instant::now();
                    }
                    _ => self.redis_apply(std::slice::from_ref(&req), received, &mut cursor)?,
                }
                continue;
            }
            let reader = self.peer.reader();
            match reader.fill_buf() {
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                    ) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
                Ok([]) => return Err(invalid("Redis replication stream ended")),
                Ok(data) => {
                    if input.len() + data.len() > LIMIT {
                        return Err(invalid("Redis effect exceeds frame limit"));
                    }
                    input.put_slice(data);
                    let n = data.len();
                    reader.consume(n);
                    last = Instant::now();
                }
            }
        }
    }

    fn redis_control(&self, end: u64, cursor: &mut RedisCursor) -> io::Result<()> {
        let mut e = self.db.lock();
        self.check(&e)?;
        cursor.offset = end;
        e.replication.upstream.as_mut().unwrap().redis = Some(cursor.clone());
        Ok(())
    }

    fn redis_apply(
        &self,
        commands: &[Request],
        end: u64,
        cursor: &mut RedisCursor,
    ) -> io::Result<()> {
        if !commands
            .iter()
            .all(|r| crate::server::arity(r.op, r.args.len()) && allowed(r))
        {
            return Err(invalid("unsupported Redis replication effect"));
        }
        let mut e = self.db.lock();
        self.check(&e)?;
        let now = e.now();
        let before: Vec<_> = e.dbs[..16].iter().map(|d| d.feed_position()).collect();
        let mut touched = 0u16;
        let mut selected = cursor.database;
        for req in commands {
            match req.op {
                Op::Select => selected = number(&req.args[0])? as usize,
                Op::Publish | Op::Spublish => {}
                Op::Flushall => touched = u16::MAX,
                _ => touched |= 1 << selected,
            }
        }
        for (_, db) in e.dbs[..16]
            .iter_mut()
            .enumerate()
            .filter(|(i, _)| touched & (1 << i) != 0)
        {
            db.replica_keys.get_or_insert_with(Default::default);
            db.begin_transaction();
            db.pause_expiry(None, 0);
        }
        let mut database = cursor.database;
        let rules = Semantics::Redis { bulk_limit: LIMIT };
        let apply = (|| {
            for r in commands {
                match r.op {
                    Op::Select => database = number(&r.args[0])? as usize,
                    Op::Publish | Op::Spublish => {}
                    Op::Flushdb | Op::Flushall => {
                        let targets = if r.op == Op::Flushall {
                            0..16
                        } else {
                            database..database + 1
                        };
                        for index in targets {
                            let keys: Vec<_> = e.dbs[index].data.entries.keys().cloned().collect();
                            for key in keys {
                                e.dbs[index].delete(&key);
                            }
                        }
                    }
                    op => {
                        let reply = e.dbs[database]
                            .run_with(op, &r.args, 0, rules)
                            .map_err(io::Error::other)?;
                        if reply.error_message().is_some() {
                            return Err(invalid("Redis effect rejected by dataset"));
                        }
                    }
                }
            }
            if e.live_bytes() > memory_limit(&e) {
                return Err(invalid("Redis effect exceeds replica memory limit"));
            }
            e.journal_ok()?;
            Ok(())
        })();
        let mut changes = Vec::new();
        if apply.is_ok() {
            for (i, db) in e.dbs[..16].iter().enumerate() {
                if let Some(keys) = &db.replica_keys {
                    changes.extend(keys.iter().map(|(key, effect)| Change {
                        db: i as u8,
                        key: key.clone(),
                        value: effect.value.clone(),
                        expires: effect.expires,
                    }));
                }
            }
        }
        let epoch = e.replication.epoch.clone();
        let revision = e.replication.revision + u64::from(!changes.is_empty());
        let result = apply
            .and_then(|()| committed(&mut e, epoch.clone(), revision, (epoch.clone(), revision)));
        for (_, db) in e.dbs[..16]
            .iter_mut()
            .enumerate()
            .filter(|(i, _)| touched & (1 << i) != 0)
        {
            db.end_transaction(result.is_ok());
            db.pause_expiry(Some(i64::MAX), now);
        }
        result?;
        if !changes.is_empty() {
            let windows = e.dbs[..16]
                .iter()
                .enumerate()
                .filter(|(i, db)| before[*i] != db.feed_position())
                .map(|(i, db)| db.public_window(i as u8, before[i]))
                .collect();
            e.replication.retain_batch(epoch, changes, windows);
        }
        for r in commands
            .iter()
            .filter(|r| matches!(r.op, Op::Publish | Op::Spublish))
        {
            e.hub.publish(&r.args[0], &r.args[1], r.op == Op::Spublish);
        }
        cursor.offset = end;
        cursor.database = database;
        e.replication.upstream.as_mut().unwrap().redis = Some(cursor.clone());
        e.publish_invalidations(None);
        Ok(())
    }
}
