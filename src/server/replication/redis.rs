//! Redis RDB negotiation and propagation of committed RESP2 effects.
use super::{Change, Engine, Object, Replication, Session};
use crate::server::{Format, Peer, Reply, db::rdb};
use crate::server::{
    Op, Request,
    db::{
        Db,
        list::End,
        pop::{self, Take},
    },
};
use bytes::Bytes;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(in crate::server) struct RedisReader {
    functions: bool,
    port: u16,
    psync2: bool,
    pub(in crate::server) psync: Option<super::psync::Session>,
    pub(in crate::server) rdb_only: bool,
    pub(in crate::server) snapshot: Option<Download>,
}
pub(in crate::server) enum Download {
    Memory(Bytes),
    File(std::fs::File, u64),
}
impl Download {
    pub(in crate::server) async fn send(
        self,
        out: &mut (impl tokio::io::AsyncWrite + Unpin),
    ) -> std::io::Result<()> {
        use crate::server::transport::write;
        use tokio::io::AsyncReadExt;
        let size = match &self {
            Self::Memory(b) => b.len() as u64,
            Self::File(_, n) => *n,
        };
        write(out, format!("${size}\r\n").as_bytes()).await?;
        match self {
            Self::Memory(data) => {
                for chunk in data.chunks(1 << 16) {
                    write(out, chunk).await?;
                }
            }
            Self::File(file, _) => {
                let mut file = tokio::fs::File::from_std(file);
                let mut buffer = vec![0; 1 << 16];
                loop {
                    let n = file.read(&mut buffer).await?;
                    if n == 0 {
                        break;
                    }
                    write(out, &buffer[..n]).await?;
                }
            }
        }
        Ok(())
    }
}

impl RedisReader {
    pub(in crate::server) fn configure(&mut self, args: &[Bytes]) -> Result<Reply, &'static str> {
        let mut functions = self.functions;
        let mut port = self.port;
        let mut psync2 = self.psync2;
        let mut rdb_only = self.rdb_only;
        let pairs = args.chunks_exact(2);
        if !pairs.remainder().is_empty() {
            return Err("ERR syntax error");
        }
        for pair in pairs {
            if pair[0].eq_ignore_ascii_case(b"rdb-only") {
                rdb_only = match pair[1].as_ref() {
                    b"0" => false,
                    b"1" => true,
                    _ => return Err("ERR invalid rdb-only value"),
                };
            } else if pair[0].eq_ignore_ascii_case(b"rdb-filter-only") {
                functions = if pair[1].eq_ignore_ascii_case(b"functions") {
                    true
                } else if pair[1].is_empty() {
                    false
                } else {
                    return Err("ERR unsupported RDB filter");
                };
            } else if pair[0].eq_ignore_ascii_case(b"listening-port") {
                port = u16::try_from(super::integer(&pair[1])?)
                    .map_err(|_| "ERR invalid replica port")?;
            } else if pair[0].eq_ignore_ascii_case(b"capa") {
                psync2 |= pair[1].eq_ignore_ascii_case(b"psync2");
            } else {
                return Err("ERR unsupported REPLCONF option");
            }
        }
        self.port = port;
        self.psync2 = psync2;
        self.functions = functions;
        self.rdb_only = rdb_only;
        Ok(Reply::ok())
    }
}

pub(super) struct Stream {
    peer: Peer,
    selected: Option<u8>,
    ping: Instant,
}

fn request_args(request: &Request) -> Vec<Bytes> {
    let mut args = Vec::with_capacity(request.args.len() + 1);
    args.push(request.op.name().to_ascii_uppercase().into());
    args.extend_from_slice(&request.args);
    args
}

impl Take {
    pub(in crate::server) fn record_pop(
        &self,
        log: &mut crate::server::blocking::PopEffects,
        key: &Bytes,
        reply: &Reply,
    ) {
        let end = |e: &End| match e {
            End::Left => Bytes::from_static(b"left"),
            End::Right => Bytes::from_static(b"right"),
        };
        let op = match self {
            Take::Single(End::Left) | Take::Multiple(End::Left, _) => "LPOP",
            Take::Single(End::Right) | Take::Multiple(End::Right, _) => "RPOP",
            Take::Sorted { maximum: true, .. } => "ZPOPMAX",
            Take::Sorted { maximum: false, .. } => "ZPOPMIN",
            Take::Move { target, from, to } => {
                log.revisions += 1 + u64::from(target != key);
                log.commands.push(vec![
                    "LMOVE".into(),
                    key.clone(),
                    target.clone(),
                    end(from),
                    end(to),
                ]);
                return;
            }
            Take::Streams(_) => return,
        };
        let mut command = vec![op.into(), key.clone()];
        if matches!(
            self,
            Take::Multiple(..) | Take::Sorted { count: Some(_), .. }
        ) {
            let Reply::Array(pair) = reply else { return };
            let [_, Reply::Array(rows)] = pair.as_slice() else {
                return;
            };
            command.push(rows.len().to_string().into());
        }
        log.revisions += 1;
        log.commands.push(command);
    }
}

fn command(args: Vec<Bytes>) -> Reply {
    Reply::Array(args.into_iter().map(Reply::Bulk).collect())
}

impl Stream {
    fn send(&self, args: Vec<Bytes>) -> bool {
        let cost = args.iter().map(|b| b.len() + 64).sum::<usize>() + 64;
        self.peer.deliver(command(args), cost)
    }

    fn select(&mut self, db: u8) -> bool {
        if self.selected == Some(db) {
            return true;
        }
        self.selected = Some(db);
        self.send(vec!["SELECT".into(), db.to_string().into()])
    }
}

impl Engine {
    pub(in crate::server) fn exec_for_redis(
        &mut self,
        s: &mut Session,
        commands: &[Request],
        now: i64,
    ) -> Reply {
        use Op::*;
        let db = s.db;
        let mut safe = self.admin.memory_limit().0 == 0;
        let mut outgoing = Vec::new();
        let mut replies = Vec::with_capacity(commands.len());
        for cmd in commands {
            let before = self.dbs[db].data.revision;
            let result = self.queued_command(s, cmd, now);
            let revision = self.dbs[db].data.revision;
            if s.db != db
                || matches!(
                    cmd.op,
                    Select | Swapdb | Flushall | Copy | Move | Eval | Evalsha | Fcall | Rvcas
                )
            {
                safe = false;
            }
            if safe && matches!(cmd.op, Publish | Spublish) && matches!(result, Reply::Int(_)) {
                outgoing.push(request_args(cmd));
            }
            if safe && before != revision {
                if result.error_message().is_some() || before.wrapping_add(1) != revision {
                    safe = false;
                } else {
                    let a = &cmd.args;
                    match cmd.op {
                        Set if a.len() == 2 => {
                            outgoing.push(vec!["SET".into(), a[0].clone(), a[1].clone()])
                        }
                        Expire | Expireat | Pexpire | Pexpireat => {
                            if let Some(at) = self.dbs[db].deadlines.get(&a[0]) {
                                outgoing.push(vec![
                                    "PEXPIREAT".into(),
                                    a[0].clone(),
                                    at.to_string().into(),
                                ]);
                            } else {
                                outgoing.push(vec!["DEL".into(), a[0].clone()]);
                            }
                        }
                        Incr | Decr | Incrby | Decrby | Lpush | Rpush | Sadd | Srem | Hset
                        | Hdel | Zadd | Zrem | Del | Unlink => {
                            outgoing.push(request_args(cmd));
                        }
                        Xadd | Xgroup | Xreadgroup => {
                            if let Some((_, effects)) =
                                self.dbs[db].stream_replication(cmd.op, a, &result)
                            {
                                outgoing.extend(effects);
                            } else {
                                safe = false;
                            }
                        }
                        _ => safe = false,
                    }
                }
            }
            replies.push(result);
        }
        if safe && !outgoing.is_empty() {
            self.replication.stage_redis(db, outgoing);
        }
        Reply::Array(replies)
    }

    pub(in crate::server) fn redis_sync(
        &mut self,
        s: &mut Session,
        now: i64,
        psync: Option<&[Bytes]>,
    ) -> Result<Reply, &'static str> {
        if self.replication.upstream.is_some()
            || self.cluster.is_some()
            || self.tenant_rate.is_some()
            || s.format != Format::Resp2
            || s.members.count() != 0
            || self.admin.monitors.contains_key(&s.id)
            || self.tracking.active(s.id)
            || self.replication.downstream(s.id)
        {
            return Err("ERR SYNC requires a standalone primary and a dedicated RESP2 connection");
        }
        if let Some([id, raw]) = psync {
            let next = super::integer(raw)?;
            if s.redis_reader.functions && !s.redis_reader.rdb_only {
                return Err("ERR filtered snapshots require rdb-only mode");
            }
            if !s.redis_reader.rdb_only
                && let Ok(next) = u64::try_from(next)
                && self.replication.psync.resumable(id, next)
            {
                let feed = &mut self.replication;
                s.redis_reader.psync = Some(feed.psync.join(
                    s.id,
                    s.redis_reader.port,
                    Some(next),
                    feed.revision,
                    s.redis_reader.psync2,
                ));
                return Ok(Reply::ok());
            }
        }
        let snapshot = if self.admin.diskless() {
            Download::Memory(
                rdb::sync_image(self, now, s.redis_reader.functions)
                    .map_err(|_| "ERR dataset cannot be sent as a bounded Redis RDB")?,
            )
        } else {
            use std::io::{BufWriter, Seek};
            if self.storage_key.is_some() {
                return Err("ERR encrypted storage requires diskless Redis synchronization");
            }
            let mut file =
                tempfile::tempfile().map_err(|_| "ERR unable to create RDB transfer file")?;
            rdb::write_filtered(
                BufWriter::new(&mut file),
                self,
                now,
                s.redis_reader.functions,
            )
            .map_err(|_| "ERR unable to write RDB transfer file")?;
            let size = file
                .stream_position()
                .map_err(|_| "ERR unable to size RDB transfer file")?;
            file.rewind()
                .map_err(|_| "ERR unable to rewind RDB transfer file")?;
            Download::File(file, size)
        };
        if let Some(args) = psync {
            let feed = &mut self.replication;
            if s.redis_reader.rdb_only {
                s.redis_reader.psync = Some(feed.psync.snapshot_only(&feed.epoch));
                s.redis_reader.snapshot = Some(snapshot);
                return Ok(Reply::ok());
            }
            if args[0].as_ref() != b"?" {
                feed.psync.missed += 1;
            }
            feed.psync.start(feed.revision)?;
            s.redis_reader.psync = Some(feed.psync.join(
                s.id,
                s.redis_reader.port,
                None,
                feed.revision,
                s.redis_reader.psync2,
            ));
            self.enable_redis_stream();
            s.redis_reader.snapshot = Some(snapshot);
            return Ok(Reply::ok());
        }
        self.replication.psync.full += 1;
        s.redis_reader.snapshot = Some(snapshot);
        if s.redis_reader.rdb_only {
            return Ok(Reply::ok());
        }
        self.enable_redis_stream();
        self.replication.redis_peers.insert(
            s.id,
            Stream {
                peer: s.peer.clone(),
                selected: None,
                ping: Instant::now(),
            },
        );
        Ok(Reply::ok())
    }
}

// Propagate committed effects, including expiry and script writes. RESTORE
// preserves compound values without re-executing arbitrary client commands.
fn effect(change: &Change) -> Result<Vec<Bytes>, &'static str> {
    let key = change.key.clone();
    match &change.value {
        None => Ok(vec!["DEL".into(), key]),
        Some(Object::String(blob)) => {
            let mut parts = vec!["SET".into(), key, blob.read()?];
            if let Some(at) = change.expires {
                parts.extend([Bytes::from_static(b"PXAT"), at.to_string().into()]);
            }
            Ok(parts)
        }
        Some(value) => {
            let mut parts = vec![
                "RESTORE".into(),
                key,
                change.expires.unwrap_or(0).to_string().into(),
                rdb::payload(&change.key, value)?,
                "REPLACE".into(),
            ];
            if change.expires.is_some() {
                parts.push("ABSTTL".into())
            }
            Ok(parts)
        }
    }
}

// Reuse a deterministic command only for one successful change to the
// expected key. Transactions and calls with side effects use the final values.
pub(super) struct Batch {
    db: u8,
    commands: Vec<Vec<Bytes>>,
    delivery: Delivery,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivery {
    Atomic,
    Wakeups,
    Expirations,
}

pub(super) struct Hint {
    db: usize,
    key: Bytes,
    args: Vec<Bytes>,
    lazy: bool,
    extra: Vec<Vec<Bytes>>,
}

impl Replication {
    pub(in crate::server) fn observe_publication(&mut self, db: usize, request: &Request) {
        if self.has_redis_readers() {
            self.redis_publications
                .push((db as u8, request_args(request)));
        }
    }

    pub(in crate::server) fn has_redis_readers(&self) -> bool {
        !self.redis_peers.is_empty() || self.psync.id.is_some()
    }

    pub(in crate::server) fn script_publication(&mut self, db: usize, op: Op, args: &[Bytes]) {
        let mut command = vec![Bytes::from(op.name().to_ascii_uppercase())];
        command.extend_from_slice(args);
        self.redis_publications.push((db as u8, command));
    }

    pub(in crate::server) fn script_hint(
        &mut self,
        db: usize,
        op: Op,
        args: &[Bytes],
        reply: Option<&Reply>,
        source: &Db,
    ) {
        if !self.allow_script_hint {
            return;
        }
        self.redis_hint = None;
        let (Some(key), Some(reply)) = (args.first(), reply) else {
            return;
        };
        let command = match (op, reply) {
            (Op::Spop, Reply::Bulk(member)) => vec!["SREM".into(), key.clone(), member.clone()],
            (Op::Spop, Reply::Array(members) | Reply::Set(members)) => {
                let mut command = vec!["SREM".into(), key.clone()];
                for item in members {
                    let Reply::Bulk(member) = item else {
                        return;
                    };
                    command.push(member.clone());
                }
                if command.len() == 2 {
                    return;
                }
                command
            }
            (Op::Incrbyfloat, Reply::Bulk(value)) => {
                vec!["SET".into(), key.clone(), value.clone(), "KEEPTTL".into()]
            }
            (Op::Expire | Op::Expireat | Op::Pexpire | Op::Pexpireat, Reply::Int(1)) => {
                vec!["PEXPIREAT".into(), key.clone()]
            }
            (Op::Set, Reply::Simple("OK")) if matches!(args,[_,_,flag] if flag.eq_ignore_ascii_case(b"KEEPTTL")) =>
            {
                vec!["SET".into(), key.clone(), args[1].clone(), "KEEPTTL".into()]
            }
            _ => return,
        };
        self.redis_hint = Some(Box::new(Hint {
            db,
            key: key.clone(),
            args: command,
            lazy: source.lazy_server_del,
            extra: Vec::new(),
        }));
    }

    pub(in crate::server) fn redis_hint(
        &mut self,
        db: usize,
        r: &Request,
        reply: &Reply,
        source: &Db,
    ) {
        use Op::*;
        let lazy = source.lazy_server_del;
        let a = &r.args;
        let Some(key) = a.first() else { return };
        let mut args = Vec::<Bytes>::new();
        if matches!(r.op, Xadd | Xgroup | Xreadgroup) {
            if let Some((key, effects)) = source.stream_replication(r.op, a, reply) {
                let mut effects = effects.into_iter();
                if let Some(args) = effects.next() {
                    self.redis_hint = Some(Box::new(Hint {
                        db,
                        key,
                        args,
                        lazy,
                        extra: effects.collect(),
                    }));
                }
            }
            return;
        }
        match r.op {
            Set if matches!(a.as_slice(), [_, _, flag, _] if flag.eq_ignore_ascii_case(b"PXAT")) => {
                args = request_args(r);
            }
            Incr | Decr | Incrby | Decrby | Hset | Hdel | Sadd | Srem | Zadd | Zrem | Lpush
            | Rpush | Lpop | Rpop | Ltrim | Lset | Persist => {
                args.push(r.op.name().to_ascii_uppercase().into());
                args.extend_from_slice(a);
            }
            Spop if lazy => {
                args.push("UNLINK".into());
                args.push(key.clone());
            }
            Hgetdel => {
                args.push("HDEL".into());
                args.push(key.clone());
                args.extend_from_slice(&a[3..]);
            }
            Expire | Expireat | Pexpire | Pexpireat | Getex => {
                args.push("PEXPIREAT".into());
                args.push(key.clone());
            }
            Restore | RestoreAsking => {
                args.push("RESTORE".into());
                args.extend_from_slice(a);
            }
            Lmpop | Blmpop | Zmpop | Bzmpop => {
                let Reply::Array(pair) = reply else { return };
                let [Reply::Bulk(actual), Reply::Array(rows)] = pair.as_slice() else {
                    return;
                };
                let Ok(request) = pop::request(r.op, a) else {
                    return;
                };
                let cmd = match request.take {
                    Take::Multiple(End::Left, _) => "LPOP",
                    Take::Multiple(End::Right, _) => "RPOP",
                    Take::Sorted { maximum: true, .. } => "ZPOPMAX",
                    Take::Sorted { maximum: false, .. } => "ZPOPMIN",
                    _ => return,
                };
                args.extend([cmd.into(), actual.clone(), rows.len().to_string().into()]);
            }
            _ => return,
        }
        self.redis_hint = Some(Box::new(Hint {
            db,
            key: args[1].clone(),
            extra: Vec::new(),
            args,
            lazy,
        }));
    }

    pub(in crate::server) fn discard_redis_batch(&mut self) {
        self.redis_batch = None;
        self.redis_hint = None;
    }

    pub(in crate::server) fn stage_redis(&mut self, db: usize, commands: Vec<Vec<Bytes>>) {
        self.redis_batch = Some(Box::new(Batch {
            db: db as u8,
            commands,
            delivery: Delivery::Atomic,
        }));
    }
    pub(in crate::server) fn stage_pops(
        &mut self,
        db: usize,
        request: &Request,
        mut commands: Vec<Vec<Bytes>>,
    ) {
        commands.insert(0, request_args(request));
        self.redis_batch = Some(Box::new(Batch {
            db: db as u8,
            commands,
            delivery: Delivery::Wakeups,
        }));
    }
    pub(in crate::server) fn stage_expirations(&mut self, db: usize) {
        self.redis_batch = Some(Box::new(Batch {
            db: db as u8,
            commands: Vec::new(),
            delivery: Delivery::Expirations,
        }));
    }

    pub(super) fn redis_forward(&mut self, changes: &[Change], publications: bool) -> bool {
        let Some(mut batch) = self.redis_batch.take() else {
            return false;
        };
        if changes.iter().any(|c| c.db >= 16) {
            return false;
        }
        if batch.delivery != Delivery::Atomic
            && (publications || changes.iter().any(|c| c.db != batch.db))
        {
            return false;
        }
        if batch.delivery == Delivery::Expirations {
            if changes.iter().any(|c| c.value.is_some()) {
                return false;
            }
            batch
                .commands
                .extend(changes.iter().map(|c| vec!["DEL".into(), c.key.clone()]));
        }
        let multi = batch.delivery == Delivery::Atomic && batch.commands.len() > 1;
        if multi {
            self.redis_emit(vec!["MULTI".into()]);
        }
        self.redis_select(batch.db);
        for args in batch.commands {
            self.redis_emit(args);
        }
        if multi {
            self.redis_emit(vec!["EXEC".into()]);
        }
        true
    }

    fn redis_emit(&mut self, args: Vec<Bytes>) {
        self.psync.append(&args);
        self.redis_peers.retain(|_, s| s.send(args.clone()));
    }

    fn redis_select(&mut self, db: u8) {
        if self.psync.id.is_some() && self.psync.selected != Some(db) {
            self.psync.append(&["SELECT".into(), db.to_string().into()]);
            self.psync.selected = Some(db);
        }
        self.redis_peers.retain(|_, s| s.select(db));
    }

    pub(in crate::server) fn redis_chunk(
        &mut self,
        id: u64,
        next: u64,
    ) -> std::io::Result<Option<Bytes>> {
        self.psync.chunk(id, next)
    }
    pub(in crate::server) fn redis_ack(&mut self, id: u64, args: &[Bytes]) -> bool {
        let accepted = self.psync.ack(id, args);
        if accepted {
            self.wake();
        }
        accepted
    }

    pub(super) fn redis_disconnect_all(&mut self) {
        self.psync.reset();
        for (_, stream) in self.redis_peers.drain() {
            stream.peer.close.send_replace(true);
        }
    }

    pub(super) fn redis_publish(
        &mut self,
        changes: &[Change],
        hint: Option<&Hint>,
        publications: &[(u8, Vec<Bytes>)],
    ) {
        if changes.is_empty() && publications.is_empty() {
            return;
        }
        let hint = match changes {
            [change] if publications.is_empty() => {
                hint.filter(|h| usize::from(change.db) == h.db && change.key == h.key)
            }
            _ => None,
        };
        let multi =
            changes.len() + publications.len() > 1 || hint.is_some_and(|h| !h.extra.is_empty());
        if multi {
            self.redis_emit(vec!["MULTI".into()]);
        }
        for change in changes {
            // Private databases (e.g. the function catalog) are not valid
            // SELECT targets. Require a fresh snapshot after metadata changes.
            if change.db >= 16 {
                self.redis_disconnect_all();
                return;
            }
            let args = if let Some(h) = hint {
                match h.args[0].as_ref() {
                    b"SET" if change.value.is_none() => effect(change),
                    b"PEXPIREAT" => match (change.value.is_some(), change.expires) {
                        (true, Some(at)) => Ok(vec![
                            "PEXPIREAT".into(),
                            change.key.clone(),
                            at.to_string().into(),
                        ]),
                        (true, None) => Ok(vec!["PERSIST".into(), change.key.clone()]),
                        _ => effect(change),
                    },
                    b"UNLINK" if change.value.is_some() => effect(change),
                    b"RESTORE" if change.value.is_some() => {
                        let mut args = h.args.clone();
                        if let Some(at) = change.expires {
                            args[2] = at.to_string().into();
                            if !args[4..].iter().any(|a| a.eq_ignore_ascii_case(b"ABSTTL")) {
                                args.push("ABSTTL".into());
                            }
                        }
                        Ok(args)
                    }
                    b"RESTORE" if h.lazy => Ok(vec!["UNLINK".into(), change.key.clone()]),
                    b"RESTORE" => effect(change),
                    _ => Ok(h.args.clone()),
                }
            } else {
                effect(change)
            };
            let Ok(args) = args else {
                self.redis_disconnect_all();
                return;
            };
            self.redis_select(change.db);
            self.redis_emit(args);
            if !self.has_redis_readers() {
                return;
            }
        }
        if let Some(h) = hint {
            for args in &h.extra {
                self.redis_emit(args.clone());
            }
        }
        for (db, args) in publications {
            self.redis_select(*db);
            self.redis_emit(args.clone());
        }
        if multi {
            self.redis_emit(vec!["EXEC".into()]);
        }
    }

    pub(in crate::server) fn redis_heartbeat(&mut self) {
        let period = Duration::from_secs(self.ping_period.into());
        if self
            .psync
            .idle_since
            .is_some_and(|t| t.elapsed() >= Duration::from_secs(3600))
        {
            self.psync.reset();
        }
        if !self.psync.readers.is_empty() && self.psync.ping.elapsed() >= period {
            self.psync.ping = Instant::now();
            self.psync.append(&["PING".into()]);
        }
        self.redis_peers.retain(|_, s| {
            if s.ping.elapsed() < period {
                return true;
            }
            s.ping = Instant::now();
            s.send(vec!["PING".into()])
        });
    }
}
