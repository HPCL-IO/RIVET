//! Legacy Redis SYNC readers. They have no offset or durability acknowledgement,
//! so they never contribute to WAIT, WAITAOF or native partial synchronization.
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
        s: &Session,
        now: i64,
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
        let image = rdb::sync_image(self, now)
            .map_err(|_| "ERR dataset cannot be sent as a bounded Redis RDB")?;
        self.enable_history();
        self.replication.redis_peers.insert(
            s.id,
            Stream {
                peer: s.peer.clone(),
                selected: None,
                ping: Instant::now(),
            },
        );
        Ok(Reply::Bulk(image))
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
        !self.redis_peers.is_empty()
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
            Restore => {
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
        }));
    }

    pub(super) fn redis_forward(&mut self, changes: &[Change]) -> bool {
        let Some(batch) = self.redis_batch.take() else {
            return false;
        };
        if changes.iter().any(|c| c.db >= 16) {
            return false;
        }
        let multi = batch.commands.len() > 1;
        self.redis_peers.retain(|_, stream| {
            (!multi || stream.send(vec!["MULTI".into()]))
                && stream.select(batch.db)
                && batch.commands.iter().all(|cmd| stream.send(cmd.clone()))
                && (!multi || stream.send(vec!["EXEC".into()]))
        });
        true
    }

    pub(super) fn redis_disconnect_all(&mut self) {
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
            self.redis_peers.retain(|_, s| s.send(vec!["MULTI".into()]));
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
            self.redis_peers
                .retain(|_, s| s.select(change.db) && s.send(args.clone()));
            if self.redis_peers.is_empty() {
                return;
            }
        }
        if let Some(h) = hint {
            for args in &h.extra {
                self.redis_peers.retain(|_, s| s.send(args.clone()));
            }
        }
        for (db, args) in publications {
            self.redis_peers
                .retain(|_, s| s.select(*db) && s.send(args.clone()));
        }
        if multi {
            self.redis_peers.retain(|_, s| s.send(vec!["EXEC".into()]));
        }
    }

    pub(in crate::server) fn redis_heartbeat(&mut self) {
        let period = Duration::from_secs(self.ping_period.into());
        self.redis_peers.retain(|_, s| {
            if s.ping.elapsed() < period {
                return true;
            }
            s.ping = Instant::now();
            s.send(vec!["PING".into()])
        });
    }
}
