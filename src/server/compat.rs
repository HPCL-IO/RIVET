//! Legacy request semantics and the optional policies shared with native
//! sessions. Typed table execution does not depend on these command shapes.
use super::*;

impl Engine {
    fn execute_legacy_transaction(
        &mut self,
        s: &mut Session,
        commands: &[Request],
        now: i64,
    ) -> Reply {
        if s.rollback {
            return self.atomic(s, commands, now);
        }
        if self.replication.has_redis_readers() {
            return self.exec_for_redis(s, commands, now);
        }
        // MULTI retains successful effects of commands preceding a runtime error.
        Reply::Array(
            commands
                .iter()
                .map(|r| self.queued_command(s, r, now))
                .collect(),
        )
    }

    pub(super) fn queued_command(&mut self, s: &mut Session, r: &Request, now: i64) -> Reply {
        let observed = self.admin.begin(s, r, now);
        let reply = self.command(s, r, now);
        self.admin
            .finish(observed, r, Instant::now(), reply.error_message().is_some());
        reply
    }

    fn queue_oom(&self, session: &Session) -> bool {
        let (max, policy) = self.admin.memory_limit();
        // MULTI ROLLBACK checks the staged database atomically at EXEC.
        // Earlier commands in the batch may free space for later writes.
        !session.rollback
            && max > 0
            && policy == "noeviction"
            && self
                .live_bytes()
                .saturating_add(session.queued_bytes as u64)
                > max
    }
    fn dispatch(&mut self, s: &mut Session, r: &Request, now: i64) -> Replies {
        use Op::*;
        let op = r.op;
        let a = &r.args;
        if !s.authed && !matches!(op, Auth | Hello | Quit | Reset) {
            return smallvec::smallvec![Reply::error("NOAUTH Authentication required")];
        }
        if op == Unknown || !arity(op, a.len()) {
            if s.queue.is_some() {
                s.dirty = true;
            }
            return smallvec::smallvec![if op == Unknown {
                Reply::error("ERR unknown command")
            } else {
                arity_reply(op)
            }];
        }
        if op == Reset {
            if self.replication.downstream(s.id) {
                return smallvec::smallvec![Reply::error(
                    "ERR can only reset normal client connections"
                )];
            }
            self.hub.cleanup(&s.members, s.id);
            s.members = Default::default();
            self.forget_tracking(s.id);
            self.admin.monitors.remove(&s.id);
            self.unwatch(s);
            s.queue = None;
            s.queued_bytes = 0;
            s.dirty = false;
            s.rollback = false;
            s.no_touch = false;
            s.no_evict = false;
            s.reply_off = false;
            s.skip_next = false;
            s.asking = false;
            s.name = None;
            s.db = 0;
            s.last_journal = 0;
            s.last_replication = 0;
            s.replication_stream = None;
            s.redis_reader = Default::default();
            if s.format != Format::Native {
                s.format = Format::Resp2;
            }
            self.tracking.format(s.id, s.format);
            self.acl.unbind(s.id);
            s.user = Bytes::from_static(b"default");
            s.authed = self.acl.default_open();
            if s.authed {
                self.acl.bind(s.id, &s.user);
            }
            return smallvec::smallvec![Reply::Simple("RESET")];
        }
        if let Some(c) = &self.cluster
            && let Some(reply) = c.redirect(&self.dbs[s.db], s, r)
        {
            return smallvec::smallvec![reply];
        }
        if s.format == Format::Resp2
            && s.members.count() > 0
            && !matches!(
                op,
                Ping | Quit
                    | Subscribe
                    | Unsubscribe
                    | Psubscribe
                    | Punsubscribe
                    | Ssubscribe
                    | Sunsubscribe
            )
        {
            return smallvec::smallvec![Reply::Error(format!(
                "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                op.name().to_ascii_lowercase()
            ))];
        }
        let now = if self.admin.monitors.is_empty() && self.cluster.is_none() {
            now
        } else {
            self.now()
        };
        if !self.can_accept_writes() && self.requires_writable_db(op, a) {
            if s.queue.is_some() {
                s.dirty = true;
            }
            return smallvec::smallvec![Reply::error(
                "NOREPLICAS Not enough good replicas to write."
            )];
        }
        if self.readonly_replica(op, a) {
            if s.queue.is_some() {
                s.dirty = true;
            }
            return smallvec::smallvec![Reply::error(
                "READONLY You can't write against a read only replica.",
            )];
        }
        if self.stale_replica() && !self.allows_stale(op, a) {
            if s.queue.is_some() {
                s.dirty = true;
            }
            return smallvec::smallvec![Reply::error(super::replication::MASTERDOWN)];
        }
        let reply = match op {
            Shutdown | Save if s.queue.is_some() => {
                s.dirty = true;
                Reply::error("ERR Command not allowed inside a transaction")
            }
            Shutdown => {
                let save = match a.as_slice() {
                    [] => true,
                    [flag] if eq(flag, b"NOSAVE") => false,
                    [flag] if eq(flag, b"SAVE") && self.snapshot.is_some() => true,
                    [flag] if eq(flag, b"SAVE") => {
                        return smallvec::smallvec![Reply::error(
                            "ERR snapshot path not configured"
                        )];
                    }
                    _ => return smallvec::smallvec![Reply::error(SYNTAX)],
                };
                if let Some(stop) = self.shutdown.take()
                    && stop.send(save).is_ok()
                {
                    s.quit = true;
                    return Replies::new();
                }
                Reply::error("ERR SHUTDOWN is disabled")
            }
            Quit => {
                s.quit = true;
                Reply::ok()
            }
            Watch if s.queue.is_some() => Reply::error("ERR WATCH inside MULTI is not allowed"),
            Multi if s.queue.is_some() => Reply::error("ERR MULTI calls can not be nested"),
            Multi => {
                if !a.is_empty() && !eq(&a[0], b"ROLLBACK") {
                    return smallvec::smallvec![Reply::error(SYNTAX)];
                }
                s.rollback = !a.is_empty();
                s.queue = Some(Vec::new());
                s.dirty = false;
                s.queued_bytes = 0;
                Reply::ok()
            }
            Discard | Exec if s.queue.is_none() => Reply::error(if op == Exec {
                "ERR EXEC without MULTI"
            } else {
                "ERR DISCARD without MULTI"
            }),
            Discard => {
                s.queue = None;
                self.unwatch(s);
                Reply::ok()
            }
            Exec => {
                let commands = s.queue.take().unwrap();
                for (db, k, _) in &s.watches {
                    self.dbs[*db].expire_key(k, now);
                }
                let invalid = s.watches.iter().any(|(_, _, v)| v.load(Ordering::Relaxed));
                self.unwatch(s);
                if s.dirty {
                    Reply::error("EXECABORT Transaction discarded because of previous errors.")
                } else if let Some(err) = commands.iter().find_map(|r| {
                    self.acl
                        .check(&s.user, r.op, &r.args, "multi", s.addr)
                        .err()
                }) {
                    Reply::Error(format!("EXECABORT {err}"))
                } else if let Some(err) = commands
                    .iter()
                    .find_map(|r| self.acl.audit(s, r.op, &r.args, "requested").err())
                {
                    Reply::Error(format!("MISCONF administrator audit log: {err}"))
                } else if self.stale_replica()
                    && commands.iter().any(|r| !self.allows_stale(r.op, &r.args))
                {
                    Reply::Error(format!(
                        "EXECABORT Transaction discarded because of: {}",
                        super::replication::MASTERDOWN
                    ))
                } else if invalid {
                    Reply::NullArray
                } else if commands
                    .iter()
                    .any(|r| self.readonly_replica(r.op, &r.args))
                {
                    Reply::error("READONLY You can't write against a read only replica.")
                } else if !self.can_accept_writes()
                    && commands
                        .iter()
                        .any(|r| self.requires_writable_db(r.op, &r.args))
                {
                    Reply::error(
                        "EXECABORT Transaction discarded because of: NOREPLICAS Not enough good replicas to write.",
                    )
                } else if self.queue_oom(s) && commands.iter().any(|cmd| queue_allocates(cmd.op)) {
                    Reply::error(
                        "EXECABORT OOM command not allowed when used memory > 'maxmemory'.",
                    )
                } else {
                    self.execute_legacy_transaction(s, &commands, now)
                }
            }
            _ if s.queue.is_some() && queue_allocates(op) && self.queue_oom(s) => {
                s.dirty = true;
                Reply::error("OOM command not allowed when used memory > 'maxmemory'.")
            }
            _ if s.queue.is_some() => {
                let q = s.queue.as_mut().unwrap();
                s.queued_bytes = s
                    .queued_bytes
                    .saturating_add(a.iter().map(|v| v.len() + 32).sum::<usize>() + 32);
                if matches!(
                    op,
                    Acl | Hello
                        | Auth
                        | Unwatch
                        | Bgrewriteaof
                        | Bgsave
                        | Cluster
                        | Rvcluster
                        | Asking
                        | Readonly
                        | Readwrite
                        | Rvtrigger
                        | Migrate
                        | Sync
                        | Psync
                        | Failover
                        | Replconf
                        | Rvrepl
                ) || (s.rollback
                    && matches!(
                        op,
                        Subscribe
                            | Ssubscribe
                            | Psubscribe
                            | Unsubscribe
                            | Sunsubscribe
                            | Punsubscribe
                    ))
                    || (op == Debug && !matches!(a.as_slice(),[cmd,_] if eq(cmd,b"SLEEP")))
                    || q.len() >= 16384
                    || s.queued_bytes > wire::MAX_FRAME
                {
                    s.dirty = true;
                    Reply::error("ERR command unavailable in transaction or queue limit reached")
                } else {
                    q.push(r.clone());
                    Reply::Simple("QUEUED")
                }
            }
            Watch => {
                for k in a {
                    if !s.watches.iter().any(|(i, key, _)| *i == s.db && key == k) {
                        let t = self.dbs[s.db].watch(k, now);
                        s.watches.push((s.db, k.clone(), t));
                    }
                }
                Reply::ok()
            }
            Unwatch => {
                self.unwatch(s);
                Reply::ok()
            }
            Subscribe | Psubscribe | Unsubscribe | Punsubscribe | Ssubscribe | Sunsubscribe => {
                return self
                    .hub
                    .membership(op, a, s.id, &s.peer, &mut s.members)
                    .into();
            }
            _ => self.command(s, r, now),
        };
        smallvec::smallvec![reply]
    }
    pub(super) fn execute(
        &mut self,
        s: &mut Session,
        r: &mut Request,
    ) -> (Replies, Option<blocking::Waiting>) {
        if let Some(reply) = self.execute_simple(s, r) {
            return (smallvec::smallvec![reply], None);
        }
        self.execute_full(s, r)
    }
    pub(super) fn execute_full(
        &mut self,
        s: &mut Session,
        r: &mut Request,
    ) -> (Replies, Option<blocking::Waiting>) {
        self.extensions.resolve(r);
        if let Err(error) = self.journal_ok() {
            return (
                smallvec::smallvec![Reply::Error(format!("MISCONF {error}"))],
                None,
            );
        }
        let initial = s.db;
        let op = r.op;
        let waitaof = (op == Op::Waitaof && s.queue.is_none())
            .then(|| Self::wait_args(&r.args).ok())
            .flatten();
        let wait = (matches!(op, Op::Wait | Op::Rvwaitrev) && s.queue.is_none())
            .then(|| Self::wait_condition(s, op, &r.args).ok())
            .flatten();
        let before = self.replication.revision;
        let can_block = (db::pop::blocking(op) || matches!(op, Op::Xread | Op::Xreadgroup))
            && s.queue.is_none();
        if s.authed && !matches!(op, Op::Auth | Op::Hello | Op::Quit) {
            let context = if s.queue.is_some() {
                "multi"
            } else {
                "toplevel"
            };
            if let Err(error) = self.acl.check(&s.user, op, &r.args, context, s.addr) {
                self.admin.reject(op, &r.args);
                if s.queue.is_some() {
                    s.dirty = true;
                }
                let _ = self.acl.audit(s, op, &r.args, "denied");
                return (smallvec::smallvec![Reply::Error(error)], None);
            }
            if s.queue.is_none()
                && let Err(e) = self.acl.audit(s, op, &r.args, "requested")
            {
                return (
                    smallvec::smallvec![Reply::Error(format!(
                        "MISCONF administrator audit log: {e}"
                    ))],
                    None,
                );
            }
        }
        let admitted = if s.authed && arity(op, r.args.len()) {
            match self.redis_preflight(s, r) {
                Ok(admitted) => admitted,
                Err(error) => {
                    self.admin.reject(op, &r.args);
                    return (smallvec::smallvec![error], None);
                }
            }
        } else {
            false
        };
        let now = self.now();
        let queuing = s.queue.is_some()
            && !matches!(
                op,
                Op::Exec | Op::Discard | Op::Multi | Op::Watch | Op::Quit | Op::Reset
            );
        let permitted = arity(op, r.args.len())
            && (s.authed || matches!(op, Op::Hello | Op::Auth | Op::Quit | Op::Reset));
        let observed = if queuing || !permitted {
            None
        } else {
            self.admin.begin(s, r, now)
        };
        let stream_revision = self
            .replication
            .has_redis_readers()
            .then(|| self.dbs[initial].data.revision);
        let prior_expirations = self.dbs[initial].expired_keys;
        self.replication.allow_script_hint = stream_revision.is_some()
            && s.queue.is_none()
            && matches!(op, Op::Eval | Op::Evalsha | Op::Fcall);
        self.tracking_writer = Some(s.id);
        let resumed = (op == Op::Client
            && s.queue.is_none()
            && matches!(&r.args[..], [c] if eq(c, b"UNPAUSE")))
        .then(|| self.pause_barrier())
        .flatten();
        let flush = (matches!(op, Op::Flushdb | Op::Flushall)
            && s.queue.is_none()
            && (r.args.is_empty() || matches!(&r.args[..], [flag] if eq(flag, b"SYNC"))))
        .then(|| {
            let (completion, receiver) = db::lazyfree::Completion::start();
            let range = if op == Op::Flushall {
                0..16
            } else {
                initial..initial + 1
            };
            for db in &mut self.dbs[range.clone()] {
                db.flush_completion = Some(completion.clone());
            }
            (range, receiver)
        });
        self.redis_admitted = admitted;
        let replies = self.dispatch(s, r, now);
        self.redis_admitted = false;
        self.replication.allow_script_hint = false;
        let flush = flush.map(|(range, receiver)| {
            for db in &mut self.dbs[range] {
                db.flush_completion = None;
            }
            receiver
        });
        let finished = Instant::now();
        if op == Op::Exec && observed.is_some() {
            self.admin
                .monitor((op, r.case), &r.args, now, s.db, s.addr, Some(s.id));
        }
        self.admin.observe_client(s, r, finished);
        if !permitted || queuing && replies.iter().any(|r| r.error_message().is_some()) {
            self.admin.reject(op, &r.args);
        } else {
            self.admin.finish_request(
                observed,
                r,
                finished,
                replies.iter().any(|reply| reply.error_message().is_some()),
                (can_block && matches!(replies.as_slice(), [Reply::Null | Reply::NullArray]))
                    .then_some(s.id),
            );
        }
        let now = self.epoch + finished.duration_since(self.started).as_millis() as i64;
        let mut pops = (stream_revision
            .is_some_and(|v| self.dbs[initial].data.revision == v.wrapping_add(1))
            && matches!(
                op,
                Op::Lpush | Op::Rpush | Op::Lpushx | Op::Rpushx | Op::Zadd
            )
            && self.dbs[initial].blocked.has_ready()
            && self.dbs[initial].expired_keys == prior_expirations
            && self.admin.memory_limit().0 == 0
            && matches!(replies.as_slice(), [reply] if reply.error_message().is_none()))
        .then(blocking::PopEffects::default);
        let mut completed = self.wake_with_effects(
            matches!(
                op,
                Op::Exec
                    | Op::Copy
                    | Op::Move
                    | Op::Rvcas
                    | Op::Swapdb
                    | Op::Fcall
                    | Op::FcallRo
                    | Op::Eval
                    | Op::EvalRo
                    | Op::Evalsha
                    | Op::EvalshaRo
            ),
            initial,
            now,
            pops.as_mut(),
        );
        if let Some(before) = stream_revision {
            if !completed.is_empty() {
                self.replication.discard_redis_batch();
                if let Some(pops) = pops
                    && !pops.commands.is_empty()
                    && self.dbs[initial].data.revision
                        == before.wrapping_add(1).wrapping_add(pops.revisions)
                {
                    self.replication.stage_pops(initial, r, pops.commands);
                }
            } else if read_only(op)
                && !queuing
                && self.dbs[initial].expired_keys > prior_expirations
                && self.dbs[initial].data.revision.wrapping_sub(before)
                    == self.dbs[initial].expired_keys - prior_expirations
            {
                self.replication.stage_expirations(initial);
            } else if (matches!(op, Op::Flushall | Op::Flushdb | Op::Swapdb)
                || op == Op::Mset
                    && stream_revision.is_some_and(|before| {
                        self.dbs[initial].data.revision
                            == before.wrapping_add((r.args.len() / 2) as u64)
                    }))
                && matches!(replies.as_slice(), [Reply::Simple("OK")])
            {
                let mut args = vec![Bytes::from(op.name().to_ascii_uppercase())];
                args.extend_from_slice(&r.args);
                self.replication.stage_redis(initial, vec![args]);
            }
        }
        if let Some(previous) = stream_revision
            && self.dbs[initial].data.revision == previous.wrapping_add(1)
            && let [reply] = replies.as_slice()
            && reply.error_message().is_none()
        {
            self.replication
                .redis_hint(initial, r, reply, &self.dbs[initial]);
        }
        let committed = match self.commit_request(op, initial, &mut completed) {
            Ok(revision) => revision,
            Err(error) => {
                self.tracking_writer = None;
                let error = Reply::Error(format!("MISCONF {error}"));
                for (tx, _) in completed {
                    let _ = tx.send((error.clone(), 0));
                }
                return (smallvec::smallvec![error], None);
            }
        };
        self.tracking_writer = None;
        if let Some(revision) = committed {
            s.last_journal = revision;
        }
        if self.replication.revision != before {
            s.last_replication = self.replication.revision;
        }
        if let Some(resumed) = resumed
            && matches!(replies.as_slice(), [Reply::Simple("OK")])
            && resumed.receiver_count() != 0
        {
            let (tx, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                resumed.closed().await;
                let _ = tx.send((Reply::ok(), 0));
            });
            return (
                Replies::new(),
                Some(blocking::Waiting {
                    response: Some(rx),
                    deadline: None,
                    empty: Reply::Null,
                }),
            );
        }
        if let Some(mut receiver) = flush
            && matches!(replies.as_slice(), [Reply::Simple("OK")])
            && receiver.try_recv().is_err()
        {
            return (
                Replies::new(),
                Some(blocking::Waiting {
                    response: Some(receiver),
                    deadline: None,
                    empty: Reply::Null,
                }),
            );
        }
        if let Some((condition, deadline)) = wait
            && matches!(replies.as_slice(), [Reply::Int(_)])
        {
            return self.replication.wait(condition, deadline);
        }
        if matches!(op, Op::Save | Op::Bgsave)
            && matches!(replies.as_slice(), [Reply::Simple("OK")])
        {
            return match self.start_snapshot() {
                Err(error) => (
                    smallvec::smallvec![Reply::Error(format!("ERR snapshot: {error}"))],
                    None,
                ),
                Ok(_) if op == Op::Bgsave => (
                    smallvec::smallvec![Reply::Simple("Background saving started")],
                    None,
                ),
                Ok(response) => (
                    Replies::new(),
                    Some(blocking::Waiting {
                        response: Some(response),
                        deadline: None,
                        empty: Reply::Null,
                    }),
                ),
            };
        }
        if let Some((local, replicas, deadline)) = waitaof
            && matches!(replies.as_slice(), [Reply::Array(_)])
        {
            if local && let Err(error) = self.sync_journal() {
                return (
                    smallvec::smallvec![Reply::Error(format!("MISCONF {error}"))],
                    None,
                );
            }
            let local = i64::from(self.locally_synced(s.last_journal));
            return self.replication.wait(
                replication::Condition::Replicas {
                    offset: s.last_replication,
                    count: replicas,
                    durable: true,
                    local,
                },
                deadline,
            );
        }
        if can_block && matches!(replies.as_slice(), [Reply::Null | Reply::NullArray]) {
            if matches!(op, Op::Xread | Op::Xreadgroup) {
                if let Ok(request) = self.dbs[initial].read_request(op, &r.args, now)
                    && let Some(deadline) = request.block
                {
                    return (
                        Replies::new(),
                        Some(
                            self.dbs[initial]
                                .blocked
                                .register_stream(s.id, request, deadline),
                        ),
                    );
                }
            } else if let Ok(request) = db::pop::request(op, &r.args) {
                return (
                    Replies::new(),
                    Some(self.dbs[initial].blocked.register(s.id, request)),
                );
            }
        }
        if can_block {
            self.admin.complete_blocked(s.id);
        }
        (replies, None)
    }
    pub(super) fn unwatch(&mut self, s: &mut Session) {
        for (i, k, token) in s.watches.drain(..) {
            drop(token);
            self.dbs[i].release_watch(&k);
        }
    }
}

pub(super) fn queue_allocates(op: Op) -> bool {
    use Op::*;
    matches!(
        op,
        Set | Setnx
            | Setex
            | Psetex
            | Mset
            | Msetnx
            | Append
            | Setrange
            | Setbit
            | Lpush
            | Rpush
            | Lpushx
            | Rpushx
            | Linsert
            | Hset
            | Hsetnx
            | Hmset
            | Sadd
            | Zadd
            | Xadd
            | Restore
            | RestoreAsking
            | Copy
    )
}

impl Session {
    pub(super) fn busy_command(&mut self, r: &Request, release_watches: &mut bool) -> Reply {
        match r.op {
            Op::Multi if self.queue.is_none() && r.args.is_empty() => {
                self.dirty = false;
                self.queued_bytes = 0;
                self.rollback = false;
                self.queue = Some(Vec::new());
                Reply::ok()
            }
            Op::Exec | Op::Discard if self.queue.is_some() && r.args.is_empty() => {
                self.queue = None;
                self.queued_bytes = 0;
                self.dirty = false;
                *release_watches = true;
                if r.op == Op::Exec {
                    Reply::error(
                        "EXECABORT Transaction discarded because of: BUSY RIVET is busy running a script.",
                    )
                } else {
                    Reply::ok()
                }
            }
            _ => {
                self.dirty |= self.queue.is_some();
                Reply::error("BUSY RIVET is busy running a script.")
            }
        }
    }
}
