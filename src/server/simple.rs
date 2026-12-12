use super::db::StringPair;
use super::{Bytes, Engine, Format, Instant, Op, Reply, Session};

pub(super) struct SimpleStrings<'a> {
    pub(super) case: super::wire::CommandCase,
    engine: &'a mut Engine,
    session: &'a mut Session,
    last_command: Option<(Op, Instant)>,
    has_expirations: bool,
}

impl Engine {
    pub(super) fn simple_strings<'a>(
        &'a mut self,
        session: &'a mut Session,
    ) -> Option<SimpleStrings<'a>> {
        if session.no_touch
            || session.reply_off
            || session.skip_next
            || !session.authed
            || session.queue.is_some()
            || (session.format == Format::Resp2 && session.members.count() != 0)
            || self.journal_error.is_some()
            || self.tenant_rate.is_some()
            || !self.admin.monitors.is_empty()
            || self.admin.has_pause()
            || !self.local_commits()
            || self.dbs[session.db].in_transaction()
            || self.dbs[session.db].blocked.len() != 0
            || self.dbs[session.db].blocked.has_ready()
            || self.trigger_heads[session.db] != self.dbs[session.db].data.revision
            || !self
                .replication
                .can_skip_local_commit(session.db, self.dbs[session.db].data.revision)
        {
            return None;
        }
        Some(SimpleStrings {
            case: super::wire::CommandCase::UPPER,
            has_expirations: self.dbs[session.db].has_expirations(),
            engine: self,
            session,
            last_command: None,
        })
    }

    #[cfg(test)]
    pub(super) fn execute_simple_get(
        &mut self,
        session: &mut Session,
        key: &[u8],
    ) -> Option<Reply> {
        self.simple_strings(session)?.get(key)
    }

    pub(super) fn execute_simple(
        &mut self,
        session: &mut Session,
        r: &super::Request,
    ) -> Option<Reply> {
        let mut guard = match r.op {
            Op::Get | Op::Set => self.simple_strings(session)?,
            _ => return None,
        };
        guard.case = r.case;
        match (r.op, r.args.as_slice()) {
            (Op::Get, [key]) => guard.get(key),
            (Op::Set, args @ [_, _]) => guard.set(args.try_into().ok()?),
            _ => None,
        }
    }
}

impl SimpleStrings<'_> {
    pub(super) fn get(&mut self, key: &[u8]) -> Option<Reply> {
        self.get_heap_string(key)
            .map(|value| value.map_or(Reply::Null, |b| Reply::Bulk(b.clone())))
    }

    pub(super) fn get_heap_string(&mut self, key: &[u8]) -> Option<Option<&Bytes>> {
        if !self.engine.acl.unrestricted_default(&self.session.user) {
            return None;
        }
        let start = Instant::now();
        let (now, seconds) = self.command_clock(start);
        let value = self.engine.dbs[self.session.db].get_heap_string(key, now, || start)?;
        let finished = self.engine.admin.finish_simple(
            self.session,
            (Op::Get, self.case),
            || [key],
            start,
            seconds,
            false,
        );
        self.last_command = Some((Op::Get, finished));
        Some(value)
    }

    pub(super) fn set(&mut self, args: &[Bytes; 2]) -> Option<Reply> {
        self.can_set()
            .then(|| self.store(args).unwrap_or_else(Reply::ok))
    }
    pub(super) fn set_owned(&mut self, args: [Bytes; 2]) -> Result<Option<Reply>, [Bytes; 2]> {
        if self.can_set() {
            let reply = self.store(args);
            if let Some(error) = reply.as_ref().and_then(Reply::error_message) {
                self.engine.admin.errors.lock().record(&error);
            }
            Ok(reply)
        } else {
            Err(args)
        }
    }
    fn can_set(&self) -> bool {
        self.engine.acl.unrestricted_default(&self.session.user) && self.engine.can_accept_writes()
    }
    fn store<P: StringPair>(&mut self, args: P) -> Option<Reply> {
        let start = Instant::now();
        let (now, seconds) = self.command_clock(start);
        let db = &mut self.engine.dbs[self.session.db];
        let admin = &mut self.engine.admin;
        let (finished, reply) = match db.set_heap_string(args, || start) {
            Ok(()) => (
                admin.finish_simple(
                    self.session,
                    (Op::Set, self.case),
                    || db.last_string_arguments(),
                    start,
                    seconds,
                    false,
                ),
                None,
            ),
            Err(args) => {
                let args = args.borrow();
                let reply = db
                    .replace_string(args, now, Some(start))
                    .unwrap_or_else(Reply::error);
                let finished = admin.finish_simple(
                    self.session,
                    (Op::Set, self.case),
                    || [args[0].as_ref(), args[1].as_ref()],
                    start,
                    seconds,
                    reply.error_message().is_some(),
                );
                (finished, Some(reply))
            }
        };
        self.last_command = Some((Op::Set, finished));
        let previous = self.engine.replication.revision;
        if !self.engine.commit_local(self.session.db)
            && let Err(error) = self.engine.commit_journal()
        {
            return Some(Reply::Error(format!("MISCONF {error}")));
        }
        if self.engine.replication.revision != previous {
            self.session.last_replication = self.engine.replication.revision;
        }
        reply
    }

    fn command_clock(&self, start: Instant) -> (i64, impl FnOnce() -> i64 + use<>) {
        let epoch = self.engine.epoch;
        let origin = self.engine.started;
        let wall_time = move || epoch + start.duration_since(origin).as_millis() as i64;
        let now = self.has_expirations.then(wall_time);
        (now.unwrap_or(epoch), move || {
            now.unwrap_or_else(wall_time) / 1000
        })
    }
}

impl Drop for SimpleStrings<'_> {
    fn drop(&mut self) {
        if let Some((op, finished)) = self.last_command {
            self.engine.admin.observe(self.session, op, finished, true);
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::server::{Config, Membership, Peer, Replies, Request};
    use std::sync::Arc;
    use tokio::sync::{Semaphore, mpsc, watch};

    pub(in crate::server) fn session(engine: &mut Engine) -> Session {
        let peer = Peer {
            tx: mpsc::channel(8).0,
            close: watch::channel(false).0,
            budget: Arc::new(Semaphore::new(65_536)),
            pressure: Default::default(),
        };
        let addr = ([127, 0, 0, 1], 1234).into();
        engine.admin.open_client(1, addr, peer.clone(), false);
        Session {
            pre_reply_pushes: 0,
            id: 1,
            addr,
            no_touch: false,
            no_evict: false,
            reply_off: false,
            skip_next: false,
            asking: false,
            db: 0,
            format: Format::Resp2,
            authed: engine.acl.default_open(),
            user: Bytes::from_static(b"default"),
            name: None,
            last_journal: 0,
            last_replication: 0,
            replication_stream: None,
            failover_addresses: Box::default(),
            redis_reader: Default::default(),
            quit: false,
            members: Membership::default(),
            peer,
            watches: Vec::new(),
            queue: None,
            queued_bytes: 0,
            dirty: false,
            rollback: false,
        }
    }

    fn run(
        engine: &mut Engine,
        s: &mut Session,
        op: Op,
        args: &[&'static [u8]],
        full: bool,
    ) -> Replies {
        let mut req = Request {
            case: crate::protocol::CommandCase::UPPER,
            op,
            args: args.iter().copied().map(Bytes::from_static).collect(),
        };
        let (reply, wait) = if full {
            engine.execute_full(s, &mut req)
        } else {
            engine.execute(s, &mut req)
        };
        assert!(wait.is_none());
        reply
    }

    #[test]
    fn fast_and_full_paths_preserve_replies_watches_and_revisions() {
        let mut fast = Engine::new(&Config::default()).unwrap();
        let mut ordinary = Engine::new(&Config::default()).unwrap();
        let mut a = session(&mut fast);
        let mut b = session(&mut ordinary);
        let cases: &[(Op, &[&[u8]])] = &[
            (Op::Get, &[b"missing"]),
            (Op::Set, &[b"binary\0key", b"a\xffb"]),
            (Op::Get, &[b"binary\0key"]),
            (Op::Set, &[b"binary\0key", b"a\xffb"]),
            (Op::Watch, &[b"watched"]),
            (Op::Set, &[b"watched", b"1"]),
            (Op::Multi, &[]),
            (Op::Set, &[b"queued", b"x"]),
            (Op::Exec, &[]),
            (Op::Get, &[b"queued"]),
            (Op::Lpush, &[b"list", b"item"]),
            (Op::Get, &[b"list"]),
            (Op::Set, &[b"list", b"string"]),
            (Op::Get, &[b"list"]),
            (Op::Set, &[b"expire", b"x", b"PXAT", b"1"]),
            (Op::Get, &[b"expire"]),
            (Op::Select, &[b"3"]),
            (Op::Set, &[b"watched", b"isolated"]),
            (Op::Get, &[b"watched"]),
        ];
        for (op, args) in cases {
            assert_eq!(
                run(&mut fast, &mut a, *op, args, false),
                run(&mut ordinary, &mut b, *op, args, true),
                "{op:?}"
            );
            assert_eq!(fast.admin.commands, ordinary.admin.commands);
            assert_eq!(a.last_replication, b.last_replication);
            assert_eq!(fast.replication.revision, ordinary.replication.revision);
            assert_eq!(
                fast.dbs[a.db].data.revision,
                ordinary.dbs[b.db].data.revision
            );
        }
        assert_eq!(
            fast.execute_simple_get(&mut a, b"watched"),
            Some(Reply::Bulk(Bytes::from_static(b"isolated")))
        );
    }

    #[test]
    fn simple_commands_respect_live_authorization_and_accounting() {
        let mut engine = Engine::new(&Config {
            password: Some(Bytes::from_static(b"password")),
            ..Default::default()
        })
        .unwrap();
        let mut s = session(&mut engine);
        assert!(engine.execute_simple_get(&mut s, b"private").is_none());
        assert!(
            matches!(&run(&mut engine, &mut s, Op::Get, &[b"private"], false)[0], Reply::Error(e) if e.contains("NOAUTH"))
        );
        assert_eq!(
            run(&mut engine, &mut s, Op::Auth, &[b"password"], false)[0],
            Reply::ok()
        );
        assert_eq!(
            run(
                &mut engine,
                &mut s,
                Op::Config,
                &[b"SET", b"slowlog-log-slower-than", b"0"],
                false
            )[0],
            Reply::ok()
        );
        assert_eq!(
            engine.execute_simple_get(&mut s, b"private\0"),
            Some(Reply::Null)
        );
        let log = engine
            .admin
            .slowlog(&[Bytes::from_static(b"GET"), Bytes::from_static(b"1")])
            .unwrap();
        assert!(
            matches!(&log, Reply::Array(rows) if matches!(&rows[0], Reply::Array(row) if row[3] == Reply::Array(vec![Reply::Bulk(Bytes::from_static(b"GET")), Reply::Bulk(Bytes::from_static(b"private\0"))])))
        );
        assert_eq!(
            run(
                &mut engine,
                &mut s,
                Op::Acl,
                &[b"SETUSER", b"default", b"resetkeys", b"~allowed:*"],
                false
            )[0],
            Reply::ok()
        );
        let before = engine.admin.commands;
        assert!(engine.execute_simple_get(&mut s, b"private").is_none());
        assert_eq!(engine.admin.commands, before);
        assert!(
            matches!(&run(&mut engine, &mut s, Op::Set, &[b"private",b"secret"], false)[0], Reply::Error(e) if e.contains("NOPERM"))
        );
        assert_eq!(
            run(&mut engine, &mut s, Op::Get, &[b"allowed:key"], false)[0],
            Reply::Null
        );
        assert_eq!(
            run(
                &mut engine,
                &mut s,
                Op::Acl,
                &[b"SETUSER", b"default", b"allkeys"],
                false
            )[0],
            Reply::ok()
        );
        assert_eq!(
            engine.execute_simple_get(&mut s, b"private"),
            Some(Reply::Null)
        );
    }
    #[test]
    fn expiry_and_durable_writes_use_the_full_commit_path() {
        use crate::server::db::Object;

        let mut e = Engine::new(&Config::default()).unwrap();
        let mut s = session(&mut e);
        let key = Bytes::from_static(b"expire");
        let now = e.now();
        e.dbs[0].store(&key, Object::string(Bytes::from_static(b"old")), Some(now));
        e.commit_journal().unwrap();
        let revision = e.dbs[0].data.revision;
        let commands = e.admin.commands;
        assert!(e.execute_simple_get(&mut s, &key).is_none());
        assert_eq!(e.dbs[0].data.revision, revision);
        assert_eq!(e.admin.commands, commands);
        assert_eq!(
            run(&mut e, &mut s, Op::Get, &[b"expire"], false)[0],
            Reply::Null
        );
        assert_eq!(e.dbs[0].data.revision, revision + 1);
        assert_eq!(e.admin.commands, commands + 1);

        let dir = tempfile::tempdir().unwrap();
        let mut e = Engine::new(&Config {
            journal: Some(dir.path().join("data.aof")),
            ..Default::default()
        })
        .unwrap();
        let mut s = session(&mut e);
        assert!(e.simple_strings(&mut s).is_none());
        assert_eq!(
            run(&mut e, &mut s, Op::Set, &[b"a", b"one"], false)[0],
            Reply::ok()
        );
        assert!(s.last_journal > 0);
        e.journal_error = Some("offline".into());
        assert!(
            matches!(&run(&mut e, &mut s, Op::Get, &[b"a"], false)[0], Reply::Error(msg) if msg.contains("MISCONF"))
        );
    }
    #[test]
    fn a_batch_exposes_its_last_command_and_services_pending_replication_waiters() {
        let mut e = Engine::new(&Config::default()).unwrap();
        let mut s = session(&mut e);
        run(&mut e, &mut s, Op::Ping, &[], false);
        let commands = e.admin.commands;
        {
            let mut batch = e.simple_strings(&mut s).unwrap();
            let args = [Bytes::from_static(b"k"), Bytes::from_static(b"one")];
            assert_eq!(batch.set(&args), Some(Reply::ok()));
            assert_eq!(batch.get(b"k"), Some(Reply::Bulk(args[1].clone())));
            assert_eq!(batch.get(b"missing"), Some(Reply::Null));
        }
        assert_eq!(e.admin.commands, commands + 3);
        assert_eq!(e.replication.revision, 1);
        assert_eq!(s.last_replication, 1);
        s.id = 2;
        let replies = run(&mut e, &mut s, Op::Client, &[b"LIST"], false);
        let Reply::Bulk(list) = &replies[0] else {
            panic!()
        };
        assert!(list.windows(9).any(|part| part == b" cmd=get "));
        s.id = 1;
        let mut wait = Request {
            case: crate::protocol::CommandCase::UPPER,
            op: Op::Wait,
            args: [Bytes::from_static(b"1"), Bytes::from_static(b"0")]
                .into_iter()
                .collect(),
        };
        let (_, waiting) = e.execute(&mut s, &mut wait);
        assert!(waiting.is_some());
        assert!(e.simple_strings(&mut s).is_none());
        drop(waiting);
        assert_eq!(
            run(&mut e, &mut s, Op::Get, &[b"k"], false)[0],
            Reply::Bulk(Bytes::from_static(b"one"))
        );
        assert!(e.simple_strings(&mut s).is_some());
    }

    #[test]
    fn simple_commands_preserve_field_expiration_and_slowlog_wall_time() {
        let mut e = Engine::new(&Config::default()).unwrap();
        let mut s = session(&mut e);
        run(&mut e, &mut s, Op::Hset, &[b"h", b"field", b"v"], false);
        run(
            &mut e,
            &mut s,
            Op::Hpexpire,
            &[b"h", b"60000", b"FIELDS", b"1", b"field"],
            false,
        );
        assert!(e.dbs[0].deadlines.is_empty());
        assert!(e.dbs[0].has_expirations());
        let before = e.dbs[0].data.revision;
        e.started -= std::time::Duration::from_secs(61);
        let args = [Bytes::from_static(b"h"), Bytes::from_static(b"string")];
        assert_eq!(
            e.simple_strings(&mut s).unwrap().set(&args),
            Some(Reply::ok())
        );
        assert_eq!(e.dbs[0].data.revision, before + 2);
        assert!(!e.dbs[0].has_expirations());
        run(
            &mut e,
            &mut s,
            Op::Config,
            &[b"SET", b"slowlog-log-slower-than", b"0"],
            false,
        );
        let earliest = e.now() / 1000;
        assert_eq!(
            e.execute_simple_get(&mut s, b"h"),
            Some(Reply::Bulk(args[1].clone()))
        );
        let latest = e.now() / 1000;
        let Reply::Array(rows) = e
            .admin
            .slowlog(&[Bytes::from_static(b"GET"), Bytes::from_static(b"1")])
            .unwrap()
        else {
            panic!()
        };
        let Reply::Array(row) = &rows[0] else {
            panic!()
        };
        assert!(matches!(row[1], Reply::Int(sec) if (earliest..=latest).contains(&sec)));
        assert!(matches!(&row[3], Reply::Array(argv) if argv[0] == Reply::text("GET")));
    }
}
