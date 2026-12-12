mod acl;
mod admin;
mod blocking;
mod cluster;
pub use cluster::{serve_cluster, serve_cluster_ready};
mod db;
mod debug;
mod debug_reload;
mod encryption;
pub use db::rdb::{export_file as export_rdb, import_file as import_rdb};
pub mod extensions;
mod functions;
mod handoff;
mod info;
mod journal;
#[cfg(test)]
mod journal_tests;
mod listener;
mod memory;
mod notifications;
mod observability;
pub use observability::Observability;
mod persist;
mod pubsub;
mod replication;
mod scripts;
mod simple;
#[cfg(test)]
mod simulation;
mod tier;
mod wasm;
use crate::protocol as wire;
mod search;
mod tenants;
mod tls;
mod tracking;
mod transactions;
mod transport;
mod triggers;
use self::{
    db::{ARITY, Db, SYNTAX, eq, integer},
    pubsub::{Hub, Membership, Peer},
    wire::{Format, Op, Reply, Request},
};
use bytes::Bytes;
pub use journal::{Fsync, recover_journal, recover_with_key};
pub use persist::encrypt_snapshot;
pub use replication::{EmbeddedReplica, ReplicaConfig, ReplicaState, ReplicationCursor};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};
pub use tls::ServerTls;
pub use transport::{Config, serve, serve_ready, serve_with_tls};
struct Engine {
    debug_enabled: bool,
    cron_paused: bool,
    active_expire: bool,
    cluster: Option<cluster::Local>,
    cluster_log: cluster::History,
    dbs: Vec<Db>,
    functions: functions::Catalog,
    released_functions: Arc<functions::Released>,
    extensions: extensions::Extensions,
    wasm: wasm::Runtime,
    trigger_heads: [u64; 16],
    last_trigger: Bytes,
    running: Arc<scripts::Running>,
    scripts: HashMap<Bytes, Bytes>,
    script_bytes: usize,
    debug_rdb: Option<Bytes>,
    hub: Hub,
    tracking: tracking::Tracking,
    tracking_writer: Option<u64>,
    acl: Arc<acl::Registry>,
    tenant_rate: Option<Arc<tenants::Rate>>,
    snapshot: Option<PathBuf>,
    snapshot_lock: Option<std::fs::File>,
    snapshot_job: Option<persist::SnapshotJob>,
    snapshot_ok: bool,
    saved_changes: u128,
    replaced_changes: u128,
    replication: replication::Replication,
    lastsave: i64,
    epoch: i64,
    started: Instant,
    connections: usize,
    total_connections: u64,
    max_clients: usize,
    journal: Option<journal::Journal>,
    runtime_log: Option<PathBuf>,
    runtime_fsync: Fsync,
    journal_error: Option<String>,
    admin: admin::Admin,
    evicted_keys: u64,
    storage_key: Option<encryption::Key>,
}
impl Engine {
    fn new(cfg: &Config) -> std::io::Result<Self> {
        for path in [&cfg.acl_file, &cfg.audit_log].into_iter().flatten() {
            for other in [
                &cfg.snapshot,
                &cfg.journal,
                &cfg.config_file,
                &cfg.storage_key_file,
            ]
            .into_iter()
            .flatten()
            {
                persist::separate(path, other)?;
            }
        }
        if let (Some(acl), Some(audit)) = (&cfg.acl_file, &cfg.audit_log) {
            persist::separate(acl, audit)?;
        }
        if let Some(path) = &cfg.config_file {
            for other in [&cfg.snapshot, &cfg.journal].into_iter().flatten() {
                persist::separate(path, other)?;
            }
        }
        if let Some(key) = &cfg.storage_key_file {
            for path in cfg
                .snapshot
                .iter()
                .chain(&cfg.journal)
                .chain(&cfg.config_file)
            {
                persist::separate(key, path)?;
            }
        }
        if let (Some(snapshot), Some(journal)) = (&cfg.snapshot, &cfg.journal) {
            persist::separate(snapshot, journal)?;
        }
        let epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).map_err(std::io::Error::other)?;
        let mut e = Self {
            debug_enabled: cfg.enable_debug,
            cron_paused: false,
            active_expire: true,
            cluster: None,
            cluster_log: Default::default(),
            functions: Default::default(),
            released_functions: Default::default(),
            extensions: cfg.extensions.clone(),
            wasm: wasm::Runtime::new()?,
            trigger_heads: [0; 16],
            last_trigger: Bytes::new(),
            running: Default::default(),
            dbs: (0..=search::CATALOG_DB)
                .map(|i| {
                    Db::new(
                        if i >= functions::CATALOG_DB {
                            1
                        } else {
                            cfg.ring_capacity
                        },
                        format!("{:032x}-{i}", u128::from_be_bytes(nonce)).into(),
                    )
                })
                .collect(),
            scripts: HashMap::new(),
            script_bytes: 0,
            debug_rdb: None,
            hub: Hub::default(),
            tracking: Default::default(),
            tracking_writer: None,
            acl: Arc::new(acl::Registry::new(cfg)?),
            tenant_rate: None,
            snapshot: cfg.snapshot.clone(),
            snapshot_lock: cfg.snapshot.as_deref().map(persist::lock).transpose()?,
            snapshot_job: None,
            snapshot_ok: true,
            saved_changes: 0,
            replaced_changes: 0,
            replication: replication::Replication::new(
                format!("{:032x}00000000", u128::from_be_bytes(nonce)).into(),
            ),
            lastsave: epoch / 1000,
            epoch,
            started: Instant::now(),
            connections: 0,
            total_connections: 0,
            max_clients: cfg.max_clients,
            journal: None,
            runtime_log: journal::runtime_path(cfg)?,
            runtime_fsync: cfg.journal_fsync,
            journal_error: None,
            admin: admin::Admin::new(cfg)?,
            evicted_keys: 0,
            storage_key: cfg
                .storage_key_file
                .as_deref()
                .map(encryption::Key::load)
                .transpose()?,
        };
        e.apply_runtime_settings();
        if let Some(dir) = &cfg.tier_directory {
            let tier = tier::Tier::open(
                dir.clone(),
                cfg.tier_min_bytes,
                cfg.tier_hot_bytes,
                e.storage_key.clone(),
            )?;
            for db in &mut e.dbs[..functions::CATALOG_DB] {
                db.tier = Some(tier.clone());
            }
        }
        if let Some(path) = &cfg.journal {
            e.journal = Some(journal::Journal::open(path, cfg.journal_fsync, &mut e)?);
        } else if let Some(path) = e.runtime_log.clone()
            && path.try_exists()?
        {
            e.journal = Some(journal::Journal::open(&path, cfg.journal_fsync, &mut e)?);
        } else if let Some(p) = &cfg.snapshot {
            persist::load(p, &mut e)?;
        }
        e.functions = functions::Catalog::recover(&e.dbs[functions::CATALOG_DB])
            .map_err(std::io::Error::other)?;
        e.wasm
            .validate_catalog(&e.dbs[wasm::PROGRAM_DB])
            .map_err(std::io::Error::other)?;
        triggers::validate_catalog(&e.dbs[triggers::TRIGGER_DB])?;
        let definitions = search::validate(&e.dbs[search::CATALOG_DB])?;
        search::rebuild(&mut e.dbs, definitions);
        e.reset_trigger_heads();
        e.functions.publish_counts(&e.running);
        e.running.set_threshold(e.admin.script_busy_ms());
        e.track_memory(e.admin.memory_limit().0 > 0);
        e.update_notifications();
        e.saved_changes = e.total_changes();
        let target = e
            .admin
            .replication_override()
            .unwrap_or_else(|| cfg.replica.primary.clone());
        if let Some((host, port)) = target
            && let Reply::Error(error) =
                e.replicaof(&[host.clone().into(), port.to_string().into()])
        {
            return Err(std::io::Error::other(error));
        }
        Ok(e)
    }
    fn now(&self) -> i64 {
        self.epoch + self.started.elapsed().as_millis() as i64
    }
    fn save(&mut self) -> std::io::Result<()> {
        self.journal_ok()?;
        let p = self
            .snapshot
            .clone()
            .ok_or_else(|| std::io::Error::other("snapshot path not configured"))?;
        persist::save(&p, self)?;
        self.commit_journal()?;
        Ok(())
    }
    fn cache_script(&mut self, s: &Bytes) -> Result<Bytes, &'static str> {
        let sha = scripts::digest(s);
        if !self.scripts.contains_key(&sha) {
            if self
                .tenant_remaining()
                .is_some_and(|free| s.len() as u64 > free)
            {
                return Err("OOM script source exceeds the tenant memory quota");
            }
            if self.script_bytes + s.len() > 8 * 1024 * 1024 || self.scripts.len() >= 4096 {
                return Err("ERR script cache full");
            }
            scripts::validate(s).map_err(|_| "ERR invalid Lua source")?;
            self.scripts.insert(sha.clone(), s.clone());
            self.script_bytes += s.len();
        }
        Ok(sha)
    }
    fn command(&mut self, s: &mut Session, r: &Request, now: i64) -> Reply {
        let capture = self.tracking.active(s.id)
            && matches!(
                r.op,
                Op::Eval | Op::Evalsha | Op::EvalRo | Op::EvalshaRo | Op::Fcall | Op::FcallRo
            );
        if capture {
            for db in &mut self.dbs[..functions::CATALOG_DB] {
                db.script_reads = Some(Default::default());
            }
        }
        let selected = s.db;
        let previous_no_touch = self.dbs[selected].no_touch;
        self.dbs[selected].no_touch = s.no_touch;
        let limit = self.admin.memory_limit().0;
        let flags = (limit > 0 && matches!(r.op, Op::Fcall | Op::FcallRo))
            .then(|| self.functions.flags(&r.args[0]))
            .flatten();
        let allow_oom = flags.is_some_and(|flags| {
            flags.contains("no-writes") || self.tenant_rate.is_none() && flags.contains("allow-oom")
        });
        let deny_oom = flags.is_some() && !allow_oom && self.live_bytes() > limit;
        let reply = if deny_oom {
            Reply::error("OOM command not allowed when used memory > 'maxmemory'.")
        } else if limit > 0
            && !allow_oom
            && !self.dbs[s.db].in_transaction()
            && transactions::data_command(r.op)
            && !read_only(r.op)
        {
            self.budgeted_command(s, r, now)
        } else {
            self.command_inner(s, r, now)
        };
        self.dbs[selected].no_touch = previous_no_touch;
        let reply = if matches!(&reply,Reply::Error(message) if message == ARITY) {
            arity_reply(r.op)
        } else {
            reply
        };
        if self.tracking.enabled() {
            self.invalidate_reads(Some(s.id));
            let reads = if capture {
                Some(
                    self.dbs[..functions::CATALOG_DB]
                        .iter_mut()
                        .filter_map(|db| db.script_reads.take())
                        .flatten()
                        .collect(),
                )
            } else {
                None
            };
            self.track_read(s, r, &reply, reads);
        }
        reply
    }
    fn command_inner(&mut self, s: &mut Session, r: &Request, now: i64) -> Reply {
        use Op::*;
        let a = &r.args;
        match r.op {
            Cluster if matches!(a.as_slice(), [cmd] if eq(cmd, b"HELP")) => {
                subcommand_help("cluster")
            }
            Cluster => self.cluster.as_ref().map_or_else(
                || Reply::error("ERR This instance has cluster support disabled"),
                |c| c.command(&self.dbs[0], a).unwrap_or_else(Reply::error),
            ),
            Readonly | Readwrite | Asking if self.cluster.is_some() => {
                if r.op == Asking {
                    s.asking = true;
                }
                Reply::ok()
            }
            Asking | Readonly | Readwrite | Rvcluster => {
                Reply::error("ERR This instance has cluster support disabled")
            }
            Ping if s.members.count() > 0 && s.format == Format::Resp2 => Reply::Array(vec![
                Reply::text("pong"),
                Reply::Bulk(a.first().cloned().unwrap_or_default()),
            ]),
            Ping => a
                .first()
                .cloned()
                .map(Reply::Bulk)
                .unwrap_or(Reply::Simple("PONG")),
            Echo => Reply::Bulk(a[0].clone()),
            Dbsize if !self.active_expire => Reply::Int(self.dbs[s.db].data.entries.len() as i64),
            Time => Reply::Array(vec![
                Reply::Bulk((now / 1000).to_string().into()),
                Reply::Bulk(((now % 1000) * 1000).to_string().into()),
            ]),
            Auth => self.authenticate(s, a),
            Acl => self.acl_command(s, a).unwrap_or_else(Reply::Error),
            Pfdebug | Pfselftest => {
                if !self.debug_enabled || self.tenant_rate.is_some() || self.cluster.is_some() {
                    return Reply::error("ERR HyperLogLog diagnostics not allowed");
                }
                self.dbs[s.db]
                    .hll_diagnostics(r.op, a, now)
                    .unwrap_or_else(Reply::error)
            }
            Debug => self
                .debug_command(s.db, a, now)
                .unwrap_or_else(Reply::error),
            Config => self.config_command(a).unwrap_or_else(Reply::error),
            Slowlog => self.admin.slowlog(a).unwrap_or_else(Reply::error),
            Latency => self.admin.latency(a).unwrap_or_else(Reply::error),
            Monitor => {
                self.admin.monitors.insert(s.id, s.peer.clone());
                Reply::ok()
            }
            Swapdb => self
                .swap_databases(&a[0], &a[1], now)
                .unwrap_or_else(Reply::error),
            Flushdb => {
                if !a.is_empty() && !eq(&a[0], b"SYNC") && !eq(&a[0], b"ASYNC") {
                    return Reply::error(SYNTAX);
                }
                self.drop_searches(Some(s.db));
                self.dbs[s.db]
                    .run(Flushdb, a, now)
                    .unwrap_or_else(Reply::error)
            }
            Flushall => {
                if !a.is_empty() && !eq(&a[0], b"SYNC") && !eq(&a[0], b"ASYNC") {
                    return Reply::error(SYNTAX);
                }
                self.drop_searches(None);
                for db in &mut self.dbs[..16] {
                    if let Err(e) = db.run(Flushdb, a, now) {
                        return Reply::error(e);
                    }
                }
                Reply::ok()
            }
            Client => match a.as_slice() {
                [cmd, ..]
                    if [
                        b"TRACKING".as_slice(),
                        b"TRACKINGINFO",
                        b"CACHING",
                        b"GETREDIR",
                    ]
                    .iter()
                    .any(|v| eq(cmd, v)) =>
                {
                    self.tracking_command(s, a).unwrap_or_else(Reply::error)
                }
                [cmd] if eq(cmd, b"ID") => Reply::Int(s.id as i64),
                [cmd] if eq(cmd, b"GETNAME") => {
                    s.name.clone().map(Reply::Bulk).unwrap_or(Reply::Null)
                }
                [cmd, name] if eq(cmd, b"SETNAME") => {
                    if !name.iter().all(u8::is_ascii_graphic) {
                        return Reply::error(
                            "ERR Client names cannot contain spaces or control characters",
                        );
                    }
                    s.name = (!name.is_empty()).then(|| name.clone());
                    Reply::ok()
                }
                [cmd, field, value]
                    if eq(cmd, b"SETINFO") && (eq(field, b"LIB-NAME") || eq(field, b"LIB-VER")) =>
                {
                    self.admin
                        .client_library(s.id, field, value)
                        .unwrap_or_else(Reply::error)
                }
                _ => self.client_admin(s, a).unwrap_or_else(Reply::error),
            },
            Hello => {
                let mut new = s.format;
                if let Some(version) = a.first() {
                    new = match version.as_ref() {
                        b"2" => Format::Resp2,
                        b"3" => Format::Resp3,
                        _ => return Reply::error("NOPROTO unsupported protocol version"),
                    };
                }
                let mut i = 1;
                let mut auth = None;
                let mut name = None;
                while i < a.len() {
                    if eq(&a[i], b"AUTH") && i + 2 < a.len() {
                        auth = Some(&a[i + 1..i + 3]);
                        i += 3;
                    } else if eq(&a[i], b"SETNAME") && i + 1 < a.len() {
                        name = Some(a[i + 1].clone());
                        i += 2;
                    } else {
                        return Reply::error(SYNTAX);
                    }
                }
                if let Some(auth) = auth
                    && let e @ Reply::Error(_) = self.authenticate(s, auth)
                {
                    return e;
                }
                if !s.authed {
                    return Reply::error("NOAUTH Authentication required");
                }
                if let Some(name) = name {
                    s.name = Some(name);
                }
                if s.format != Format::Native {
                    s.format = new;
                    self.tracking.format(s.id, new);
                }
                Reply::Map(vec![
                    (Reply::text("server"), Reply::text("rivet")),
                    (
                        Reply::text("version"),
                        Reply::text(env!("CARGO_PKG_VERSION")),
                    ),
                    (
                        Reply::text("proto"),
                        Reply::Int(if new == Format::Resp2 { 2 } else { 3 }),
                    ),
                    (Reply::text("id"), Reply::Int(s.id as i64)),
                    (
                        Reply::text("mode"),
                        Reply::text(if self.cluster.is_some() {
                            "cluster"
                        } else {
                            "standalone"
                        }),
                    ),
                    (
                        Reply::text("role"),
                        Reply::text(if self.replication.upstream.is_some() {
                            "slave"
                        } else {
                            "master"
                        }),
                    ),
                    (Reply::text("modules"), Reply::Array(vec![])),
                ])
            }
            Move => {
                if self.cluster.is_some() {
                    return Reply::error("ERR MOVE is not allowed in cluster mode");
                }
                let dst = match integer(&a[1]) {
                    Ok(n) if (0..16).contains(&n) => n as usize,
                    Ok(_) => return Reply::error("ERR DB index is out of range"),
                    Err(err) => return Reply::error(err),
                };
                if dst == s.db {
                    return Reply::error("ERR source and destination objects are the same");
                }
                let Some(mut value) = self.dbs[s.db].copy_value(&a[0], now) else {
                    return Reply::Int(0);
                };
                if let db::Object::Series(series) = &mut value.0 {
                    series.drop_links();
                }
                let reply = self.dbs[dst].paste_value(&a[0], value, false, now);
                if reply == Reply::Int(1) {
                    self.dbs[s.db].remove_moved(&a[0]);
                }
                reply
            }
            Copy => {
                let (db, replace) = match db::data_commands::copy_options(&a[2..]) {
                    Ok(v) => v,
                    Err(e) => return Reply::error(e),
                };
                let dst = db.unwrap_or(s.db);
                if dst == s.db && a[0] == a[1] {
                    return Reply::error("ERR source and destination objects are the same");
                }
                match self.dbs[s.db].copy_value(&a[0], now) {
                    Some(mut v) => {
                        if let db::Object::Series(s) = &mut v.0 {
                            s.drop_links();
                        }
                        self.dbs[dst].paste_value(&a[1], v, replace, now)
                    }
                    None => Reply::Int(0),
                }
            }
            Rvcas => self.guarded(s, a, now).unwrap_or_else(Reply::error),
            Select => match integer(&a[0]) {
                Ok(v) if (0..16).contains(&v) => {
                    s.db = v as usize;
                    Reply::ok()
                }
                _ => Reply::error("ERR DB index is out of range"),
            },
            Publish | Spublish => Reply::Int(self.hub.publish(&a[0], &a[1], r.op == Spublish)),
            Subscribe | Ssubscribe | Psubscribe | Unsubscribe | Sunsubscribe | Punsubscribe => {
                let mut replies = self.hub.membership(r.op, a, s.id, &s.peer, &mut s.members);
                if replies.len() == 1 {
                    replies.pop().unwrap()
                } else {
                    Reply::Array(replies)
                }
            }
            Pubsub => self.hub.info(a),
            Info => self.info(a, now),
            Rvbackup => self
                .backup_chunk(a)
                .unwrap_or_else(|e| Reply::Error(format!("ERR backup: {e}"))),
            Command => {
                if a.is_empty() {
                    return Reply::Array(self.extensions.all_info());
                }
                if eq(&a[0], b"LIST") {
                    return self.extensions.command_list(&a[1..]);
                }
                if eq(&a[0], b"COUNT") && a.len() == 1 {
                    return Reply::Int(self.extensions.count() as i64);
                }
                if eq(&a[0], b"INFO") {
                    return Reply::Array(if a.len() == 1 {
                        self.extensions.all_info()
                    } else {
                        a[1..]
                            .iter()
                            .map(|v| {
                                let op = Op::parse(v);
                                if op == Op::Unknown {
                                    self.extensions.info(v)
                                } else {
                                    command_info(op)
                                }
                            })
                            .collect()
                    });
                }
                if (eq(&a[0], b"GETKEYS") || eq(&a[0], b"GETKEYSANDFLAGS")) && a.len() >= 2 {
                    let op = Op::parse(&a[1]);
                    if op == Op::Unknown || !arity(op, a.len() - 2) {
                        return Reply::error(if op == Op::Unknown {
                            "ERR Invalid command specified"
                        } else {
                            "ERR Invalid arguments specified for command"
                        });
                    }
                    let args = &a[2..];
                    let name = acl::name(op, args);
                    let Ok(targets) = acl::keys::targets(op, &name, args) else {
                        return Reply::error("ERR Invalid arguments specified for command");
                    };
                    return Reply::Array(
                        targets
                            .keys
                            .into_iter()
                            .map(|(key, access)| {
                                if eq(&a[0], b"GETKEYS") {
                                    Reply::Bulk(key.clone())
                                } else {
                                    let modes =
                                        acl::keys::command_flags(op, &name, args, key, access);
                                    Reply::Array(vec![
                                        Reply::Bulk(key.clone()),
                                        Reply::Array(
                                            modes.iter().map(|mode| Reply::text(mode)).collect(),
                                        ),
                                    ])
                                }
                            })
                            .collect(),
                    );
                }
                Reply::error("ERR unsupported COMMAND subcommand")
            }
            Lastsave => {
                self.reap_snapshot();
                Reply::Int(self.lastsave)
            }
            Replicaof => self.replicaof(a),
            Role => self.role(),
            Sync => self.redis_sync(s, now).unwrap_or_else(Reply::error),
            Rvrepl => self.replication_request(s, a),
            Rvreplrev => self.replrev(),
            Wait | Rvwaitrev => Self::wait_condition(s, r.op, a)
                .map(|(cond, _)| self.replication.status(&cond).1)
                .unwrap_or_else(Reply::error),
            Waitaof => match Self::wait_args(a) {
                Ok((local, _, _)) if local && self.journal.is_none() => {
                    Reply::error("ERR WAITAOF requires an enabled local journal")
                }
                Ok(_) => self.acknowledgements(s.last_journal, s.last_replication),
                Err(error) => Reply::error(error),
            },
            Bgsave if !a.is_empty() && !eq(&a[0], b"SCHEDULE") => Reply::error(SYNTAX),
            Save | Bgsave => Reply::ok(),
            Rvext | RvextRo => self.extension_call(s, r, now).unwrap_or_else(Reply::Error),
            Rvtrigger => self.trigger_command(s, a).unwrap_or_else(Reply::Error),
            Ftcreate | Ftalter | Ftdropindex | Ftsearch | Ftinfo | Ftlist | Fttagvals => {
                self.search_command(s, r, now).unwrap_or_else(Reply::error)
            }
            Rvwasm => self.wasm_command(a).unwrap_or_else(Reply::Error),
            Rvwcall | RvwcallRo => self.wasm_call(s, r.op, a, now).unwrap_or_else(Reply::Error),
            Function => self.function_command(a).unwrap_or_else(Reply::Error),
            Script => match a.as_slice() {
                [cmd] if eq(cmd, b"KILL") => self.running.kill(Script),
                [cmd, source] if eq(cmd, b"LOAD") => self
                    .cache_script(source)
                    .map(Reply::Bulk)
                    .unwrap_or_else(Reply::error),
                [cmd, hashes @ ..] if eq(cmd, b"EXISTS") && !hashes.is_empty() => Reply::Array(
                    hashes
                        .iter()
                        .map(|h| {
                            Reply::Int(
                                self.scripts.contains_key(h.to_ascii_lowercase().as_slice()) as i64
                            )
                        })
                        .collect(),
                ),
                [cmd, opts @ ..]
                    if eq(cmd, b"FLUSH")
                        && (opts.is_empty()
                            || opts.len() == 1
                                && (eq(&opts[0], b"SYNC") || eq(&opts[0], b"ASYNC"))) =>
                {
                    self.scripts.clear();
                    self.script_bytes = 0;
                    Reply::ok()
                }
                _ => Reply::error(SYNTAX),
            },
            Eval | Evalsha | EvalRo | EvalshaRo | Fcall | FcallRo => {
                let n = match integer(&a[1]) {
                    Ok(n) => n,
                    Err(_) if matches!(r.op, Fcall | FcallRo) => {
                        return Reply::error("ERR Bad number of keys provided");
                    }
                    Err(e) => return Reply::error(e),
                };
                if n < 0 {
                    return Reply::error("ERR Number of keys can't be negative");
                }
                if n as u64 > (a.len() - 2) as u64 {
                    return Reply::error("ERR Number of keys can't be greater than number of args");
                }
                let src = match r.op {
                    Fcall | FcallRo => None,
                    Eval | EvalRo => {
                        if let Err(e) = self.cache_script(&a[0]) {
                            return Reply::error(e);
                        }
                        Some(a[0].clone())
                    }
                    _ => match self.scripts.get(a[0].to_ascii_lowercase().as_slice()) {
                        Some(src) => Some(src.clone()),
                        None => {
                            return Reply::error("NOSCRIPT No matching script. Please use EVAL.");
                        }
                    },
                };
                let free = match (src.as_ref(), self.tenant_remaining()) {
                    (None, free) => Some(free.unwrap_or(u64::MAX).min(self.script_headroom())),
                    (_, free) => free,
                };
                let acknowledgements = scripts::Acknowledgements {
                    replicas: self.replication.count(s.last_replication, false),
                    durable: self.replication.count(s.last_replication, true),
                    local: self.locally_synced(s.last_journal),
                    journal: self.journal.is_some(),
                };
                let can_publish = !self.dbs[s.db].in_transaction();
                let (dbs, selected) = if self.cluster.is_some() {
                    (std::slice::from_mut(&mut self.dbs[s.db]), 0)
                } else {
                    (&mut self.dbs[..functions::CATALOG_DB], s.db)
                };
                let call = scripts::Call {
                    admin: &mut self.admin,
                    hub: can_publish.then_some(&self.hub),
                    declared_only: false,
                    free,
                    dbs,
                    selected,
                    no_touch: s.no_touch,
                    acknowledgements,
                    running: &self.running,
                    acl: self.acl.clone(),
                    rate: self.tenant_rate.clone(),
                    user: s.user.clone(),
                    addr: s.addr,
                    op: r.op,
                    argv: a,
                    nkeys: n as usize,
                    now,
                    readonly: matches!(r.op, EvalRo | EvalshaRo | FcallRo),
                };
                match src {
                    Some(src) => scripts::run(call, &src)
                        .unwrap_or_else(|e| Reply::Error(format!("ERR script: {e}"))),
                    None => self.functions.invoke(call).unwrap_or_else(Reply::Error),
                }
            }
            _ => self.dbs[s.db]
                .run(r.op, a, now)
                .unwrap_or_else(Reply::error),
        }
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
        if !s.authed && !matches!(op, Auth | Hello | Quit) {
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
            return smallvec::smallvec![Reply::error("ERR command not allowed in subscribed mode")];
        }
        let now = if self.admin.monitors.is_empty() && self.cluster.is_none() {
            now
        } else {
            self.now()
        };
        if self.readonly_replica(op, a) {
            if s.queue.is_some() {
                s.dirty = true;
            }
            return smallvec::smallvec![Reply::error(
                "READONLY You can't write against a read only replica.",
            )];
        }
        let reply = match op {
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
            Discard | Exec if s.queue.is_none() => {
                Reply::error("ERR EXEC or DISCARD without MULTI")
            }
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
                } else if invalid {
                    Reply::NullArray
                } else if commands
                    .iter()
                    .any(|r| self.readonly_replica(r.op, &r.args))
                {
                    Reply::error("READONLY You can't write against a read only replica.")
                } else if self.queue_oom(s) && commands.iter().any(|cmd| queue_allocates(cmd.op)) {
                    Reply::error(
                        "EXECABORT OOM command not allowed when used memory > 'maxmemory'.",
                    )
                } else if s.rollback {
                    self.atomic(s, &commands, now)
                } else if self.replication.has_redis_readers() {
                    self.exec_for_redis(s, &commands, now)
                } else {
                    Reply::Array(commands.iter().map(|r| self.command(s, r, now)).collect())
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
                        | Save
                        | Bgsave
                        | Cluster
                        | Rvcluster
                        | Asking
                        | Readonly
                        | Readwrite
                        | Rvtrigger
                        | Sync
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
    fn execute(
        &mut self,
        s: &mut Session,
        r: &mut Request,
    ) -> (Replies, Option<blocking::Waiting>) {
        if let Some(reply) = self.execute_simple(s, r.op, &r.args) {
            return (smallvec::smallvec![reply], None);
        }
        self.execute_full(s, r)
    }
    fn execute_full(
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
        let now = self.now();
        let observed = self.admin.begin(s, r, now);
        let stream_revision = self
            .replication
            .has_redis_readers()
            .then(|| self.dbs[initial].data.revision);
        self.tracking_writer = Some(s.id);
        let replies = self.dispatch(s, r, now);
        let finished = Instant::now();
        self.admin.observe_client(s, op, finished);
        if !arity(op, r.args.len()) || !s.authed && !matches!(op, Op::Hello | Op::Auth | Op::Quit) {
            self.admin.reject(op, &r.args);
        } else {
            self.admin.finish(
                observed,
                r,
                finished,
                replies.iter().any(|reply| reply.error_message().is_some()),
            );
        }
        let now = self.epoch + finished.duration_since(self.started).as_millis() as i64;
        let mut completed = self.wake_waiters(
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
        );
        if stream_revision.is_some() {
            if !completed.is_empty() {
                self.replication.discard_redis_batch();
            } else if matches!(op, Op::Flushall | Op::Flushdb | Op::Swapdb)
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
                .redis_hint(initial, r, reply, self.dbs[initial].lazy_server_del);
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
        (replies, None)
    }
    fn unwatch(&mut self, s: &mut Session) {
        for (i, k, token) in s.watches.drain(..) {
            drop(token);
            self.dbs[i].release_watch(&k);
        }
    }
}
type Replies = smallvec::SmallVec<[Reply; 1]>;

struct Session {
    no_touch: bool,
    reply_off: bool,
    skip_next: bool,
    asking: bool,
    addr: std::net::SocketAddr,
    last_journal: u64,
    last_replication: u64,
    replication_stream: Option<replication::SessionTransfer>,
    id: u64,
    db: usize,
    format: Format,
    name: Option<Bytes>,
    authed: bool,
    user: Bytes,
    quit: bool,
    members: Membership,
    peer: Peer,
    watches: Vec<(usize, Bytes, Arc<AtomicBool>)>,
    queue: Option<Vec<Request>>,
    queued_bytes: usize,
    dirty: bool,
    rollback: bool,
}
fn queue_allocates(op: Op) -> bool {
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
            | Copy
    )
}
fn bounds(op: Op) -> (usize, usize) {
    use Op::*;
    let any = usize::MAX;
    match op {
        Cluster | Rvcluster => (1, any),
        Asking | Readonly | Readwrite => (0, 0),
        Move | Pfdebug | Swapdb => (2, 2),
        Pfselftest => (0, 0),
        Ping => (0, 1),
        Spop | Srandmember => (1, 2),
        Hrandfield => (1, 3),
        Randomkey => (0, 0),
        Multi => (0, 1),
        Rvget => (1, 1),
        Rvlease => (2, 2),
        Rvvalidate => (3, any),
        Rvcas => (5, any),
        Flushall | Flushdb => (0, 1),
        Config | Slowlog | Latency | Debug => (1, any),
        Xadd => (4, any),
        Xlen => (1, 1),
        Sort | SortRo => (1, any),
        Xrange | Xrevrange | Xtrim | Xread | Xack => (3, any),
        Xdel | Xsetid | Xinfo | Xgroup | Xpending => (2, any),
        Xreadgroup => (6, any),
        Xclaim | Xautoclaim | Xackdel => (5, any),
        Xdelex => (4, any),
        Rvelemrev => (2, 2),
        Tscreate | Tsalter | Tsqueryindex => (1, any),
        Bfreserve | Bfinsert => (3, any),
        Rvcrdt => (2, any),
        Rvcrdtread => (2, 2),
        Rvcrdtpage => (1, 2),
        Bfadd | Bfexists | Bfscandump => (2, 2),
        Bfmadd | Bfmexists => (2, any),
        Bfcard => (1, 1),
        Bfinfo => (1, 2),
        Bfloadchunk => (3, 3),
        Cfreserve => (2, any),
        Cfadd => (2, 2),
        Cfaddnx => (2, 2),
        Cfexists => (2, 2),
        Cfmexists => (2, any),
        Cfcount => (2, 2),
        Cfdel => (2, 2),
        Cfinsert => (3, any),
        Cfinsertnx => (3, any),
        Cfinfo => (1, 1),
        Cfscandump => (2, 2),
        Cfloadchunk => (3, 3),
        Cfcompact => (1, 1),
        Topkreserve => (2, 5),
        Tdigestcreate => (1, 3),
        Tdigestreset => (1, 1),
        Tdigestadd => (2, any),
        Tdigestmerge => (3, any),
        Tdigestmin => (1, 1),
        Tdigestmax => (1, 1),
        Tdigestinfo => (1, 1),
        Tdigestrank => (2, any),
        Tdigestrevrank => (2, any),
        Tdigestbyrank => (2, any),
        Tdigestbyrevrank => (2, any),
        Tdigestquantile => (2, any),
        Tdigestcdf => (2, any),
        Tdigesttrimmedmean => (3, 3),
        Vadd => (4, any),
        Vrem => (2, 2),
        Vsetattr => (3, 3),
        Vgetattr => (2, 2),
        Vcard => (1, 1),
        Vdim => (1, 1),
        Vinfo => (1, 1),
        Vemb => (2, 3),
        Vsim => (3, any),
        Vlinks => (2, 3),
        Vismember => (2, 2),
        Vrandmember => (1, 2),
        Vrange => (3, 4),
        Topkadd => (2, any),
        Topkincrby => (3, any),
        Topkcount => (2, any),
        Topkquery => (2, any),
        Topklist => (1, 2),
        Topkinfo => (1, 1),
        Cmsinitbydim | Cmsinitbyprob => (3, 3),
        Cmsincrby | Cmsmerge => (3, any),
        Cmsquery => (2, any),
        Cmsinfo => (1, 1),
        Tsget | Tsinfo => (1, 2),
        Tsadd | Tsmadd | Tsrange | Tsrevrange => (3, any),
        Tsincrby | Tsdecrby | Tsmget => (2, any),
        Tsmrange | Tsmrevrange => (4, any),
        Tsdel => (3, 3),
        Tscreaterule => (5, 6),
        Tsdeleterule => (2, 2),
        Jsonget | Jsondebug => (1, any),
        Jsonset => (3, 4),
        Jsonmget => (2, any),
        Jsonmset | Jsonarrappend => (3, any),
        Jsonarrinsert => (4, any),
        Jsonmerge | Jsonnumincrby | Jsonnummultby | Jsonnumpowby => (3, 3),
        Jsontype | Jsondel | Jsonforget | Jsonclear | Jsontoggle | Jsonstrlen | Jsonarrlen
        | Jsonobjkeys | Jsonobjlen | Jsonresp => (1, 2),
        Jsonarrpop => (1, 3),
        Jsonstrappend => (2, 3),
        Jsonarrtrim => (4, 4),
        Jsonarrindex => (3, 5),
        Rvelemsnapshot => (1, 1),
        Rvelemchanges => (4, 4),
        Hexpire | Hpexpire | Hexpireat | Hpexpireat | Hsetex => (5, any),
        Httl | Hpttl | Hexpiretime | Hpexpiretime | Hpersist | Hgetex | Hgetdel => (4, any),
        Info => (0, any),
        Rvbackup => (0, 3),
        Memory | ObjectInfo => (1, any),
        Rvhotkeys | Rvbigkeys => (1, 1),
        Dump => (1, 1),
        Restore => (3, any),
        Ftcreate => (4, any),
        Ftalter => (5, any),
        Ftdropindex => (1, 2),
        Ftsearch => (2, any),
        Ftinfo => (1, 1),
        Ftlist => (0, 0),
        Fttagvals => (2, 2),
        Function | Acl | Rvwasm | Rvtrigger => (1, any),
        Rvext | RvextRo => (2, any),
        Fcall | FcallRo | EvalRo | EvalshaRo | Rvwcall | RvwcallRo => (2, any),
        Bgsave => (0, 1),
        Sync | Role | Rvreplrev => (0, 0),
        Wait | Replicaof => (2, 2),
        Rvwaitrev => (3, 3),
        Rvrepl => (1, 131),
        Get | Getdel | Ttl | Pttl | Persist | Type | Hgetall | Hkeys | Hvals | Hlen | Smembers
        | Scard | Incr | Decr | Select | Echo | Strlen | Keys | Expiretime | Pexpiretime => (1, 1),
        Set => (2, any),
        Setnx | Getset | Append | Hget | Hexists | Sismember | Incrby | Decrby | Publish => (2, 2),
        Rvsnapshot => (0, 2),
        Rvchanges => (3, 5),
        Spublish => (2, 2),
        Ssubscribe => (1, any),
        Sunsubscribe => (0, any),
        Waitaof => (3, 3),
        Expire | Pexpire | Expireat | Pexpireat => (2, 4),
        Hsetnx | Hincrby | Setex | Psetex => (3, 3),
        Hset | Hmset => (3, any),
        Hdel | Hmget | Sadd | Srem | Eval | Evalsha | Hscan | Sscan => (2, any),
        Msetnx | Mset => (2, any),
        Getex => (1, 3),
        Mget | Del | Unlink | Exists | Touch | Subscribe | Psubscribe | Watch | Script | Client
        | Pubsub | Scan => (1, any),
        Auth => (1, 2),
        Hello | Command | Unsubscribe | Punsubscribe => (0, any),
        Lpush | Rpush | Lpushx | Rpushx | Blpop | Brpop | Lpos => (2, any),
        Lpop | Rpop => (1, 2),
        Lrange | Ltrim | Lrem | Lset | Brpoplpush => (3, 3),
        Llen => (1, 1),
        Lindex | Rpoplpush => (2, 2),
        Linsert | Lmove => (4, 4),
        Blmove => (5, 5),
        Lmpop => (3, any),
        Blmpop => (4, any),
        Zadd | Zunionstore | Zinterstore | Zdiffstore => (3, any),
        Zincrby | Zcount | Zlexcount | Zremrangebyrank | Zremrangebyscore | Zremrangebylex => {
            (3, 3)
        }
        Zscore => (2, 2),
        Zrank | Zrevrank => (2, 3),
        Zmscore | Zrem | Bzpopmin | Bzpopmax | Zunion | Zinter | Zdiff | Zintercard => (2, any),
        Zcard => (1, 1),
        Zrange | Zrevrange | Zrangebyscore | Zrevrangebyscore | Zrangebylex | Zrevrangebylex => {
            (3, any)
        }
        Zrangestore => (4, any),
        Zpopmin | Zpopmax => (1, 2),
        Zscan => (2, any),
        Zrandmember => (1, 3),
        Zmpop => (3, any),
        Bzmpop => (4, any),
        Substr | Getrange | Setrange | Hincrbyfloat | Smove | Setbit => (3, 3),
        Incrbyfloat | Hstrlen | Rename | Renamenx | Getbit => (2, 2),
        Copy | Lcs | Bitpos => (2, any),
        Sunion | Sinter | Sdiff | Bitfield | BitfieldRo => (1, any),
        Sunionstore | Sinterstore | Sdiffstore | Sintercard | Smismember => (2, any),
        Bitop => (3, any),
        Bitcount => (1, any),
        Pfadd | Pfcount | Pfmerge => (1, any),
        Geoadd | Georadiusbymember | GeoradiusbymemberRo => (4, any),
        Geopos | Geohash => (1, any),
        Geodist => (3, 4),
        Geosearch => (6, any),
        Geosearchstore => (7, any),
        Georadius | GeoradiusRo => (5, any),
        _ => (0, 0),
    }
}
fn arity_reply(op: Op) -> Reply {
    Reply::Error(format!(
        "ERR wrong number of arguments for '{}' command",
        op.name().to_ascii_lowercase()
    ))
}
fn arity(op: Op, n: usize) -> bool {
    let (min, max) = bounds(op);
    (min..=max).contains(&n)
        && match op {
            Op::Mset | Op::Msetnx => n.is_multiple_of(2),
            Op::Hset | Op::Hmset => !n.is_multiple_of(2),
            Op::Rvsnapshot => n == 0 || n == 2,
            Op::Rvchanges => n == 3 || n == 5,
            Op::Rvvalidate => !n.is_multiple_of(2),
            _ => true,
        }
}
fn read_only(op: Op) -> bool {
    use Op::*;
    matches!(
        op,
        EvalRo
            | EvalshaRo
            | FcallRo
            | RvwcallRo
            | RvextRo
            | Ping
            | Echo
            | Time
            | Get
            | Mget
            | Strlen
            | Getrange
            | Substr
            | Lcs
            | Ttl
            | Pttl
            | Expiretime
            | Pexpiretime
            | Exists
            | Touch
            | Type
            | Keys
            | Scan
            | Dbsize
            | Hget
            | Hgetall
            | Hkeys
            | Hvals
            | Hmget
            | Randomkey
            | Srandmember
            | Hrandfield
            | Hexists
            | Hlen
            | Hscan
            | Hstrlen
            | Smembers
            | Sismember
            | Smismember
            | Scard
            | Sscan
            | Sunion
            | Sinter
            | Sdiff
            | Sintercard
            | Lrange
            | Llen
            | Lindex
            | Lpos
            | Xlen
            | Xrange
            | Xrevrange
            | Xread
            | Xinfo
            | Xpending
            | Zscore
            | Zmscore
            | Zcard
            | Zrank
            | Zrevrank
            | Zrange
            | Zrevrange
            | Zrangebyscore
            | Zrevrangebyscore
            | Zrangebylex
            | Zrevrangebylex
            | Zcount
            | Zlexcount
            | Zunion
            | Zinter
            | Zdiff
            | Zintercard
            | Zscan
            | Zrandmember
            | Geodist
            | Geohash
            | Geopos
            | Geosearch
            | GeoradiusRo
            | GeoradiusbymemberRo
            | Getbit
            | Bitcount
            | Bitpos
            | BitfieldRo
            | Pfcount
            | Rvrev
            | Rvget
            | Tsget
            | Bfexists
            | Bfmexists
            | Bfcard
            | Bfinfo
            | Rvcrdtread
            | Rvcrdtpage
            | Bfscandump
            | Cfexists
            | Cfmexists
            | Cfcount
            | Cfinfo
            | Cfscandump
            | Topkquery
            | Topkcount
            | Tdigestmin
            | Tdigestmax
            | Tdigestinfo
            | Tdigestrank
            | Tdigestrevrank
            | Tdigestbyrank
            | Tdigestbyrevrank
            | Tdigestquantile
            | Tdigestcdf
            | Tdigesttrimmedmean
            | Vgetattr
            | Vcard
            | Vdim
            | Vinfo
            | Vemb
            | Vsim
            | Vlinks
            | Vismember
            | Vrandmember
            | Vrange
            | Topkinfo
            | Topklist
            | Cmsquery
            | Cmsinfo
            | Tsrange
            | Tsrevrange
            | Tsinfo
            | Ftsearch
            | Ftlist
            | Fttagvals
            | Ftinfo
            | Tsqueryindex
            | Tsmget
            | Tsmrange
            | Tsmrevrange
            | Jsonget
            | Jsonmget
            | Jsontype
            | Jsonstrlen
            | Jsonarrlen
            | Jsonarrindex
            | Jsonobjkeys
            | Jsonobjlen
            | Jsonresp
            | Jsondebug
            | Rvelemrev
            | Rvelemsnapshot
            | Rvelemchanges
            | Httl
            | Hpttl
            | Hexpiretime
            | Hpexpiretime
            | SortRo
            | Dump
            | Memory
            | ObjectInfo
            | Rvhotkeys
            | Rvbigkeys
            | Rvvalidate
            | Rvchanges
            | Rvsnapshot
            | Info
            | Command
            | Lastsave
            | Pubsub
    )
}
fn subcommand_help(parent: &str) -> Reply {
    Reply::Array(
        acl::STAT_NAMES
            .iter()
            .filter_map(|name| {
                let (root, sub) = name.split_once('|')?;
                (root == parent).then(|| Reply::Status(sub.to_ascii_uppercase()))
            })
            .collect(),
    )
}
fn command_info(op: Op) -> Reply {
    if op == Op::Unknown {
        return Reply::Null;
    }
    let (lo, hi) = bounds(op);
    let arity = (lo + 1) as i64;
    let name = op.name().to_ascii_lowercase();
    let (movable, first, last, step, categories) = acl::keys::legacy(op, &name);
    let mut flags = Vec::new();
    if read_only(op) {
        flags.push(Reply::text("readonly"));
    } else if categories.contains(&"write") {
        flags.push(Reply::text("write"));
    }
    if movable {
        flags.push(Reply::text("movablekeys"));
    }
    Reply::Array(vec![
        Reply::Bulk(name.into()),
        Reply::Int(if lo == hi { arity } else { -arity }),
        Reply::Array(flags),
        Reply::Int(first),
        Reply::Int(last),
        Reply::Int(step),
        Reply::Array(
            categories
                .into_iter()
                .map(|c| Reply::Bulk(format!("@{c}").into()))
                .collect(),
        ),
        Reply::Array(vec![]),
        Reply::Array(vec![]),
        Reply::Array(vec![]),
    ])
}
