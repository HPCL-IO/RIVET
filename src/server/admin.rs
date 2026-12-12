use super::{
    Config, Engine, Op, Reply, Request, Session,
    db::{SYNTAX, eq, glob, integer},
    persist,
    pubsub::Peer,
};
use bytes::Bytes;
mod clients;
mod credentials;
pub(super) mod output;
pub(super) use clients::Buffers;
pub(super) use credentials::Secret;
mod error_stats;
mod timings;
pub(super) use error_stats::ErrorStats;
use std::{
    collections::{HashMap, VecDeque},
    fmt::Write as _,
    io::{self, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Clone)]
struct Settings {
    credentials: credentials::Credentials,
    listen_port: Option<u16>,
    client_limit: Option<usize>,
    query_limit: usize,
    bulk_limit: usize,
    backlog: usize,
    clients_memory: (u64, bool),
    output_limits: output::Limits,
    samples: usize,
    load_delay_us: u32,
    diskless: bool,
    diskless_delay: u32,
    hz: u32,
    snapshot_delay_us: i32,
    save: Vec<(Duration, u64)>,
    memory: u64,
    policy: &'static str,
    replica: Option<Option<(String, u16)>>,
    tracking_limit: usize,
    slow_us: i64,
    slow_limit: usize,
    latency_ms: u64,
    script_busy_ms: u64,
    script_timeout_ms: Option<u64>,
    script_heap: u64,
    serve_stale: bool,
    min_replicas: usize,
    max_replica_lag: u64,
    latency_tracking: bool,
    lazy_server_del: bool,
    notifications: String,
    stream_node_entries: usize,
    hll_sparse_bytes: usize,
    ping_period: u32,
    list: super::db::list::Limits,
    zset: super::db::sorted::Limits,
    collections: super::db::compact::Limits,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            listen_port: None,
            credentials: Default::default(),
            client_limit: None,
            bulk_limit: if super::redis_compat() {
                super::wire::MAX_REDIS_BULK
            } else {
                super::wire::MAX_FRAME
            },
            query_limit: if super::redis_compat() {
                1 << 30
            } else {
                16 << 20
            },
            backlog: super::replication::DEFAULT_BACKLOG,
            clients_memory: (0, false),
            output_limits: Default::default(),
            samples: if super::redis_compat() { 5 } else { 0 },
            load_delay_us: 0,
            diskless: true,
            diskless_delay: 0,
            hz: 10,
            snapshot_delay_us: 0,
            save: vec![(Duration::from_secs(60), 0)],
            memory: 0,
            policy: "noeviction",
            replica: None,
            tracking_limit: 1_000_000,
            slow_us: 10000,
            slow_limit: 128,
            latency_ms: 0,
            script_busy_ms: 5000,
            script_timeout_ms: None,
            script_heap: 64 * 1024 * 1024,
            serve_stale: true,
            min_replicas: 0,
            max_replica_lag: 10,
            latency_tracking: true,
            lazy_server_del: false,
            notifications: String::new(),
            stream_node_entries: 100,
            hll_sparse_bytes: 3000,
            ping_period: 10,
            list: Default::default(),
            zset: Default::default(),
            collections: Default::default(),
        }
    }
}
impl Settings {
    fn set(&mut self, name: &[u8], raw: &[u8]) -> Result<(), &'static str> {
        if eq(name, b"daemonize") {
            return Err("ERR can't set immutable config");
        }
        if eq(name, b"repl-diskless-sync") {
            self.diskless = if eq(raw, b"yes") {
                true
            } else if eq(raw, b"no") {
                false
            } else {
                return Err(SYNTAX);
            };
            return Ok(());
        }
        if eq(name, b"repl-diskless-sync-delay") {
            self.diskless_delay = u32::try_from(integer(raw)?)
                .ok()
                .filter(|v| *v <= 3600)
                .ok_or(SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"port") {
            self.listen_port = Some(u16::try_from(integer(raw)?).map_err(|_| SYNTAX)?);
            return Ok(());
        }
        if eq(name, b"client-output-buffer-limit") {
            return self.output_limits.update(raw);
        }
        if eq(name, b"maxmemory-clients") {
            self.clients_memory = if let Some(percent) = raw.strip_suffix(b"%") {
                let percent = u64::try_from(integer(percent)?).map_err(|_| SYNTAX)?;
                if percent > 100 {
                    return Err("ERR percentage argument must be less or equal to 100");
                }
                (percent, true)
            } else {
                (super::memory::size_limit(raw)?, false)
            };
            return Ok(());
        }
        if eq(name, b"maxmemory-samples") {
            self.samples = usize::try_from(integer(raw)?)
                .ok()
                .filter(|v| *v <= i32::MAX as usize && (*v > 0 || !super::redis_compat()))
                .ok_or(SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"key-load-delay") {
            self.load_delay_us = u32::try_from(integer(raw)?)
                .ok()
                .filter(|n| *n <= 10_000)
                .ok_or("ERR key-load-delay must be between 0 and 10000 microseconds")?;
            return Ok(());
        }
        if eq(name, b"maxclients") {
            self.client_limit = Some(
                usize::try_from(integer(raw)?)
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or(SYNTAX)?,
            );
            return Ok(());
        }
        if eq(name, b"proto-max-bulk-len") {
            let limit = usize::try_from(super::memory::size_limit(raw)?).map_err(|_| SYNTAX)?;
            if !(1 << 20..=super::wire::MAX_REDIS_BULK).contains(&limit)
                || !super::redis_compat() && limit != super::wire::MAX_FRAME
            {
                return Err("ERR bulk length outside the supported range");
            }
            self.bulk_limit = limit;
            return Ok(());
        }
        if eq(name, b"client-query-buffer-limit") || eq(name, b"repl-backlog-size") {
            let limit = usize::try_from(super::memory::size_limit(raw)?)
                .ok()
                .filter(|v| *v > 0 && *v <= isize::MAX as usize)
                .ok_or(SYNTAX)?;
            if eq(name, b"client-query-buffer-limit") {
                if limit
                    > if super::redis_compat() {
                        1 << 30
                    } else {
                        super::wire::MAX_FRAME
                    }
                {
                    return Err("ERR query buffer exceeds the supported frame size");
                }
                self.query_limit = limit;
            } else {
                self.backlog = limit.max(16384);
            }
            return Ok(());
        }
        if eq(name, b"save") {
            let words: Vec<_> = raw
                .split(u8::is_ascii_whitespace)
                .filter(|s| !s.is_empty())
                .collect();
            let pairs = words.chunks_exact(2);
            if !pairs.remainder().is_empty() {
                return Err(SYNTAX);
            }
            let mut rules = Vec::with_capacity(pairs.len());
            for pair in pairs {
                let seconds = integer(pair[0])?;
                let changes = u64::try_from(integer(pair[1])?).map_err(|_| SYNTAX)?;
                if seconds <= 0 {
                    return Err(SYNTAX);
                }
                rules.push((Duration::from_secs(seconds as u64), changes));
            }
            self.save = rules;
            return Ok(());
        }
        if eq(name, b"notify-keyspace-events") {
            self.notifications = super::notifications::flags(raw)?;
            return Ok(());
        }
        if eq(name, b"maxmemory") {
            self.memory = super::memory::size_limit(raw)?;
            return Ok(());
        }
        if eq(name, b"maxmemory-policy") {
            self.policy = super::memory::POLICIES
                .iter()
                .copied()
                .find(|v| eq(raw, v.as_bytes()))
                .ok_or(SYNTAX)?;
            return Ok(());
        }
        let stale = eq(name, b"replica-serve-stale-data") || eq(name, b"slave-serve-stale-data");
        if eq(name, b"latency-tracking") || eq(name, b"lazyfree-lazy-server-del") || stale {
            let value = if eq(raw, b"yes") {
                true
            } else if eq(raw, b"no") {
                false
            } else {
                return Err(SYNTAX);
            };
            if eq(name, b"latency-tracking") {
                self.latency_tracking = value
            } else if stale {
                self.serve_stale = value
            } else {
                self.lazy_server_del = value
            }
            return Ok(());
        }
        if eq(name, b"hash-max-listpack-value") || eq(name, b"hash-max-ziplist-value") {
            let size = super::memory::size_limit(raw)?;
            self.collections.hash_value =
                usize::try_from(i64::try_from(size).map_err(|_| SYNTAX)?).map_err(|_| SYNTAX)?;
            return Ok(());
        }
        let val = integer(raw)?;
        if eq(name, b"hz") {
            self.hz = u32::try_from(val)
                .ok()
                .filter(|v| (1..=500).contains(v))
                .ok_or(SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"rdb-key-save-delay") {
            self.snapshot_delay_us = i32::try_from(val)
                .ok()
                .filter(|&v| super::redis_compat() || (0..=10_000_000).contains(&v))
                .ok_or("ERR rdb-key-save-delay is outside the permitted range")?;
            return Ok(());
        }
        if eq(name, b"stream-node-max-entries") {
            self.stream_node_entries = usize::try_from(val).map_err(|_| SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"hll-sparse-max-bytes") {
            self.hll_sparse_bytes = usize::try_from(val).map_err(|_| SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"repl-ping-replica-period") || eq(name, b"repl-ping-slave-period") {
            self.ping_period = u32::try_from(val).ok().filter(|n| *n > 0).ok_or(SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"list-max-listpack-size") || eq(name, b"list-max-ziplist-size") {
            self.list.fill = i32::try_from(val).map_err(|_| SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"list-compress-depth") {
            self.list.depth = u32::try_from(val).map_err(|_| SYNTAX)?;
            return Ok(());
        }
        if eq(name, b"hash-max-listpack-entries") || eq(name, b"hash-max-ziplist-entries") {
            self.collections.hash_entries = usize::try_from(val).map_err(|_| SYNTAX)?
        } else if eq(name, b"set-max-listpack-entries") {
            self.collections.set_entries = usize::try_from(val).map_err(|_| SYNTAX)?
        } else if eq(name, b"set-max-listpack-value") {
            self.collections.set_value = usize::try_from(val).map_err(|_| SYNTAX)?
        } else if eq(name, b"set-max-intset-entries") {
            self.collections.set_integers = usize::try_from(val).map_err(|_| SYNTAX)?
        } else if eq(name, b"zset-max-listpack-entries") || eq(name, b"zset-max-ziplist-entries") {
            self.zset.entries = usize::try_from(val).map_err(|_| SYNTAX)?;
        } else if eq(name, b"zset-max-listpack-value") || eq(name, b"zset-max-ziplist-value") {
            self.zset.value = usize::try_from(val).map_err(|_| SYNTAX)?;
        } else if eq(name, b"slowlog-log-slower-than") {
            self.slow_us = val;
        } else if eq(name, b"tracking-table-max-keys") {
            self.tracking_limit = usize::try_from(val).map_err(|_| SYNTAX)?;
        } else if eq(name, b"slowlog-max-len") {
            self.slow_limit = usize::try_from(val).map_err(|_| SYNTAX)?;
        } else if eq(name, b"min-replicas-to-write") || eq(name, b"min-slaves-to-write") {
            self.min_replicas = usize::try_from(val).map_err(|_| SYNTAX)?;
        } else if eq(name, b"min-replicas-max-lag") || eq(name, b"min-slaves-max-lag") {
            self.max_replica_lag = u64::try_from(val).map_err(|_| SYNTAX)?;
        } else if eq(name, b"rivet-script-timeout-ms") {
            if !(1..=30_000).contains(&val) {
                return Err(SYNTAX);
            }
            self.script_timeout_ms = Some(val as u64);
        } else if eq(name, b"rivet-script-heap-bytes") {
            if !(1_048_576..=67_108_864).contains(&val) {
                return Err(SYNTAX);
            }
            self.script_heap = val as u64;
        } else if eq(name, b"busy-reply-threshold") || eq(name, b"lua-time-limit") {
            self.script_busy_ms = u64::try_from(val).map_err(|_| SYNTAX)?;
        } else if eq(name, b"latency-monitor-threshold") {
            self.latency_ms = u64::try_from(val).map_err(|_| SYNTAX)?;
        } else {
            return Err("ERR unsupported or immutable configuration parameter");
        }
        Ok(())
    }
    fn values(&self) -> [(&'static str, String); 38] {
        [
            (
                "repl-diskless-sync",
                if self.diskless { "yes" } else { "no" }.into(),
            ),
            ("repl-diskless-sync-delay", self.diskless_delay.to_string()),
            (
                "maxmemory-clients",
                format!(
                    "{}{}",
                    self.clients_memory.0,
                    if self.clients_memory.1 { "%" } else { "" }
                ),
            ),
            ("maxmemory-samples", self.samples.to_string()),
            ("client-query-buffer-limit", self.query_limit.to_string()),
            ("client-output-buffer-limit", self.output_limits.to_string()),
            ("proto-max-bulk-len", self.bulk_limit.to_string()),
            ("repl-backlog-size", self.backlog.to_string()),
            ("hz", self.hz.to_string()),
            ("rdb-key-save-delay", self.snapshot_delay_us.to_string()),
            (
                "save",
                self.save
                    .iter()
                    .map(|(interval, changes)| format!("{} {changes}", interval.as_secs().max(1)))
                    .collect::<Vec<_>>()
                    .join(" "),
            ),
            (
                "latency-tracking",
                if self.latency_tracking { "yes" } else { "no" }.to_owned(),
            ),
            ("notify-keyspace-events", self.notifications.clone()),
            (
                "lazyfree-lazy-server-del",
                if self.lazy_server_del { "yes" } else { "no" }.to_owned(),
            ),
            (
                "stream-node-max-entries",
                self.stream_node_entries.to_string(),
            ),
            ("hll-sparse-max-bytes", self.hll_sparse_bytes.to_string()),
            ("repl-ping-replica-period", self.ping_period.to_string()),
            ("list-max-listpack-size", self.list.fill.to_string()),
            ("list-compress-depth", self.list.depth.to_string()),
            (
                "hash-max-listpack-entries",
                self.collections.hash_entries.to_string(),
            ),
            (
                "hash-max-listpack-value",
                self.collections.hash_value.to_string(),
            ),
            (
                "set-max-listpack-entries",
                self.collections.set_entries.to_string(),
            ),
            (
                "set-max-listpack-value",
                self.collections.set_value.to_string(),
            ),
            (
                "set-max-intset-entries",
                self.collections.set_integers.to_string(),
            ),
            ("zset-max-listpack-entries", self.zset.entries.to_string()),
            ("zset-max-listpack-value", self.zset.value.to_string()),
            ("maxmemory", self.memory.to_string()),
            ("maxmemory-policy", self.policy.to_owned()),
            ("slowlog-log-slower-than", self.slow_us.to_string()),
            ("tracking-table-max-keys", self.tracking_limit.to_string()),
            ("slowlog-max-len", self.slow_limit.to_string()),
            ("latency-monitor-threshold", self.latency_ms.to_string()),
            ("busy-reply-threshold", self.script_busy_ms.to_string()),
            (
                "replica-serve-stale-data",
                if self.serve_stale { "yes" } else { "no" }.to_owned(),
            ),
            ("min-replicas-to-write", self.min_replicas.to_string()),
            ("min-replicas-max-lag", self.max_replica_lag.to_string()),
            ("rivet-script-heap-bytes", self.script_heap.to_string()),
            (
                "rivet-script-timeout-ms",
                self.script_timeout_ms.unwrap_or(1500).to_string(),
            ),
        ]
    }
    fn load(path: &Path, mut config: Self) -> io::Result<Self> {
        let mut file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(config),
            Err(e) => return Err(e),
        };
        use std::io::Read;
        let mut text = zeroize::Zeroizing::new(String::new());
        file.read_to_string(&mut text)?;
        let mut schedules = None;
        for line in text.lines() {
            if let Some((key, _)) = line.trim_start().split_once(char::is_whitespace)
                && let Some(i) = credentials::Credentials::index(key.as_bytes())
            {
                if !super::redis_compat() {
                    return Err(io::Error::other(
                        "service credential settings require Redis compatibility mode",
                    ));
                }
                let words = super::wire::split_arguments(Bytes::copy_from_slice(line.as_bytes()))?;
                let [_, value] = words.as_slice() else {
                    return Err(io::Error::other("invalid service credential directive"));
                };
                config.credentials.set(i, value).map_err(io::Error::other)?;
                continue;
            }
            let line = line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let mut words = line.split_ascii_whitespace();
            let key = words.next().unwrap();
            if key.eq_ignore_ascii_case("client-output-buffer-limit") {
                config
                    .output_limits
                    .update(line[key.len()..].trim().as_bytes())
                    .map_err(io::Error::other)?;
                continue;
            }
            if key.eq_ignore_ascii_case("save") {
                let raw = line[key.len()..].trim();
                let raw = raw
                    .strip_prefix('"')
                    .and_then(|v| v.strip_suffix('"'))
                    .unwrap_or(raw);
                config
                    .set(b"save", raw.as_bytes())
                    .map_err(io::Error::other)?;
                let rules = schedules.get_or_insert_with(Vec::new);
                if config.save.is_empty() {
                    rules.clear();
                } else {
                    rules.append(&mut config.save);
                }
                continue;
            }
            let val = words
                .next()
                .ok_or_else(|| io::Error::other("missing configuration value"))?;
            if key.eq_ignore_ascii_case("replicaof") {
                let port = words
                    .next()
                    .ok_or_else(|| io::Error::other("missing primary port"))?;
                if words.next().is_some() {
                    return Err(io::Error::other("unexpected replicaof argument"));
                }
                config.replica = Some(
                    if val.eq_ignore_ascii_case("NO") && port.eq_ignore_ascii_case("ONE") {
                        None
                    } else {
                        Some((val.to_owned(), port.parse().map_err(io::Error::other)?))
                    },
                );
                continue;
            }
            if words.next().is_some() {
                return Err(io::Error::other("unexpected configuration argument"));
            }
            if let Some(name) = key.strip_prefix("rivet-secret-") {
                if !super::redis_compat() {
                    return Err(io::Error::other(
                        "saved credentials require Redis compatibility mode",
                    ));
                }
                config.credentials.load(name, val)?;
                continue;
            }
            config
                .set(
                    key.as_bytes(),
                    if val == "\"\"" { b"" } else { val.as_bytes() },
                )
                .map_err(io::Error::other)?;
        }
        if let Some(rules) = schedules {
            config.save = rules;
        }
        #[cfg(unix)]
        if config.credentials.present() {
            use std::os::unix::fs::PermissionsExt;
            if file.metadata()?.permissions().mode() & 0o077 != 0 {
                return Err(io::Error::other(
                    "configuration containing credentials must be private to its owner",
                ));
            }
        }
        Ok(config)
    }
    fn save(&self, path: &Path, role: Option<(&str, u16)>) -> io::Result<()> {
        let parent = persist::parent(path);
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        self.credentials.save(&mut tmp)?;
        writeln!(tmp, "key-load-delay {}", self.load_delay_us)?;
        if let Some(port) = self.listen_port {
            writeln!(tmp, "port {port}")?;
        }
        if let Some(limit) = self.client_limit {
            writeln!(tmp, "maxclients {limit}")?;
        }
        for (key, val) in self.values() {
            if key == "rivet-script-timeout-ms" && self.script_timeout_ms.is_none() {
                continue;
            }
            writeln!(tmp, "{key} {}", if val.is_empty() { "\"\"" } else { &val })?;
        }
        if let Some((host, port)) = role {
            writeln!(tmp, "replicaof {host} {port}")?;
        } else {
            writeln!(tmp, "replicaof no one")?;
        }
        tmp.as_file().sync_all()?;
        tmp.persist(path).map_err(|e| e.error)?;
        persist::sync_directory(parent)
    }
}

fn micros(start: Instant, finished: Instant) -> i64 {
    let elapsed = finished.duration_since(start);
    if elapsed.as_secs() == 0 {
        i64::from(elapsed.subsec_micros())
    } else {
        elapsed.as_micros().min(i64::MAX as u128) as i64
    }
}

pub(super) struct Sample {
    start: Instant,
    now: i64,
    addr: SocketAddr,
    name: Bytes,
}
pub(super) struct Admin {
    pub(super) standalone_redis: bool,
    pub(super) independent_namespace: bool,
    bind: std::net::IpAddr,
    pub(super) rdb_directory: Option<PathBuf>,
    pub(super) tls_key_pass: tokio::sync::watch::Sender<Option<Secret>>,
    pub(super) tls_key_path: Option<PathBuf>,
    client_key_path: Option<PathBuf>,
    last_cron: Instant,
    last_buffer_tick: Instant,
    reply_peak_interval: Option<Duration>,
    pub(super) script_debug: bool,
    pub(super) snapshot_delay: std::sync::Arc<std::sync::atomic::AtomicI32>,
    snapshot_started: Instant,
    memory_ceiling: Option<u64>,
    settings: Settings,
    path: Option<PathBuf>,
    slow: VecDeque<Reply>,
    blocked_slow: HashMap<u64, (Request, Sample, i64)>,
    next_id: i64,
    latency: std::collections::BTreeMap<&'static str, timings::Event>,
    pub monitors: HashMap<u64, Peer>,
    pub commands: u64,
    pub errors: std::sync::Arc<parking_lot::Mutex<ErrorStats>>,
    stats: Vec<Option<Box<timings::Timings>>>,
    pub clients: HashMap<u64, (SocketAddr, Peer)>,
    details: HashMap<u64, clients::Details>,
    pause: Option<tokio::sync::watch::Sender<Option<(Instant, bool)>>>,
    pub(super) failover_pause: Option<tokio::sync::watch::Sender<Option<(Instant, bool)>>>,
}
impl Admin {
    pub(super) fn diskless(&self) -> bool {
        self.settings.diskless
    }
    pub(super) fn sync_delay(&self) -> Duration {
        Duration::from_secs(if self.settings.diskless {
            self.settings.diskless_delay.into()
        } else {
            0
        })
    }
    pub(super) fn memory_samples(&self) -> usize {
        self.settings.samples
    }
    pub(super) fn key_load_delay(&self) -> Duration {
        Duration::from_micros(self.settings.load_delay_us.into())
    }
    pub(super) fn copy_load_delay(&mut self, source: &Self) {
        self.settings.load_delay_us = source.settings.load_delay_us;
    }
    pub(super) fn replica_login(
        &self,
        cfg: &mut super::replication::ReplicaConfig,
    ) -> Option<Secret> {
        self.settings.credentials.replica(cfg);
        self.settings.credentials.secret(4)
    }
    pub(in crate::server) fn bulk_limit(&self) -> usize {
        self.settings.bulk_limit
    }
    pub(in crate::server) fn semantics(&self, redis: bool) -> super::db::Semantics {
        if redis {
            super::db::Semantics::Redis {
                bulk_limit: self.settings.bulk_limit,
            }
        } else {
            super::db::Semantics::Rivet
        }
    }
    pub(in crate::server) fn query_limit(&self) -> usize {
        self.settings.query_limit
    }
    pub(in crate::server) fn configured_listener(&self) -> (Option<u16>, Option<usize>) {
        (self.settings.listen_port, self.settings.client_limit)
    }
    pub(super) fn notification_flags(&self) -> &str {
        &self.settings.notifications
    }
    pub(super) fn set_memory_ceiling(&mut self, limit: u64) {
        self.memory_ceiling = Some(limit);
        if self.settings.memory == 0 || self.settings.memory > limit {
            self.settings.memory = limit;
        }
    }
    #[cfg(unix)]
    pub(super) fn transfer(
        &mut self,
        path: &Path,
        restore: bool,
        role: Option<(&str, u16)>,
    ) -> io::Result<()> {
        if restore {
            std::fs::metadata(path)?;
            self.settings = Settings::load(path, self.settings.clone())?;
            if let Some(limit) = self.memory_ceiling {
                self.set_memory_ceiling(limit);
            }
            Ok(())
        } else {
            self.settings.save(path, role)
        }
    }
    pub(super) fn native_pause(&self, writes: bool) -> Option<(Instant, PauseReceiver)> {
        if writes
            && let Some(pause) = &self.failover_pause
            && let Some((end, _)) = *pause.borrow()
            && Instant::now() < end
        {
            return Some((end, pause.subscribe()));
        }
        let pause = self.pause.as_ref()?;
        let (until, only_writes) = (*pause.borrow())?;
        (until > Instant::now() && (writes || !only_writes)).then(|| (until, pause.subscribe()))
    }
    pub(super) fn paused_count(&self) -> usize {
        self.pause.as_ref().map_or(0, |p| p.receiver_count())
    }
    pub(super) fn has_pause(&self) -> bool {
        self.failover_pause.is_some()
            || self.pause.as_ref().is_some_and(|pause| {
                pause
                    .borrow()
                    .is_some_and(|(until, _)| until > Instant::now())
            })
    }
    pub(super) fn serve_stale_data(&self) -> bool {
        self.settings.serve_stale
    }

    pub(super) fn replica_guard(&self) -> (usize, u64) {
        (self.settings.min_replicas, self.settings.max_replica_lag)
    }
    pub(super) fn script_limits(&self, standalone_resp: bool) -> (u64, Duration) {
        (
            self.settings.script_heap,
            Duration::from_millis(
                self.settings
                    .script_timeout_ms
                    .unwrap_or(if standalone_resp { 30_000 } else { 1500 }),
            ),
        )
    }
    pub(super) fn script_busy_ms(&self) -> u64 {
        self.settings.script_busy_ms
    }
    pub(super) fn memory_limit(&self) -> (u64, &'static str) {
        (self.settings.memory, self.settings.policy)
    }
    pub(super) fn replication_override(&self) -> Option<Option<(String, u16)>> {
        self.settings.replica.clone()
    }
    pub fn new(cfg: &Config) -> io::Result<Self> {
        let settings = Settings {
            save: vec![(cfg.snapshot_interval, 0)],
            ..Settings::default()
        };
        let settings = match cfg.config_file.as_deref() {
            Some(path) => Settings::load(path, settings)?,
            None => settings,
        };
        if settings.credentials.present() && cfg.tenants_file.is_some() {
            return Err(io::Error::other(
                "service credential overrides require standalone Redis compatibility mode",
            ));
        }
        let rdb_directory = if cfg.enable_debug
            && cfg.tenants_file.is_none()
            && cfg.storage_key_file.is_none()
            && super::redis_compat()
        {
            cfg.snapshot
                .as_deref()
                .map(|path| {
                    let mut name = path.as_os_str().to_owned();
                    name.push(".redis");
                    let dir = PathBuf::from(name);
                    let mut builder = std::fs::DirBuilder::new();
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::DirBuilderExt;
                        builder.mode(0o700);
                    }
                    #[cfg(not(unix))]
                    builder.recursive(false);
                    match builder.create(&dir) {
                        Ok(()) => {}
                        Err(e)
                            if e.kind() == io::ErrorKind::AlreadyExists
                                && std::fs::symlink_metadata(&dir)?.is_dir() => {}
                        Err(e) => return Err(e),
                    }
                    Ok::<_, io::Error>(dir)
                })
                .transpose()?
        } else {
            None
        };
        Ok(Self {
            standalone_redis: cfg.tenants_file.is_none() && super::redis_compat(),
            independent_namespace: cfg.tenants_file.is_none(),
            rdb_directory,
            bind: cfg.redis_bind.ip(),
            tls_key_pass: tokio::sync::watch::channel(settings.credentials.secret(3)).0,
            tls_key_path: None,
            client_key_path: cfg
                .replica
                .identity
                .as_ref()
                .map(|id| id.private_key.clone()),
            last_cron: Instant::now(),
            last_buffer_tick: Instant::now(),
            reply_peak_interval: Some(Duration::from_secs(5)),
            snapshot_started: Instant::now(),
            script_debug: false,
            snapshot_delay: std::sync::Arc::new(settings.snapshot_delay_us.into()),
            memory_ceiling: None,
            settings,
            path: cfg.config_file.clone(),
            slow: VecDeque::new(),
            blocked_slow: Default::default(),
            next_id: 0,
            latency: Default::default(),
            monitors: HashMap::new(),
            details: HashMap::new(),
            commands: 0,
            stats: Default::default(),
            errors: Default::default(),
            clients: HashMap::new(),
            pause: None,
            failover_pause: None,
        })
    }
    pub(super) fn started_snapshot(&mut self) {
        self.snapshot_started = Instant::now();
    }
    pub(super) fn snapshot_due(&self, changes: u128) -> bool {
        let elapsed = self.snapshot_started.elapsed();
        self.settings
            .save
            .iter()
            .any(|(time, count)| elapsed >= *time && changes >= u128::from(*count))
    }
    pub fn begin(&mut self, s: &Session, r: &Request, now: i64) -> Option<Sample> {
        if matches!(r.op, Op::Auth | Op::Hello) {
            self.monitor((r.op, r.case), &r.args, now, s.db, s.addr, Some(s.id));
            return None;
        }
        if !s.authed {
            return None;
        }
        self.commands = self.commands.saturating_add(1);
        if r.op != Op::Exec {
            self.monitor((r.op, r.case), &r.args, now, s.db, s.addr, Some(s.id));
        }
        Some(Sample {
            start: Instant::now(),
            now,
            addr: s.addr,
            name: s.name.clone().unwrap_or_default(),
        })
    }
    pub(super) fn monitor(
        &self,
        (op, case): (Op, super::wire::CommandCase),
        args: &[Bytes],
        now: i64,
        db: usize,
        source: impl std::fmt::Display,
        exclude: Option<u64>,
    ) {
        if !self.monitors.is_empty() && !matches!(op, Op::Monitor | Op::Acl) {
            let mut line = format!(
                "{}.{:06} [{} {}]",
                now / 1000,
                (now % 1000) * 1000,
                db,
                source
            );
            let name = case.name(op);
            for arg in std::iter::once(name.as_ref()).chain(logged_args(op, args)) {
                line.push_str(" \"");
                for &b in arg {
                    match b {
                        b'\\' | b'"' => {
                            line.push('\\');
                            line.push(char::from(b));
                        }
                        32..=126 => line.push(char::from(b)),
                        _ => {
                            write!(line, "\\x{b:02x}").unwrap();
                        }
                    }
                }
                line.push('"');
            }
            let cost = line.len() + 80;
            for (id, peer) in &self.monitors {
                if Some(*id) != exclude {
                    peer.deliver(Reply::Status(line.clone()), cost);
                }
            }
        }
    }
    pub fn finish(
        &mut self,
        sample: Option<Sample>,
        request: &Request,
        finished: Instant,
        failed: bool,
    ) {
        self.finish_request(sample, request, finished, failed, None);
    }
    pub(super) fn finish_request(
        &mut self,
        sample: Option<Sample>,
        request: &Request,
        finished: Instant,
        failed: bool,
        blocked: Option<u64>,
    ) {
        let Some(sample) = sample else {
            return;
        };
        let us = micros(sample.start, finished);
        if let Some(sec) = self.record_timing(
            super::acl::stats_index(request.op, &request.args),
            us,
            failed,
            || sample.now / 1000,
        ) && request.op != Op::Exec
        {
            if let Some(id) = blocked {
                self.blocked_slow.insert(id, (request.clone(), sample, us));
                return;
            }
            self.log_slow(
                (request.op, request.case),
                &request.args,
                us,
                sec,
                sample.addr,
                sample.name,
            );
        }
    }
    pub(super) fn complete_blocked(&mut self, id: u64) {
        if let Some((request, sample, us)) = self.blocked_slow.remove(&id)
            && self.settings.slow_us >= 0
            && us >= self.settings.slow_us
            && self.settings.slow_limit > 0
        {
            self.log_slow(
                (request.op, request.case),
                &request.args,
                us,
                sample.now / 1000,
                sample.addr,
                sample.name,
            );
        }
    }
    pub(super) fn finish_simple<'a, const N: usize>(
        &mut self,
        s: &Session,
        command: (Op, super::wire::CommandCase),
        args: impl FnOnce() -> [&'a [u8]; N],
        start: Instant,
        seconds: impl FnOnce() -> i64,
        failed: bool,
    ) -> Instant {
        let finished = Instant::now();
        self.commands = self.commands.saturating_add(1);
        let us = micros(start, finished);
        if let Some(sec) =
            self.record_timing(super::acl::stats_index(command.0, &[]), us, failed, seconds)
        {
            self.log_slow(
                command,
                &args(),
                us,
                sec,
                s.addr,
                s.name.clone().unwrap_or_default(),
            );
        }
        finished
    }
    pub(super) fn reject(&mut self, op: Op, args: &[Bytes]) {
        if let Some(index) = super::acl::stats_index(op, args) {
            if self.stats.len() <= index {
                self.stats.resize_with(index + 1, || None);
            }
            let stats = self.stats[index].get_or_insert_with(Box::default);
            stats.rejected = stats.rejected.saturating_add(1);
        }
    }
    pub(super) fn deferred_failure(&mut self, op: Op) {
        if let Some(index) = super::acl::stats_index(op, &[])
            && let Some(Some(stats)) = self.stats.get_mut(index)
        {
            stats.errors = stats.errors.saturating_add(1);
        }
    }
    pub(super) fn finish_script_call(
        &mut self,
        (op, case): (Op, super::wire::CommandCase),
        args: &[Bytes],
        start: Instant,
        failed: bool,
        now: i64,
        addr: SocketAddr,
    ) {
        self.commands = self.commands.saturating_add(1);
        let elapsed = micros(start, Instant::now());
        if let Some(sec) =
            self.record_timing(super::acl::stats_index(op, args), elapsed, failed, || {
                now / 1000
            })
        {
            self.log_slow((op, case), args, elapsed, sec, addr, Bytes::new());
        }
    }

    fn record_timing(
        &mut self,
        index: Option<usize>,
        us: i64,
        failed: bool,
        seconds: impl FnOnce() -> i64,
    ) -> Option<i64> {
        if let Some(index) = index {
            if index >= self.stats.len() {
                self.stats.resize_with(index + 1, || None);
            }
            self.stats[index].get_or_insert_with(Box::default).record(
                us as u64,
                failed,
                self.settings.latency_tracking,
            );
        }
        let ms = us as u64 / 1000;
        let latency = self.settings.latency_ms > 0 && ms >= self.settings.latency_ms;
        let slow = self.settings.slow_us >= 0
            && us >= self.settings.slow_us
            && self.settings.slow_limit > 0;
        if !latency && !slow {
            return None;
        }
        let sec = seconds();
        if latency {
            self.latency.entry("command").or_default().record(sec, ms);
        }
        slow.then_some(sec)
    }
    pub(super) fn latency_clock(&self) -> Option<Instant> {
        (self.settings.latency_ms > 0).then(Instant::now)
    }
    pub(super) fn expire_latency(&mut self, start: Option<Instant>, now: i64) {
        if let Some(start) = start {
            let ms = start.elapsed().as_millis() as u64;
            if ms >= self.settings.latency_ms {
                self.latency
                    .entry("expire-cycle")
                    .or_default()
                    .record(now / 1000, ms);
            }
        }
    }
    #[cold]
    fn log_slow(
        &mut self,
        (op, case): (Op, super::wire::CommandCase),
        arguments: &[impl AsRef<[u8]>],
        us: i64,
        sec: i64,
        addr: SocketAddr,
        name: Bytes,
    ) {
        let count = arguments.len();
        let mut args = vec![Reply::Bulk(case.name(op))];
        for arg in logged_args(op, arguments).take(if count > 31 { 30 } else { 31 }) {
            let mut value = arg[..arg.len().min(128)].to_vec();
            if arg.len() > 128 {
                value.extend_from_slice(format!("... ({} more bytes)", arg.len() - 128).as_bytes());
            }
            args.push(Reply::Bulk(value.into()));
        }
        if count > 31 {
            args.push(Reply::Bulk(
                format!("... ({} more arguments)", count - 30).into(),
            ));
        }
        self.slow.push_front(Reply::Array(vec![
            Reply::Int(self.next_id),
            Reply::Int(sec),
            Reply::Int(us),
            Reply::Array(args),
            Reply::Bulk(addr.to_string().into()),
            Reply::Bulk(name),
        ]));
        self.slow.truncate(self.settings.slow_limit);
        self.next_id = self.next_id.saturating_add(1);
    }
    pub fn slowlog(&mut self, a: &[Bytes]) -> Result<Reply, &'static str> {
        match a {
            [cmd] if eq(cmd, b"LEN") => Ok(Reply::Int(self.slow.len() as i64)),
            [cmd] if eq(cmd, b"RESET") => {
                self.slow.clear();
                Ok(Reply::ok())
            }
            [cmd, rest @ ..] if eq(cmd, b"GET") && rest.len() < 2 => {
                let n = rest.first().map(|s| integer(s)).transpose()?.unwrap_or(10);
                if n < -1 {
                    return Err("ERR count should be greater than or equal to -1");
                }
                Ok(Reply::Array(
                    self.slow.iter().take(n as usize).cloned().collect(),
                ))
            }
            _ => Err(SYNTAX),
        }
    }
    fn measured_commands(&self) -> impl Iterator<Item = (&'static str, &timings::Timings)> {
        super::acl::STAT_NAMES
            .iter()
            .zip(&self.stats)
            .filter_map(|(&name, stats)| Some((name, stats.as_deref()?)))
    }
    pub fn command_stats(&self, out: &mut String) {
        for (name, stats) in self.measured_commands() {
            stats.info(out, name);
        }
    }
    pub fn latency(&mut self, a: &[Bytes]) -> Result<Reply, &'static str> {
        if let Some((cmd, terms)) = a.split_first()
            && eq(cmd, b"HISTOGRAM")
        {
            return Ok(Reply::Map(
                self.measured_commands()
                    .filter(|(name, _)| timings::selected(name, terms))
                    .filter_map(|(name, stats)| Some((Reply::text(name), stats.reply()?)))
                    .collect(),
            ));
        }
        match a {
            [cmd, ..] if eq(cmd, b"HELP") => {
                Err("ERR wrong number of arguments for 'latency|help' command")
            }
            [cmd, event] if eq(cmd, b"GRAPH") => {
                let (&name, data) = self
                    .latency
                    .iter()
                    .find(|(name, _)| eq(event, name.as_bytes()))
                    .ok_or("ERR No samples available for the specified event")?;
                let low = data.history.iter().map(|(_, ms)| *ms).min().unwrap();
                let high = data.history.iter().map(|(_, ms)| *ms).max().unwrap();
                let mut graph = format!(
                    "{name} - high {high} ms, low {low} ms (all time high {} ms)\n",
                    data.peak
                );
                for row in (0..4u128).rev() {
                    for (_, ms) in &data.history {
                        let lit = u128::from(ms - low) * 3 >= row * u128::from(high - low);
                        graph.push(if lit { '#' } else { ' ' });
                    }
                    graph.push('\n');
                }
                Ok(Reply::Bulk(graph.into()))
            }
            [cmd] if eq(cmd, b"DOCTOR") => {
                let report = if self.settings.latency_ms == 0 {
                    "Latency monitoring is disabled.".to_owned()
                } else if self.latency.is_empty() {
                    format!(
                        "No event reached the configured threshold of {} ms.",
                        self.settings.latency_ms
                    )
                } else {
                    self.latency
                        .iter()
                        .map(|(name, data)| {
                            format!(
                                "{name} reached {} ms in {} sampled seconds.",
                                data.peak,
                                data.history.len()
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                };
                Ok(Reply::Bulk(report.into()))
            }
            [cmd] if eq(cmd, b"LATEST") => Ok(Reply::Array(
                self.latency
                    .iter()
                    .filter_map(|(&name, data)| {
                        let (t, ms) = data.history.back()?;
                        Some(Reply::Array(vec![
                            Reply::text(name),
                            Reply::Int(*t),
                            Reply::Int(*ms as i64),
                            Reply::Int(data.peak as i64),
                        ]))
                    })
                    .collect(),
            )),
            [cmd, event] if eq(cmd, b"HISTORY") => Ok(Reply::Array(
                self.latency
                    .iter()
                    .filter(|(name, _)| eq(event, name.as_bytes()))
                    .flat_map(|(_, data)| &data.history)
                    .map(|(t, ms)| Reply::Array(vec![Reply::Int(*t), Reply::Int(*ms as i64)]))
                    .collect(),
            )),
            [cmd, events @ ..] if eq(cmd, b"RESET") => {
                let old = self.latency.len();
                self.latency.retain(|name, _| {
                    !events.is_empty() && !events.iter().any(|e| eq(e, name.as_bytes()))
                });
                Ok(Reply::Int((old - self.latency.len()) as i64))
            }
            _ => Err(SYNTAX),
        }
    }
}
fn logged_args<T: AsRef<[u8]>>(op: Op, args: &[T]) -> impl Iterator<Item = &[u8]> {
    let mut hidden = 0;
    let mut keys = false;
    let mut hello_name = false;
    args.iter().enumerate().map(move |(index, value)| {
        let arg = value.as_ref();
        if hidden > 0 {
            hidden -= 1;
            return b"(redacted)".as_slice();
        }
        if op == Op::Auth {
            return b"(redacted)";
        }
        if op == Op::Rvrepl
            && index == 1
            && (eq(args[0].as_ref(), b"FAILOVER-READY") || eq(args[0].as_ref(), b"FAILOVER-STATUS"))
        {
            return b"(redacted)";
        }
        if op == Op::Hello {
            if hello_name {
                hello_name = false;
            } else if eq(arg, b"SETNAME") {
                hello_name = true;
            } else if eq(arg, b"AUTH") {
                hidden = 2;
            }
        }
        if op == Op::Migrate && index >= 5 && !keys {
            if eq(arg, b"KEYS") {
                keys = true;
            } else if eq(arg, b"AUTH2") {
                hidden = 2;
            } else if eq(arg, b"AUTH") {
                hidden = 1;
            }
        }
        if op == Op::Acl && index > 0 {
            return b"(redacted)";
        }
        if op == Op::Config
            && index >= 2
            && index.is_multiple_of(2)
            && eq(args[0].as_ref(), b"set")
            && [
                b"requirepass".as_slice(),
                b"masterauth",
                b"masteruser",
                b"tls-key-file-pass",
                b"tls-client-key-file-pass",
            ]
            .iter()
            .any(|name| eq(args[index - 1].as_ref(), name))
        {
            return b"(redacted)";
        }
        arg
    })
}

impl Engine {
    pub(super) fn refresh_expiry_pause(&mut self) {
        let now = self.now();
        let end = [&self.admin.pause, &self.admin.failover_pause]
            .into_iter()
            .filter_map(|p| {
                let (until, _) = (*p.as_ref()?.borrow())?;
                let ms = until
                    .saturating_duration_since(Instant::now())
                    .as_nanos()
                    .div_ceil(1_000_000);
                Some(now.saturating_add(i64::try_from(ms).unwrap_or(i64::MAX)))
            })
            .max();
        let end = if self.follows_redis() {
            Some(i64::MAX)
        } else {
            end
        };
        for db in &mut self.dbs {
            db.pause_expiry(end, now);
        }
    }
    pub(super) fn restore_config_password(&self) -> io::Result<()> {
        if let Some(hash) = self.admin.settings.credentials.get(0) {
            self.acl
                .validate_default_password(hash)
                .map_err(io::Error::other)?;
            self.acl.default_password(hash);
        }
        Ok(())
    }
    pub(super) fn pause_barrier(
        &self,
    ) -> Option<tokio::sync::watch::Sender<Option<(Instant, bool)>>> {
        self.admin
            .pause
            .as_ref()
            .filter(|p| p.receiver_count() != 0)
            .cloned()
    }

    pub(super) fn pause_for(
        &self,
        session: &Session,
        request: &Request,
    ) -> Option<(Instant, PauseReceiver)> {
        let failover = self.admin.failover_pause.as_ref().filter(|_| {
            !matches!(
                request.op,
                Op::Failover
                    | Op::Rvrepl
                    | Op::Replconf
                    | Op::Psync
                    | Op::Sync
                    | Op::Role
                    | Op::Info
            )
        });
        let pause = failover.or(self.admin.pause.as_ref())?;
        let (until, writes) = (*pause.borrow())?;
        if !session.authed
            || until <= Instant::now()
            || writes && matches!(request.op, Op::Client | Op::Quit | Op::Auth | Op::Hello)
            || !super::arity(request.op, request.args.len())
            || writes
                && {
                    let blocked = |r: &Request| match r.op {
                        Op::Pfcount | Op::Publish | Op::Spublish => true,
                        // Untagged scripts can reach writes even though replication
                        // admission is deferred until the first mutating redis.call.
                        Op::Eval | Op::Evalsha => {
                            let source = r.args.first().and_then(|arg| {
                                if r.op == Op::Eval {
                                    Some(arg)
                                } else {
                                    self.scripts.get(arg.to_ascii_lowercase().as_slice())
                                }
                            });
                            !source.is_some_and(|script| matches!(super::scripts::eval_body(script), Ok((_, Some(flags))) if flags.readonly))
                        }
                        Op::Fcall | Op::Function => self.requires_writable_db(r.op, &r.args),
                        Op::Select
                        | Op::Multi
                        | Op::Discard
                        | Op::Watch
                        | Op::Unwatch
                        | Op::Script => false,
                        _ => !super::read_only(r.op),
                    };
                    if request.op == Op::Exec {
                        !session
                            .queue
                            .as_ref()
                            .is_some_and(|q| q.iter().any(blocked))
                    } else {
                        session.queue.is_some() || !blocked(request)
                    }
                }
        {
            return None;
        }
        Some((until, pause.subscribe()))
    }
    pub(super) fn client_admin(
        &mut self,
        session: &mut Session,
        a: &[Bytes],
    ) -> Result<Reply, &'static str> {
        match a {
            [cmd, fields @ ..] if eq(cmd, b"SETINFO") => {
                if fields.len() != 2 {
                    Err("ERR wrong number of arguments for 'client|setinfo' command")
                } else {
                    Err("ERR Unrecognized option for CLIENT SETINFO")
                }
            }
            [cmd, value] if eq(cmd, b"NO-EVICT") => {
                if !eq(value, b"ON") && !eq(value, b"OFF") {
                    return Err(SYNTAX);
                }
                session.no_evict = eq(value, b"ON");
                Ok(Reply::ok())
            }
            [cmd, value] if eq(cmd, b"NO-TOUCH") => {
                session.no_touch = if eq(value, b"ON") {
                    true
                } else if eq(value, b"OFF") {
                    false
                } else {
                    return Err(SYNTAX);
                };
                Ok(Reply::ok())
            }
            [cmd, value] if eq(cmd, b"REPLY") => {
                if eq(value, b"ON") {
                    session.reply_off = false;
                    session.skip_next = false;
                } else if eq(value, b"OFF") {
                    session.reply_off = true;
                } else if eq(value, b"SKIP") {
                    session.skip_next = !session.reply_off;
                } else {
                    return Err(SYNTAX);
                }
                Ok(Reply::ok())
            }
            [cmd] if eq(cmd, b"HELP") => Ok(super::subcommand_help("client")),
            [cmd] if eq(cmd, b"INFO") => self.client_list(session, &[], true),
            [cmd, args @ ..] if eq(cmd, b"LIST") => self.client_list(session, args, false),
            [cmd, duration, mode @ ..] if eq(cmd, b"PAUSE") && mode.len() <= 1 => {
                let ms = u64::try_from(
                    integer(duration)
                        .map_err(|_| "ERR timeout is not an integer or out of range")?,
                )
                .map_err(|_| "ERR timeout is negative")?;
                let writes = match mode {
                    [] => false,
                    [m] if eq(m, b"ALL") => false,
                    [m] if eq(m, b"WRITE") => true,
                    _ => return Err(SYNTAX),
                };
                let until = Instant::now()
                    .checked_add(std::time::Duration::from_millis(ms))
                    .ok_or(SYNTAX)?;
                self.admin
                    .pause
                    .get_or_insert_with(|| tokio::sync::watch::channel(None).0)
                    .send_modify(|paused| {
                        *paused = Some(match *paused {
                            Some((end, write_only)) if end > Instant::now() => {
                                (end.max(until), write_only && writes)
                            }
                            _ => (until, writes),
                        });
                    });
                self.refresh_expiry_pause();
                Ok(Reply::ok())
            }
            [cmd, id, mode @ ..] if eq(cmd, b"UNBLOCK") => {
                let id = u64::try_from(integer(id)?).map_err(|_| "ERR Invalid client ID")?;
                let error = match mode {
                    [] => false,
                    [flag] if eq(flag, b"TIMEOUT") => false,
                    [flag] if eq(flag, b"ERROR") => true,
                    _ => return Err("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"),
                };
                Ok(Reply::Int(i64::from(
                    self.dbs.iter_mut().any(|db| db.blocked.unblock(id, error)),
                )))
            }
            [cmd] if eq(cmd, b"UNPAUSE") => {
                if let Some(pause) = self.admin.pause.take() {
                    pause.send_replace(None);
                    self.refresh_expiry_pause();
                }
                Ok(Reply::ok())
            }
            [cmd, filters @ ..] if eq(cmd, b"KILL") => self.kill_clients(session, filters),
            _ => Err("ERR unknown CLIENT subcommand or invalid arguments"),
        }
    }
    pub(super) fn apply_runtime_settings(&mut self) {
        self.replication
            .set_backlog_limit(self.admin.settings.backlog);
        self.admin.snapshot_delay.store(
            self.admin.settings.snapshot_delay_us,
            std::sync::atomic::Ordering::Relaxed,
        );
        self.replication.ping_period = self.admin.settings.ping_period;
        for db in &mut self.dbs {
            db.stream_node_entries = self.admin.settings.stream_node_entries;
            db.lazy_server_del = self.admin.settings.lazy_server_del;
            db.hll_sparse_bytes = self.admin.settings.hll_sparse_bytes;
            db.list_limits.fill = self.admin.settings.list.fill;
            db.list_limits.depth = self.admin.settings.list.depth;
            db.zset_limits = self.admin.settings.zset;
            db.collection_limits = self.admin.settings.collections;
        }
    }
    pub(super) fn tracking_limit(&self) -> usize {
        self.admin.settings.tracking_limit
    }

    pub(super) fn config_command(
        &mut self,
        session: &Session,
        a: &[Bytes],
    ) -> Result<Reply, &'static str> {
        match a {
            [cmd, patterns @ ..] if eq(cmd, b"GET") && !patterns.is_empty() => {
                let timeout = self
                    .admin
                    .script_limits(self.redis_session(session))
                    .1
                    .as_millis();
                let entries = self
                    .admin
                    .settings
                    .values()
                    .into_iter()
                    .map(|(key, value)| {
                        if key == "rivet-script-timeout-ms" {
                            (key, timeout.to_string())
                        } else {
                            (key, value)
                        }
                    })
                    .chain([
                        (
                            "dir",
                            self.admin
                                .rdb_directory
                                .as_ref()
                                .map(|p| p.display().to_string())
                                .unwrap_or_default(),
                        ),
                        ("bind", self.admin.bind.to_string()),
                        (
                            "replicaof",
                            self.replication
                                .upstream
                                .as_ref()
                                .map_or_else(String::new, |s| format!("{} {}", s.host, s.port)),
                        ),
                        (
                            "slaveof",
                            self.replication
                                .upstream
                                .as_ref()
                                .map_or_else(String::new, |s| format!("{} {}", s.host, s.port)),
                        ),
                        (
                            "key-load-delay",
                            self.admin.settings.load_delay_us.to_string(),
                        ),
                        (
                            "zset-max-ziplist-entries",
                            self.admin.settings.zset.entries.to_string(),
                        ),
                        (
                            "zset-max-ziplist-value",
                            self.admin.settings.zset.value.to_string(),
                        ),
                        (
                            "list-max-ziplist-size",
                            self.admin.settings.list.fill.to_string(),
                        ),
                        (
                            "repl-ping-slave-period",
                            self.admin.settings.ping_period.to_string(),
                        ),
                        (
                            "hash-max-ziplist-value",
                            self.admin.settings.collections.hash_value.to_string(),
                        ),
                        (
                            "hash-max-ziplist-entries",
                            self.admin.settings.collections.hash_entries.to_string(),
                        ),
                        (
                            "slave-serve-stale-data",
                            if self.admin.serve_stale_data() {
                                "yes"
                            } else {
                                "no"
                            }
                            .into(),
                        ),
                        ("aof-use-rdb-preamble", "no".into()),
                        (
                            "appendfsync",
                            match self.runtime_fsync {
                                super::Fsync::Always => "always",
                                super::Fsync::Everysec => "everysec",
                                super::Fsync::No => "no",
                            }
                            .into(),
                        ),
                        ("databases", "16".into()),
                        ("lua-time-limit", self.admin.script_busy_ms().to_string()),
                        ("port", self.listener_port().to_string()),
                        ("maxclients", self.max_clients().to_string()),
                        (
                            "appendonly",
                            if self.journal.is_some() {
                                "yes".into()
                            } else {
                                "no".into()
                            },
                        ),
                    ]);
                Ok(Reply::Map(
                    entries
                        .filter(|(k, _)| {
                            if *k == "key-load-delay" {
                                return patterns.iter().any(|p| eq(p, k.as_bytes()));
                            }
                            patterns
                                .iter()
                                .any(|p| glob(&p.to_ascii_lowercase(), k.as_bytes()))
                        })
                        .map(|(k, v)| (Reply::text(k), Reply::Bulk(v.into())))
                        .collect(),
                ))
            }
            [cmd, args @ ..]
                if eq(cmd, b"SET") && !args.is_empty() && args.len().is_multiple_of(2) =>
            {
                let mut next = self.admin.settings.clone();
                let mut appendonly = None;
                let mut fsync = self.runtime_fsync;
                let mut names = std::collections::HashSet::new();
                for pair in args.chunks_exact(2) {
                    if !names.insert(pair[0].to_ascii_lowercase()) {
                        return Err("ERR duplicate configuration parameter");
                    }
                    if (eq(&pair[0], b"port")
                        || eq(&pair[0], b"maxclients")
                        || eq(&pair[0], b"proto-max-bulk-len"))
                        && (!self.redis_session(session) || !self.acl.full_admin(&session.user))
                    {
                        return Err(
                            "ERR listener settings require unrestricted standalone Redis administration",
                        );
                    }
                    if let Some(i) = credentials::Credentials::index(&pair[0]) {
                        if !self.redis_session(session) || !self.acl.full_admin(&session.user) {
                            return Err(
                                "NOPERM changing credentials requires unrestricted standalone Redis administration",
                            );
                        }
                        next.credentials.set(i, &pair[1])?;
                        if i == 0 {
                            self.acl
                                .validate_default_password(next.credentials.get(0).unwrap())?;
                        }
                        let key = match i {
                            3 => self.admin.tls_key_path.as_ref(),
                            4 => self.admin.client_key_path.as_ref(),
                            _ => None,
                        };
                        if let Some(key) = key {
                            crate::tls::load_key(key, next.credentials.get(i))
                                .map_err(|_| "ERR unable to open configured TLS private key")?;
                        }
                    } else if eq(&pair[0], b"bind") {
                        let bind = std::str::from_utf8(&pair[1])
                            .ok()
                            .and_then(|v| v.parse::<std::net::IpAddr>().ok());
                        if bind != Some(self.admin.bind) {
                            return Err("ERR bind address is fixed at startup");
                        }
                    } else if eq(&pair[0], b"aof-use-rdb-preamble") {
                        if !eq(&pair[1], b"no") {
                            return Err("ERR only a binary effects journal is supported");
                        }
                    } else if eq(&pair[0], b"appendfsync") {
                        if self.tenant_rate.is_some()
                            || self.cluster.is_some()
                            || self.runtime_log.is_none()
                        {
                            return Err("ERR fixed journal policy");
                        }
                        fsync = std::str::from_utf8(&pair[1])
                            .map_err(|_| SYNTAX)?
                            .to_ascii_lowercase()
                            .parse()
                            .map_err(|_| SYNTAX)?;
                    } else if eq(&pair[0], b"appendonly") {
                        appendonly = Some(if eq(&pair[1], b"yes") {
                            true
                        } else if eq(&pair[1], b"no") {
                            false
                        } else {
                            return Err(SYNTAX);
                        });
                    } else if let Err(reason) = next.set(&pair[0], &pair[1]) {
                        return Ok(Reply::Error(format!(
                            "ERR CONFIG SET failed (possibly related to argument '{}') - {}",
                            String::from_utf8_lossy(&pair[0]),
                            reason.strip_prefix("ERR ").unwrap_or(reason),
                        )));
                    }
                }
                if self
                    .admin
                    .memory_ceiling
                    .is_some_and(|limit| next.memory == 0 || next.memory > limit)
                {
                    return Err("ERR maxmemory exceeds the tenant memory quota");
                }
                let listener = if names.contains(b"port".as_slice())
                    || names.contains(b"maxclients".as_slice())
                {
                    match self.prepare_listener_config(
                        next.listen_port
                            .filter(|_| names.contains(b"port".as_slice())),
                        next.client_limit
                            .filter(|_| names.contains(b"maxclients".as_slice())),
                    ) {
                        Ok(plan) => Some(plan),
                        Err(reason) => {
                            let name = if names.contains(b"port".as_slice()) {
                                "port"
                            } else {
                                "maxclients"
                            };
                            return Ok(Reply::Error(format!(
                                "ERR CONFIG SET failed (possibly related to argument '{name}') - {reason}"
                            )));
                        }
                    }
                } else {
                    None
                };
                if fsync != self.runtime_fsync {
                    self.sync_journal()
                        .map_err(|_| "ERR could not synchronize journal")?;
                }
                if let Some(enabled) = appendonly {
                    self.appendonly(enabled)?;
                }
                if fsync != self.runtime_fsync {
                    if let Some(log) = &mut self.journal {
                        log.policy = fsync;
                    }
                    self.runtime_fsync = fsync;
                }
                self.admin.slow.truncate(next.slow_limit);
                self.track_memory(next.memory > 0 || self.follows_redis());
                let adjust_memory = next.memory > 0
                    && next.policy != "noeviction"
                    && (next.memory != self.admin.settings.memory
                        || next.policy != self.admin.settings.policy);
                let previous = &self.admin.settings.credentials;
                let current = &next.credentials;
                if current.get(0) != previous.get(0) {
                    self.acl
                        .default_password(current.get(0).unwrap_or_default());
                }
                if current.get(3) != previous.get(3) {
                    self.admin.tls_key_pass.send_replace(current.secret(3));
                }
                if [1, 2, 4].iter().any(|&i| current.get(i) != previous.get(i)) {
                    self.replication.generation = self.replication.generation.wrapping_add(1);
                    self.replication
                        .updates
                        .send_replace(self.replication.generation);
                }
                if next.output_limits != self.admin.settings.output_limits
                    || next.backlog != self.admin.settings.backlog
                {
                    self.admin
                        .update_output_limits(next.output_limits.for_backlog(next.backlog));
                }
                self.admin.settings = next;
                self.update_query_limit();
                if let Some(plan) = listener {
                    plan.commit();
                }
                if adjust_memory {
                    let _ = self.enforce_memory(0);
                }
                self.limit_tracking_table();
                self.running.set_threshold(self.admin.script_busy_ms());
                self.apply_runtime_settings();
                self.update_notifications();
                Ok(Reply::ok())
            }
            [cmd] if eq(cmd, b"RESETSTAT") => {
                self.admin.commands = 0;
                self.admin.stats.clear();
                *self.admin.errors.lock() = ErrorStats::default();
                self.evicted_keys = 0;
                self.reset_redis_sync_counts();
                for db in &mut self.dbs {
                    db.expired_keys = 0;
                    db.expired_subkeys = 0;
                }
                self.released_functions.reset_stats();
                for counters in self
                    .dbs
                    .iter()
                    .filter_map(|db| db.release_counters.as_deref())
                {
                    counters.reset_stats()
                }
                self.total_connections = 0;
                Ok(Reply::ok())
            }
            [cmd] if eq(cmd, b"REWRITE") => {
                let path = self
                    .admin
                    .path
                    .as_ref()
                    .ok_or("ERR configure RIVET_CONFIG to enable CONFIG REWRITE")?;
                Ok(self
                    .admin
                    .settings
                    .save(
                        path,
                        self.replication
                            .upstream
                            .as_ref()
                            .map(|link| (link.host.as_str(), link.port)),
                    )
                    .map(|_| Reply::ok())
                    .unwrap_or_else(|e| Reply::Error(format!("ERR config rewrite: {e}"))))
            }
            [cmd, ..]
                if ![b"GET".as_slice(), b"SET", b"RESETSTAT", b"REWRITE", b"HELP"]
                    .iter()
                    .any(|known| eq(cmd, known)) =>
            {
                Err("ERR unknown subcommand for CONFIG")
            }
            _ => Err(SYNTAX),
        }
    }
}
type PauseReceiver = tokio::sync::watch::Receiver<Option<(Instant, bool)>>;
#[cfg(test)]
mod timing_tests {
    use super::*;

    #[test]
    fn command_durations_keep_microseconds_across_second_boundaries() {
        let start = Instant::now();
        for nanos in [0, 999, 1000, 999_999_999, 1_000_000_000, 6_666_555_444] {
            let elapsed = Duration::from_nanos(nanos);
            assert_eq!(micros(start, start + elapsed), elapsed.as_micros() as i64);
        }
        assert_eq!(micros(start + Duration::from_secs(2), start), 0);
    }

    #[test]
    fn wall_time_is_requested_once_for_timed_events() {
        let mut admin = Admin::new(&Config::default()).unwrap();
        assert_eq!(admin.record_timing(None, 0, false, || panic!()), None);
        admin.settings.latency_ms = 1;
        assert_eq!(admin.record_timing(None, 1800, false, || 7200), None);
        assert_eq!(admin.latency["command"].history.back(), Some(&(7200, 1)));
        admin.settings.slow_us = 10;
        assert_eq!(admin.record_timing(None, 2600, false, || 7200), Some(7200));
        assert_eq!(admin.latency["command"].history.back(), Some(&(7200, 2)));
        admin.settings.slow_limit = 0;
        assert_eq!(admin.record_timing(None, 500, false, || panic!()), None);
    }

    #[test]
    fn expiration_samples_have_independent_history_and_reset() {
        let mut admin = Admin::new(&Config::default()).unwrap();
        assert!(admin.latency_clock().is_none());
        admin.settings.latency_ms = 1;
        admin.expire_latency(Some(Instant::now() - Duration::from_millis(30)), 7000);
        admin.record_timing(None, 4000, false, || 7);
        let history = admin
            .latency(&["HISTORY".into(), "expire-cycle".into()])
            .unwrap();
        assert!(
            matches!(history, Reply::Array(rows) if matches!(&rows[..], [Reply::Array(pair)] if matches!(pair.as_slice(), [Reply::Int(7), Reply::Int(ms)] if *ms >= 30)))
        );
        assert_eq!(
            admin.latency(&["RESET".into(), "expire-cycle".into()]),
            Ok(Reply::Int(1))
        );
        assert_eq!(admin.latency.len(), 1);
        assert_eq!(admin.latency["command"].peak, 4);
    }
}
