use super::{
    Config, Engine, ServerTls, Session, acl,
    db::{self, Db},
    persist,
    tenants::Router,
    wire::{NamedRequest as Request, Op, Reply},
};
use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::{
    collections::{HashSet, VecDeque},
    fs,
    future::Future,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering},
    },
};
use tokio::{sync::watch, task::JoinSet};

mod coordinate;
mod feed;
mod topology;
pub(super) use topology::reconfigures;

const SLOTS: usize = 16384;
pub(super) const RECEIPT_DB: usize = super::triggers::TRIGGER_DB + 1;
const NONE: u16 = u16::MAX;

#[derive(Deserialize, Serialize)]
struct NodeSpec {
    redis: SocketAddr,
    native: SocketAddr,
    #[serde(default)]
    announce: Option<SocketAddr>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    directory: PathBuf,
    nodes: Vec<NodeSpec>,
}

struct Node {
    id: Bytes,
    addr: SocketAddr,
    engine: Weak<Mutex<Engine>>,
}

struct State {
    nodes: Vec<Node>,
    owner: Vec<AtomicU16>,
    covered: AtomicBool,
    config_epochs: Vec<AtomicU64>,
    migrating: Vec<AtomicU16>,
    importing: Vec<AtomicU16>,
    directory: PathBuf,
    epoch: Bytes,
    sequence: AtomicU64,
    fault: AtomicBool,
    key: Option<super::encryption::Key>,
}

#[derive(Clone)]
pub(super) struct Local {
    state: Arc<State>,
    index: u16,
}

#[derive(Default)]
pub(super) struct History {
    batches: VecDeque<(u64, Bytes)>,
    dropped: u64,
    bytes: usize,
}

enum Route {
    Local,
    CrossSlot,
    Moved(usize, u16),
    Ask(usize, u16),
    Retry,
}

const CRC16: [u16; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = (i as u16) << 8;
        let mut j = 0;
        while j < 8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

pub(super) fn slot(key: &[u8]) -> usize {
    let tag = key
        .iter()
        .position(|b| *b == b'{')
        .and_then(|start| {
            let tail = &key[start + 1..];
            let n = tail.iter().position(|b| *b == b'}')?;
            (n != 0).then_some(&tail[..n])
        })
        .unwrap_or(key);
    let mut crc = 0u16;
    for b in tag {
        crc = (crc << 8) ^ CRC16[usize::from(((crc >> 8) as u8) ^ *b)];
    }
    usize::from(crc) % SLOTS
}

fn keys(r: &Request) -> Vec<&Bytes> {
    let mut out: Vec<_> = acl::keys::targets(r.op, &acl::name(r.op, &r.args), &r.args)
        .map(|t| t.keys.into_iter().map(|(k, _)| k).collect())
        .unwrap_or_default();
    if r.op == Op::Rvcas
        && let Some(n) = r
            .args
            .get(1)
            .and_then(|n| db::integer(n).ok())
            .and_then(|v| usize::try_from(v).ok())
        && let Some(nested) = n
            .checked_mul(2)
            .and_then(|v| v.checked_add(2))
            .and_then(|i| r.args.get(i..))
        && let Some((cmd, a)) = nested.split_first()
    {
        let op = Op::parse(cmd);
        if let Ok(targets) = acl::keys::targets(op, &acl::name(op, a), a) {
            out.extend(targets.keys.into_iter().map(|(k, _)| k));
        }
    }
    out
}

impl Local {
    pub(super) fn halt(&self) {
        self.state.fault.store(true, Ordering::Release);
    }

    fn owner(&self, s: usize) -> u16 {
        self.state.owner[s].load(Ordering::Acquire)
    }
    fn moved(&self, s: usize, node: u16, ask: bool) -> Reply {
        Reply::Error(format!(
            "{} {s} {}",
            if ask { "ASK" } else { "MOVED" },
            self.state.nodes[usize::from(node)].addr
        ))
    }
    pub(super) fn redirect(&self, db: &Db, session: &mut Session, r: &Request) -> Option<Reply> {
        if self.state.fault.load(Ordering::Acquire) {
            return Some(Reply::error("CLUSTERDOWN recovery required"));
        }
        if !self.state.covered.load(Ordering::Acquire)
            && (matches!(r.op, Op::Spublish | Op::Ssubscribe) || !keys(r).is_empty())
        {
            if session.queue.is_some() {
                session.dirty = true;
            }
            session.asking = false;
            return Some(Reply::error("CLUSTERDOWN The cluster is down"));
        }
        if matches!(r.op, Op::Replicaof | Op::Rvrepl) {
            if session.queue.is_some() {
                session.dirty = true;
            }
            return Some(Reply::error(
                "ERR replication control is disabled on local cluster shards",
            ));
        }
        if r.op == Op::Select && r.args.first().is_some_and(|db| db.as_ref() != b"0") {
            return Some(Reply::error("ERR SELECT is not allowed in cluster mode"));
        }
        if matches!(r.op, Op::Spublish | Op::Ssubscribe) {
            let s = slot(r.args.first()?);
            let owner = self.owner(s);
            let error = if r.op == Op::Ssubscribe && r.args.iter().any(|channel| slot(channel) != s)
            {
                Some(Reply::error(
                    "CROSSSLOT Channels do not hash to the same slot",
                ))
            } else if owner != self.index {
                Some(self.moved(s, owner, false))
            } else {
                None
            };
            if error.is_some() && session.queue.is_some() {
                session.dirty = true;
            }
            session.asking = false;
            return error;
        }
        if session.queue.is_some() || matches!(r.op, Op::Asking | Op::Multi) {
            return None;
        }
        let asking = std::mem::take(&mut session.asking) || r.op == Op::RestoreAsking;
        match self.route(db, keys(r).into_iter(), asking) {
            Route::Local => None,
            Route::CrossSlot => Some(Reply::error(
                "CROSSSLOT Keys in request do not hash to the same slot",
            )),
            Route::Ask(s, node) => Some(self.moved(s, node, true)),
            Route::Moved(s, node) => Some(self.moved(s, node, false)),
            Route::Retry => Some(Reply::error(
                "TRYAGAIN Multiple keys request during rehashing of slot",
            )),
        }
    }

    pub(super) fn accepts_native(&self, db: &Db, items: &[crate::kernel::Item]) -> bool {
        !self.state.fault.load(Ordering::Acquire)
            && self.state.covered.load(Ordering::Acquire)
            && matches!(
                self.route(db, items.iter().map(|i| &i.key), false),
                Route::Local
            )
    }

    fn route<'a>(
        &self,
        db: &Db,
        mut keys: impl Iterator<Item = &'a Bytes> + Clone,
        asking: bool,
    ) -> Route {
        let all = keys.clone();
        let Some(first) = keys.next() else {
            return Route::Local;
        };
        let s = slot(first);
        if keys.any(|k| slot(k) != s) {
            return Route::CrossSlot;
        }
        let owner = self.owner(s);
        if owner != self.index {
            if asking && self.state.importing[s].load(Ordering::Acquire) == self.index {
                return Route::Local;
            }
            return Route::Moved(s, owner);
        }
        let dest = self.state.migrating[s].load(Ordering::Acquire);
        if dest != NONE {
            let mut missing = false;
            let mut present = false;
            for key in all {
                if db.data.entries.contains_key(key) {
                    present = true;
                } else {
                    missing = true;
                }
                if present && missing {
                    return Route::Retry;
                }
            }
            if missing {
                return Route::Ask(s, dest);
            }
        }
        Route::Local
    }
}

pub async fn serve_cluster(
    cfg: Config,
    tls: Option<ServerTls>,
    manifest: &Path,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    serve_cluster_ready(cfg, tls, manifest, shutdown, || Ok(())).await
}

pub async fn serve_cluster_ready(
    cfg: Config,
    tls: Option<ServerTls>,
    manifest: &Path,
    shutdown: impl Future<Output = ()>,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let file: Manifest = serde_json::from_slice(&fs::read(manifest)?).map_err(io::Error::other)?;
    if !(1..=256).contains(&file.nodes.len()) {
        return Err(io::Error::other("cluster requires 1 to 256 shards"));
    }
    if cfg.tenants_file.is_some() || cfg.replica.primary.is_some() {
        return Err(io::Error::other(
            "a cluster manifest requires dedicated shard engines",
        ));
    }
    let root = manifest
        .parent()
        .unwrap_or(Path::new("."))
        .join(file.directory);
    fs::create_dir_all(&root)?;
    let mut nodes = Vec::new();
    let mut routers = Vec::new();
    let mut binds = HashSet::new();
    let telemetry = super::observability::Telemetry::start(&cfg.observability).await?;
    for spec in &file.nodes {
        if spec.redis.port() == 0
            || spec.native.port() == 0
            || !binds.insert(spec.redis)
            || !binds.insert(spec.native)
        {
            return Err(io::Error::other(
                "each shard requires two distinct fixed listener addresses",
            ));
        }
        let addr = spec.announce.unwrap_or(spec.redis);
        let id = Bytes::from(format!("{:x}", Sha1::digest(addr.to_string().as_bytes())));
        let base = root.join(std::str::from_utf8(&id).unwrap());
        fs::create_dir_all(&base)?;
        let mut c = cfg.clone();
        c.redis_bind = spec.redis;
        c.native_bind = spec.native;
        c.snapshot = Some(base.join("state.rvt"));
        c.journal = Some(base.join("changes.wal"));
        c.config_file = Some(base.join("settings.conf"));
        if cfg.audit_log.is_some() {
            c.audit_log = Some(base.join("audit.jsonl"));
        }
        c.validate()?;
        let mut opened = Router::open(&c)?;
        opened.telemetry = telemetry.clone();
        let router = Arc::new(opened);
        if router.root.engine.lock().replication.upstream.is_some() {
            return Err(io::Error::other("cluster shards must own their storage"));
        }
        if nodes.iter().any(|n: &Node| n.addr == addr) {
            return Err(io::Error::other("duplicate advertised shard address"));
        }
        nodes.push(Node {
            id,
            addr,
            engine: Arc::downgrade(&router.root.engine),
        });
        routers.push((c, router));
    }
    let (owners, config_epochs) = topology::load(&root, &nodes)?;
    let key = cfg
        .storage_key_file
        .as_deref()
        .map(super::encryption::Key::load)
        .transpose()?;
    let (epoch, revision) = feed::restore(&nodes)?;
    let state = Arc::new(State {
        nodes,
        covered: AtomicBool::new(!owners.contains(&NONE)),
        config_epochs: config_epochs.into_iter().map(AtomicU64::new).collect(),
        owner: owners.into_iter().map(AtomicU16::new).collect(),
        importing: (0..SLOTS).map(|_| AtomicU16::new(NONE)).collect(),
        migrating: (0..SLOTS).map(|_| AtomicU16::new(NONE)).collect(),
        directory: root,
        epoch,
        sequence: AtomicU64::new(revision),
        fault: AtomicBool::new(false),
        key,
    });
    coordinate::recover(&state)?;
    for (i, (_, router)) in routers.iter().enumerate() {
        let mut e = router.root.engine.lock();
        e.cluster = Some(Local {
            state: state.clone(),
            index: i as u16,
        });
        e.dbs[0].cluster_keys = Some(HashSet::new());
    }
    let (stop, _) = watch::channel(false);
    let mut workers = JoinSet::new();
    let expected = routers.len();
    let (notify, mut notifications) = tokio::sync::mpsc::unbounded_channel();
    for (cfg, router) in routers {
        let notify = notify.clone();
        let tls = tls.clone();
        let mut rx = stop.subscribe();
        workers.spawn(super::transport::listen_router(
            cfg,
            tls,
            router,
            async move {
                let _ = rx.changed().await;
            },
            move || notify.send(()).map_err(io::Error::other),
        ));
    }
    drop(notify);
    let all_ready = async {
        for _ in 0..expected {
            notifications
                .recv()
                .await
                .ok_or_else(|| io::Error::other("shard startup failed"))?;
        }
        ready()?;
        std::future::pending::<io::Result<()>>().await
    };
    let result = tokio::select! {
        _ = shutdown => Ok(()),
        result = all_ready => result,
        worker = workers.join_next() => worker.unwrap().map_err(io::Error::other)?,
    };
    stop.send_replace(true);
    while let Some(worker) = workers.join_next().await {
        worker.map_err(io::Error::other)??;
    }
    result
}
