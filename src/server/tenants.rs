use super::{
    Config, Engine,
    acl::Registry,
    persist,
    scripts::Running,
    wire::{NamedRequest as Request, Op},
};
use bytes::Bytes;
use parking_lot::Mutex;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};
use tokio::sync::Semaphore;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    tenants: Vec<Definition>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    name: String,
    directory: PathBuf,
    acl_file: PathBuf,
    native_access_file: Option<PathBuf>,
    memory_bytes: u64,
    ops_per_second: u32,
    max_connections: usize,
}

pub(super) struct Rate {
    per_second: u32,
    state: Mutex<(Instant, u128)>,
}
impl Rate {
    fn new(per_second: u32) -> Self {
        Self {
            per_second,
            state: Mutex::new((Instant::now(), u128::from(per_second) * 1_000_000_000)),
        }
    }
    pub fn take(&self) -> Result<(), &'static str> {
        self.take_many(1)
    }
    pub(super) fn take_many(&self, count: usize) -> Result<(), &'static str> {
        let mut state = self.state.lock();
        let now = Instant::now();
        let capacity = u128::from(self.per_second) * 1_000_000_000;
        let fresh = now.duration_since(state.0).as_nanos() * u128::from(self.per_second);
        state.0 = now;
        state.1 = state.1.saturating_add(fresh).min(capacity);
        state.1 = state
            .1
            .checked_sub(count as u128 * 1_000_000_000)
            .ok_or("BUSY tenant operations-per-second quota reached")?;
        Ok(())
    }
}

pub(super) struct Endpoint {
    pub engine: Arc<Mutex<Engine>>,
    pub running: Arc<Running>,
    pub acl: Arc<Registry>,
    pub slots: Option<Arc<Semaphore>>,
    pub rate: Option<Arc<Rate>>,
    pub name: Option<Bytes>,
    pub save: bool,
    pub sync: bool,
}
impl Endpoint {
    fn open(cfg: &Config, tenant: Option<&Definition>) -> io::Result<Self> {
        let mut engine = Engine::new(cfg)?;
        if tenant.is_some() {
            engine.replication.upstream = None;
        }
        let rate = tenant.map(|t| Arc::new(Rate::new(t.ops_per_second)));
        engine.tenant_rate = rate.clone();
        if let Some(t) = tenant {
            engine.admin.set_memory_ceiling(t.memory_bytes);
            engine.track_memory(true);
            if engine.live_bytes() > t.memory_bytes {
                return Err(io::Error::other(format!(
                    "tenant {} exceeds its configured memory quota at startup",
                    t.name
                )));
            }
        }
        Ok(Self {
            acl: engine.acl.clone(),
            running: engine.running.clone(),
            engine: Arc::new(Mutex::new(engine)),
            slots: tenant.map(|t| Arc::new(Semaphore::new(t.max_connections))),
            name: tenant.map(|t| Bytes::copy_from_slice(t.name.as_bytes())),
            rate,
            save: cfg.snapshot.is_some(),
            sync: cfg.snapshot.is_some() && cfg.journal.is_none()
                || cfg.journal.is_some() && cfg.journal_fsync == super::Fsync::Everysec,
        })
    }
}
pub(super) struct Router {
    pub telemetry: Option<Arc<super::observability::Telemetry>>,
    pub root: Arc<Endpoint>,
    names: BTreeMap<Bytes, Arc<Endpoint>>,
}
impl Router {
    pub fn open(cfg: &Config) -> io::Result<Self> {
        let mut tenants = Vec::new();
        let mut names = BTreeMap::new();
        if let Some(path) = &cfg.tenants_file {
            let dir = path.parent().unwrap_or(Path::new("."));
            let mut data = Vec::new();
            fs::File::open(path)?
                .take(1024 * 1024 + 1)
                .read_to_end(&mut data)?;
            if data.len() > 1024 * 1024 {
                return Err(io::Error::other("tenant manifest is too large"));
            }
            let manifest: Manifest = serde_json::from_slice(&data).map_err(io::Error::other)?;
            let mut files: Vec<PathBuf> = [
                &cfg.acl_file,
                &cfg.native_access_file,
                &cfg.audit_log,
                &cfg.snapshot,
                &cfg.journal,
                &cfg.config_file,
                &cfg.storage_key_file,
                &cfg.tenants_file,
            ]
            .into_iter()
            .filter_map(|v| v.clone())
            .collect();
            for t in manifest.tenants {
                if t.name.is_empty()
                    || t.name.len() > 128
                    || !t
                        .name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                    || t.memory_bytes == 0
                    || t.ops_per_second == 0
                    || t.max_connections == 0
                    || t.max_connections > Semaphore::MAX_PERMITS
                {
                    return Err(io::Error::other("invalid tenant name or quota"));
                }
                if tenants
                    .iter()
                    .any(|(other, _): &(Definition, Config)| other.name == t.name)
                {
                    return Err(io::Error::other("duplicate tenant name"));
                }
                let directory = dir.join(&t.directory);
                fs::create_dir_all(&directory)?;
                let mut local = cfg.clone();
                local.tenants_file = None;
                local.replica = Default::default();
                local.password = None;
                local.acl_file = Some(dir.join(&t.acl_file));
                local.native_access_file = t.native_access_file.as_ref().map(|path| dir.join(path));
                local.audit_log = Some(directory.join("audit.jsonl"));
                local.snapshot = Some(directory.join("data.rvt"));
                local.journal = Some(directory.join("effects.rvlog"));
                local.config_file = Some(directory.join("server.conf"));
                local.max_clients = t.max_connections;
                for path in [
                    &local.acl_file,
                    &local.native_access_file,
                    &local.audit_log,
                    &local.snapshot,
                    &local.journal,
                    &local.config_file,
                ]
                .into_iter()
                .flatten()
                {
                    for prior in &files {
                        persist::separate(path, prior)?;
                    }
                    files.push(path.clone());
                }
                tenants.push((t, local));
            }
        }
        let root = Arc::new(Endpoint::open(cfg, None)?);
        for (t, local) in tenants {
            names.insert(
                Bytes::copy_from_slice(t.name.as_bytes()),
                Arc::new(Endpoint::open(&local, Some(&t))?),
            );
        }
        Ok(Self {
            root,
            names,
            telemetry: None,
        })
    }
    pub fn shared(&self) -> bool {
        !self.names.is_empty()
    }
    pub fn endpoints(&self) -> impl Iterator<Item = &Arc<Endpoint>> {
        std::iter::once(&self.root).chain(self.names.values())
    }
    pub fn select(
        &self,
        request: &mut Request,
        addr: std::net::SocketAddr,
    ) -> Result<Arc<Endpoint>, &'static str> {
        let Some(i) = username(request) else {
            return Ok(self.root.clone());
        };
        let (users, pass) = request.args.split_at_mut(i + 1);
        self.select_user(&mut users[i], &pass[0], addr)
    }
    pub(super) fn select_user(
        &self,
        user: &mut Bytes,
        password: &Bytes,
        addr: std::net::SocketAddr,
    ) -> Result<Arc<Endpoint>, &'static str> {
        let Some(sep) = user.iter().position(|b| *b == b'/') else {
            return Ok(self.root.clone());
        };
        let target = self
            .names
            .get(&user[..sep])
            .ok_or("WRONGPASS invalid username-password pair or user is disabled")?;
        let local = user.slice(sep + 1..);
        if !target.acl.credentials(&local, password, addr) {
            return Err("WRONGPASS invalid username-password pair or user is disabled");
        }
        *user = local;
        Ok(target.clone())
    }
}
fn username(r: &Request) -> Option<usize> {
    if r.op == Op::Auth && r.args.len() == 2 {
        return Some(0);
    }
    if r.op != Op::Hello {
        return None;
    }
    let mut i = 1;
    while i < r.args.len() {
        if r.args[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < r.args.len() {
            return Some(i + 1);
        }
        if r.args[i].eq_ignore_ascii_case(b"SETNAME") && i + 1 < r.args.len() {
            i += 2;
        } else {
            break;
        }
    }
    None
}
pub(super) fn qualify(request: &mut Request, tenant: &[u8]) -> Result<(), &'static str> {
    if let Some(i) = username(request) {
        let user = &request.args[i];
        if let Some(sep) = user.iter().position(|b| *b == b'/') {
            if &user[..sep] != tenant {
                return Err("ERR tenant selection requires a new connection");
            }
            request.args[i] = user.slice(sep + 1..);
        }
    }
    Ok(())
}
