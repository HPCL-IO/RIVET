use super::{Engine, Reply, Session, eq, integer, persist};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Transfer {
    token: String,
    epoch: String,
    revision: u64,
    host: String,
    peer: Option<std::net::IpAddr>,
    port: u16,
}

#[derive(Clone, Default, Serialize, Deserialize)]
enum Role {
    #[default]
    Startup,
    Primary(Option<String>),
    Follower(String, u16),
    Candidate(Transfer),
    Fenced(Transfer),
}

struct Target {
    name: String,
    address: String,
    port: u16,
}
struct Pending {
    target: Option<Target>,
    deadline: Instant,
    offered: Option<Transfer>,
}

impl Session {
    pub(in crate::server) async fn resolve_failover(
        &mut self,
        args: &[Bytes],
        engine: &parking_lot::Mutex<Engine>,
    ) {
        self.failover_addresses = Box::default();
        let Some(raw) = args.windows(2).find(|w| eq(&w[0], b"TO")).map(|w| &w[1]) else {
            return;
        };
        let Ok(host) = std::str::from_utf8(raw) else {
            return;
        };
        if !self.authed
            || self.queue.is_some()
            || host.is_empty()
            || host.len() > 253
            || host.parse::<std::net::IpAddr>().is_ok()
            || !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
        {
            return;
        }
        {
            let server = engine.lock();
            if server.cluster.is_some()
                || !server.admin.independent_namespace
                || !server.acl.full_admin(&self.user)
            {
                return;
            }
        }
        if let Ok(Ok(addresses)) =
            tokio::time::timeout(Duration::from_secs(2), tokio::net::lookup_host((host, 0))).await
        {
            self.failover_addresses = addresses.take(64).map(|addr| addr.ip()).collect();
        }
    }
}

#[derive(Default)]
pub(super) struct Failover {
    path: Option<PathBuf>,
    role: Role,
    pending: Option<Pending>,
}

impl Failover {
    pub(super) fn promoted(&self, token: &[u8]) -> bool {
        matches!(&self.role, Role::Primary(Some(expected)) if expected.as_bytes() == token)
    }
    pub(super) fn fence_token(&self) -> Option<String> {
        if let Role::Fenced(t) = &self.role {
            Some(t.token.clone())
        } else {
            None
        }
    }
    pub(super) fn fenced(&self) -> bool {
        matches!(self.role, Role::Fenced(_))
    }
    fn sync_role(&self) -> io::Result<()> {
        let path = self
            .path
            .as_deref()
            .ok_or_else(|| io::Error::other("missing failover state path"))?;
        persist::sync_directory(persist::parent(path))
    }
    fn set(&mut self, role: Role) -> io::Result<()> {
        let path = self
            .path
            .as_deref()
            .ok_or_else(|| io::Error::other("persistent storage required for failover"))?;
        let parent = persist::parent(path);
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        serde_json::to_writer(file.as_file_mut(), &(1u8, &role))?;
        file.flush()?;
        file.as_file().sync_all()?;
        file.persist(path).map_err(|e| e.error)?;
        self.role = role;
        persist::sync_directory(parent)
    }
    pub(super) fn candidate(&self) -> io::Result<Option<String>> {
        if let Role::Candidate(t) = &self.role {
            self.sync_role()?;
            Ok(Some(t.token.clone()))
        } else {
            Ok(None)
        }
    }
    fn active(&self) -> bool {
        self.pending.is_some() || matches!(self.role, Role::Candidate(_) | Role::Fenced(_))
    }
    pub(super) fn status(&self) -> &'static str {
        if self.pending.is_some() {
            "waiting-for-sync"
        } else if self.active() {
            "failover-in-progress"
        } else {
            "no-failover"
        }
    }
    fn open(&mut self, source: &Path, cfg: &crate::server::Config) -> io::Result<()> {
        let mut name = source.as_os_str().to_owned();
        name.push(".failover");
        let path = PathBuf::from(name);
        for other in [
            &cfg.snapshot,
            &cfg.journal,
            &cfg.config_file,
            &cfg.acl_file,
            &cfg.native_access_file,
            &cfg.audit_log,
            &cfg.storage_key_file,
            &cfg.tenants_file,
        ]
        .into_iter()
        .flatten()
        {
            persist::separate(&path, other)?;
        }
        self.role = match std::fs::File::open(&path) {
            Ok(file) => {
                if file.metadata()?.len() > 8192 {
                    return Err(io::Error::other("failover state exceeds its size limit"));
                }
                let (version, role): (u8, Role) = serde_json::from_reader(file)?;
                if version != 1 || matches!(role, Role::Startup) {
                    return Err(io::Error::other("unknown failover state version or role"));
                }
                role
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Role::Startup,
            Err(e) => return Err(e),
        };
        self.path = Some(path);
        Ok(())
    }
}

impl Engine {
    pub(in crate::server) fn recover_failover(
        &mut self,
        cfg: &crate::server::Config,
        mut target: Option<(String, u16)>,
    ) -> io::Result<()> {
        if let Some(path) = cfg.snapshot.as_deref().or(cfg.journal.as_deref()) {
            self.replication.failover.open(path, cfg)?;
        }
        match &self.replication.failover.role {
            Role::Primary(_) => target = None,
            Role::Follower(host, port) => target = Some((host.clone(), *port)),
            Role::Candidate(t) | Role::Fenced(t) => target = Some((t.host.clone(), t.port)),
            Role::Startup => {}
        }
        if let Some((host, port)) = target {
            self.follow_peer(&host, port)?;
            if let Role::Candidate(t) = &self.replication.failover.role {
                let link = self.replication.upstream.as_mut().unwrap();
                link.epoch = t.epoch.clone().into();
                link.applied = t.revision;
                link.origin = Some((link.epoch.clone(), t.revision));
                self.replication.epoch = link.epoch.clone();
                self.replication.revision = t.revision;
            }
        }
        Ok(())
    }
    fn follow_peer(&mut self, host: &str, port: u16) -> io::Result<()> {
        match self.replicaof(&[
            Bytes::copy_from_slice(host.as_bytes()),
            port.to_string().into(),
        ]) {
            Reply::Error(e) => Err(io::Error::other(e)),
            _ => Ok(()),
        }
    }
    pub(in crate::server) fn change_role(&mut self, args: &[Bytes]) -> Reply {
        if self.replication.failover.active() {
            return Reply::error("ERR coordinated failover in progress");
        }
        if !matches!(self.replication.failover.role, Role::Startup) {
            let [host, port] = args else {
                return Reply::error(crate::server::db::ARITY);
            };
            let role = if eq(host, b"NO") && eq(port, b"ONE") {
                match &self.replication.failover.role {
                    role @ Role::Primary(_) => role.clone(),
                    _ => Role::Primary(None),
                }
            } else {
                let Ok((host, port)) = super::target_address(host, port) else {
                    return Reply::error("ERR invalid primary address or port");
                };
                Role::Follower(host.to_owned(), port)
            };
            if let Err(e) = self.replication.failover.set(role) {
                return Reply::Error(format!("MISCONF could not persist replication role: {e}"));
            }
        }
        self.replicaof(args)
    }
    fn release_failover(&mut self) {
        self.replication.failover.pending = None;
        self.admin.failover_pause.take();
        self.refresh_expiry_pause();
    }
    pub(in crate::server) fn failover_tick(&mut self) {
        if self
            .replication
            .failover
            .pending
            .as_ref()
            .is_some_and(|p| p.deadline <= Instant::now())
        {
            self.release_failover();
        }
        if matches!(self.replication.failover.role, Role::Fenced(_))
            && self
                .replication
                .upstream
                .as_ref()
                .is_some_and(|l| l.connected && l.ancestors.len() == 1)
        {
            let l = self.replication.upstream.as_ref().unwrap();
            let role = Role::Follower(l.host.clone(), l.port);
            let _ = self.replication.failover.set(role);
        }
    }
    pub(in crate::server) fn failover_command(
        &mut self,
        s: &Session,
        args: &[Bytes],
    ) -> Result<Reply, &'static str> {
        self.failover_tick();
        if self.tenant_rate.is_some()
            || self.cluster.is_some()
            || !self.acl.full_admin(&s.user)
            || self.replication.quorum_owner.is_some()
            || !self.admin.independent_namespace
            || std::env::var_os("RIVET_QUORUM_WORKER").is_some_and(|v| v == "1")
        {
            return Err("NOPERM FAILOVER requires an unrestricted standalone administrator");
        }
        if let [cmd] = args
            && eq(cmd, b"ABORT")
        {
            if self.replication.failover.pending.is_none() {
                return Err("ERR no abortable failover in progress");
            }
            self.release_failover();
            return Ok(Reply::ok());
        }
        if self.replication.upstream.is_some() || self.replication.failover.active() {
            return Err("ERR FAILOVER requires an available primary");
        }
        if self.replication.failover.path.is_none() {
            return Err("ERR FAILOVER requires a snapshot or journal for durable role changes");
        }
        let mut args = args;
        let mut target = None;
        let mut timeout = None;
        while !args.is_empty() {
            match args {
                [op, host, port, tail @ ..] if eq(op, b"TO") && target.is_none() => {
                    let port = u16::try_from(integer(port)?)
                        .ok()
                        .filter(|n| *n > 0)
                        .ok_or("ERR invalid replica port")?;
                    let name =
                        std::str::from_utf8(host).map_err(|_| "ERR invalid replica address")?;
                    let peer = self
                        .replication
                        .peers
                        .values()
                        .find(|p| {
                            p.port == port
                                && p.applied.is_some()
                                && (p.addr == name
                                    || p.addr
                                        .parse::<std::net::IpAddr>()
                                        .is_ok_and(|ip| s.failover_addresses.contains(&ip)))
                        })
                        .ok_or("ERR target is not a connected RIVET replica")?;
                    target = Some(Target {
                        name: name.to_owned(),
                        address: peer.addr.clone(),
                        port,
                    });
                    args = tail;
                }
                [op, ms, tail @ ..] if eq(op, b"TIMEOUT") && timeout.is_none() => {
                    timeout = Some(
                        u64::try_from(integer(ms)?)
                            .ok()
                            .filter(|n| *n > 0)
                            .ok_or("ERR invalid failover timeout")?,
                    );
                    args = tail;
                }
                [op, ..] if eq(op, b"FORCE") => {
                    return Err("ERR FORCE would bypass replica confirmation");
                }
                _ => return Err("ERR syntax error"),
            }
        }
        if !self
            .replication
            .peers
            .values()
            .any(|p| p.applied.is_some() && p.port != 0)
        {
            return Err("ERR no connected RIVET replica");
        }
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(timeout.unwrap_or(60_000)))
            .ok_or("ERR invalid failover timeout")?;
        self.replication.failover.pending = Some(Pending {
            target,
            deadline,
            offered: None,
        });
        self.admin.failover_pause = Some(tokio::sync::watch::channel(Some((deadline, true))).0);
        self.refresh_expiry_pause();
        Ok(Reply::ok())
    }
    pub(super) fn failover_offer(
        &mut self,
        s: &Session,
        epoch: &Bytes,
        offset: u64,
        port: u16,
    ) -> io::Result<Option<Reply>> {
        let f = &mut self.replication.failover;
        let Some(pending) = f.pending.as_mut() else {
            return Ok(None);
        };
        let Some(peer) = self.replication.peers.get(&s.id) else {
            return Ok(None);
        };
        if pending.deadline <= Instant::now()
            || port == 0
            || peer.port != port
            || peer.applied.is_none()
            || offset > peer.offered
            || self.replication.epoch != *epoch
            || self.replication.revision != offset
            || pending
                .target
                .as_ref()
                .is_some_and(|t| t.address != peer.addr || t.port != port)
        {
            return Ok(None);
        }
        if pending
            .offered
            .as_ref()
            .is_none_or(|t| t.revision != offset)
        {
            let mut nonce = [0; 16];
            getrandom::fill(&mut nonce).map_err(io::Error::other)?;
            pending.offered = Some(Transfer {
                token: format!("{:032x}", u128::from_be_bytes(nonce)),
                epoch: String::from_utf8(epoch.to_vec()).map_err(io::Error::other)?,
                revision: offset,
                host: pending
                    .target
                    .as_ref()
                    .map_or_else(|| peer.addr.clone(), |t| t.name.clone()),
                peer: Some(s.addr.ip()),
                port,
            });
        }
        let t = pending.offered.as_ref().unwrap();
        if t.peer != Some(s.addr.ip()) || t.port != port {
            return Ok(None);
        }
        Ok(Some(Reply::Array(vec![
            Reply::text("PREPARE-FAILOVER"),
            Reply::Bulk(epoch.clone()),
            Reply::Int(offset as i64),
            Reply::Bulk(epoch.clone()),
            Reply::Int(offset as i64),
            Reply::Bulk(t.token.clone().into()),
        ])))
    }
    pub(super) fn failover_ready(&mut self, s: &Session, token: &Bytes) -> io::Result<Reply> {
        if let Role::Fenced(t) = &self.replication.failover.role
            && t.token.as_bytes() == token.as_ref()
            && t.peer == Some(s.addr.ip())
        {
            self.replication.failover.sync_role()?;
            return Ok(Reply::Bulk(Bytes::from_static(b"COMMIT")));
        }
        let pending = self.replication.failover.pending.as_ref();
        let Some(t) = pending
            .filter(|p| p.deadline > Instant::now())
            .and_then(|p| p.offered.as_ref())
            .filter(|t| {
                t.token.as_bytes() == token.as_ref()
                    && t.peer == Some(s.addr.ip())
                    && t.revision == self.replication.revision
            })
            .cloned()
        else {
            return Ok(Reply::Bulk(Bytes::from_static(b"CANCEL")));
        };
        let persisted = self.replication.failover.set(Role::Fenced(t.clone()));
        if !self.replication.failover.fenced() {
            persisted?;
            return Err(io::Error::other("role change not recorded"));
        }
        self.follow_peer(&t.host, t.port)?;
        let link = self.replication.upstream.as_mut().unwrap();
        link.epoch = t.epoch.clone().into();
        link.applied = t.revision;
        link.origin = Some((link.epoch.clone(), t.revision));
        self.release_failover();
        persisted?;
        Ok(Reply::Bulk(Bytes::from_static(b"COMMIT")))
    }
    pub(super) fn prepare_promotion(
        &mut self,
        token: &Bytes,
        epoch: &Bytes,
        revision: u64,
    ) -> io::Result<()> {
        if token.len() != 32 || !token.iter().all(u8::is_ascii_hexdigit) {
            return Err(io::Error::other("invalid failover token"));
        }
        let link = self
            .replication
            .upstream
            .as_ref()
            .ok_or_else(|| io::Error::other("replica role required"))?;
        if link.epoch != *epoch
            || link.applied != revision
            || self.replication.epoch != *epoch
            || self.replication.revision != revision
            || link.ancestors.len() != 1
        {
            return Err(io::Error::other("failover cursor or topology mismatch"));
        }
        let t = Transfer {
            token: String::from_utf8(token.to_vec()).map_err(io::Error::other)?,
            epoch: String::from_utf8(epoch.to_vec()).map_err(io::Error::other)?,
            revision,
            host: link.host.clone(),
            peer: None,
            port: link.port,
        };
        if self.journal.is_some() {
            self.sync_journal()?;
        } else {
            self.reap_snapshot();
            if self.snapshot_job.is_some() {
                return Err(io::Error::other("snapshot already running"));
            }
            self.save()?;
        }
        self.replication.failover.set(Role::Candidate(t))
    }
    pub(super) fn finish_promotion(&mut self, token: &str, commit: bool) -> io::Result<()> {
        let Role::Candidate(t) = &self.replication.failover.role else {
            return Err(io::Error::other("no prepared failover"));
        };
        if t.token != token {
            return Err(io::Error::other("failover token changed"));
        }
        if !commit {
            return self
                .replication
                .failover
                .set(Role::Follower(t.host.clone(), t.port));
        }
        let prepared = self.replication.failover.role.clone();
        if let Err(e) = self
            .replication
            .failover
            .set(Role::Primary(Some(token.to_owned())))
        {
            self.replication.failover.role = prepared;
            return Err(e);
        }
        if let Reply::Error(e) = self.replicaof(&["NO".into(), "ONE".into()]) {
            self.replication.failover.role = prepared;
            return Err(io::Error::other(e));
        }
        Ok(())
    }
}
