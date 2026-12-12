use crate::server::{Engine, Session, pubsub::Membership, wire::Format};
use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::{oneshot, watch},
    task::JoinHandle,
};

const LIMIT: usize = 64 << 20;

#[derive(Clone, Copy, PartialEq)]
pub(in crate::server) enum Phase {
    Serving,
    Freeze,
    Retire,
}

pub(in crate::server) struct Links {
    pub phase: watch::Sender<Phase>,
    directory: PathBuf,
    parked: Mutex<BTreeSet<u64>>,
    relays: Mutex<Vec<JoinHandle<()>>>,
}
impl Links {
    pub fn new(directory: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            phase: watch::channel(Phase::Serving).0,
            directory,
            parked: Default::default(),
            relays: Default::default(),
        })
    }
    pub fn count(&self) -> usize {
        self.parked.lock().len()
    }
    pub fn checkpoint(&self) -> io::Result<()> {
        let ids: Vec<_> = self.parked.lock().iter().copied().collect();
        let file = self.directory.join("sessions");
        let pending = self.directory.join("sessions.next");
        std::fs::write(&pending, serde_json::to_vec(&(std::process::id(), ids))?)?;
        std::fs::rename(pending, file)
    }
    pub async fn restore(&self, max: usize) -> io::Result<Vec<(UnixStream, Seed)>> {
        if std::env::var_os("RIVET_HANDOFF_RESTORE").is_none() {
            return Ok(Vec::new());
        }
        let manifest = self.directory.join("sessions");
        let bytes = match std::fs::read(manifest) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let (pid, ids): (u32, BTreeSet<u64>) = serde_json::from_slice(&bytes)?;
        if ids.len() > max {
            return Err(io::Error::other(
                "restored sessions exceed the new client limit",
            ));
        }
        let mut sessions = Vec::with_capacity(ids.len());
        for id in ids {
            let mut socket = UnixStream::connect(path(&self.directory, pid, id)).await?;
            let len = socket.read_u32().await? as usize;
            if len > LIMIT {
                return Err(io::Error::other("invalid session handoff length"));
            }
            let mut bytes = vec![0; len];
            socket.read_exact(&mut bytes).await?;
            let mut source = io::Cursor::new(bytes.as_slice());
            let mut seed: Seed =
                bincode::deserialize_from(&mut source).map_err(io::Error::other)?;
            if let Some(flags) = bytes.get(source.position() as usize) {
                seed.client_flags = *flags;
            }
            if seed.id != id || seed.db >= 16 {
                return Err(io::Error::other("invalid restored session"));
            }
            sessions.push((socket, seed));
        }
        Ok(sessions)
    }
    pub async fn park(
        &self,
        phase: &mut watch::Receiver<Phase>,
        s: &Session,
        namespace: Option<Bytes>,
    ) -> Option<Parked> {
        let seed = Seed {
            id: s.id,
            db: s.db,
            name: s.name.clone(),
            client_flags: u8::from(s.no_touch)
                | u8::from(s.reply_off) << 1
                | u8::from(s.skip_next) << 2
                | u8::from(s.no_evict) << 3,
            addr: s.addr,
            user: s.user.clone(),
            format: s.format,
            authed: s.authed,
            namespace,
            members: s.members.clone(),
            last_journal: s.last_journal,
            last_replication: s.last_replication,
        };
        let prepare = || -> io::Result<Parked> {
            if bincode::serialized_size(&seed).map_err(io::Error::other)? >= LIMIT as u64 {
                return Err(io::Error::other("session handoff state exceeds limit"));
            }
            let mut bytes = bincode::serialize(&seed).map_err(io::Error::other)?;
            bytes.push(seed.client_flags);
            let path = path(&self.directory, std::process::id(), s.id);
            let listener = UnixListener::bind(&path)?;
            Ok(Parked {
                bytes,
                listener,
                path: SocketPath(path),
            })
        };
        let parked = match prepare() {
            Ok(parked) => parked,
            Err(error) => {
                eprintln!("cannot prepare session handoff: {error}");
                let _ = phase.wait_for(|p| *p != Phase::Freeze).await;
                return None;
            }
        };
        self.parked.lock().insert(s.id);
        let retired = loop {
            match *phase.borrow_and_update() {
                Phase::Retire => break true,
                Phase::Serving => break false,
                Phase::Freeze => {}
            }
            if phase.changed().await.is_err() {
                break false;
            }
        };
        self.parked.lock().remove(&s.id);
        retired.then_some(parked)
    }
    pub fn relay(
        &self,
        parked: Parked,
        client: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        input: Bytes,
        output: Vec<u8>,
        revoked: bool,
    ) {
        self.relays.lock().push(tokio::spawn(async move {
            let _ = parked.relay(client, input, output, revoked).await;
        }));
    }
    pub async fn finish(&self) {
        let tasks = std::mem::take(&mut *self.relays.lock());
        for task in tasks {
            let _ = task.await;
        }
    }
}
fn path(directory: &Path, pid: u32, id: u64) -> PathBuf {
    directory.join(format!("c-{pid:x}-{id:x}"))
}
struct SocketPath(PathBuf);
impl Drop for SocketPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
pub(in crate::server) struct Parked {
    listener: UnixListener,
    path: SocketPath,
    bytes: Vec<u8>,
}
impl Parked {
    async fn relay(
        self,
        mut client: impl AsyncRead + AsyncWrite + Unpin,
        input: Bytes,
        output: Vec<u8>,
        revoked: bool,
    ) -> io::Result<()> {
        let mut backend = loop {
            let (mut candidate, _) = self.listener.accept().await?;
            let hello = async {
                candidate.write_u32(self.bytes.len() as u32).await?;
                candidate.write_all(&self.bytes).await?;
                candidate.read_u8().await
            };
            if matches!(hello.await, Ok(b'G')) {
                break candidate;
            }
        };
        drop(self.path);
        if revoked {
            return client.shutdown().await;
        }
        if !output.is_empty() {
            client.write_all(&output).await?;
            client.flush().await?;
        }
        backend.write_all(&input).await?;
        tokio::io::copy_bidirectional(&mut client, &mut backend).await?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(in crate::server) struct Seed {
    pub id: u64,
    pub addr: SocketAddr,
    pub namespace: Option<Bytes>,
    pub format: Format,
    pub db: usize,
    pub authed: bool,
    pub user: Bytes,
    #[serde(skip)]
    client_flags: u8,
    pub name: Option<Bytes>,
    pub members: Membership,
    pub last_journal: u64,
    pub last_replication: u64,
}
impl Seed {
    pub fn apply(mut self, engine: &mut Engine, session: &mut Session) {
        let id = session.id;
        engine.acl.unbind(id);
        session.authed = self.authed && engine.acl.enabled(&self.user);
        session.user = self.user;
        session.db = self.db;
        session.name = self.name;
        session.no_touch = self.client_flags & 1 != 0;
        session.reply_off = self.client_flags & 2 != 0;
        session.skip_next = self.client_flags & 4 != 0;
        session.no_evict = self.client_flags & 8 != 0;
        session.format = self.format;
        session.last_journal = self.last_journal;
        session.last_replication = self.last_replication;
        engine.tracking.format(id, self.format);
        if session.authed {
            self.members.reauthorize(&engine.acl, &session.user);
            engine.acl.bind(id, &session.user);
            engine.hub.restore_members(&self.members, id, &session.peer);
            session.members = self.members;
        }
        engine.admin.observe(
            session,
            super::super::Op::Unknown,
            std::time::Instant::now(),
            false,
        );
    }
}
pub(in crate::server) struct Restore {
    pub seed: Seed,
    pub registered: oneshot::Sender<()>,
    pub gate: watch::Receiver<bool>,
}
pub(in crate::server) fn eligible(s: &Session, engine: &Engine) -> bool {
    s.queue.is_none()
        && s.watches.is_empty()
        && s.replication_stream.is_none()
        && !s.asking
        && !engine.tracking.active(s.id)
        && !engine.admin.monitors.contains_key(&s.id)
        && engine.cluster.is_none()
}
pub(in crate::server) async fn changed(phase: &mut Option<watch::Receiver<Phase>>) {
    match phase {
        Some(p) => {
            let _ = p.changed().await;
        }
        None => std::future::pending().await,
    }
}
