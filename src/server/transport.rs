use super::{
    Engine, ServerTls, Session,
    pubsub::{Delivery, Peer},
    wire::{self, Format, Reply},
};
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::{future::Future, io, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    sync::{Semaphore, mpsc, watch},
    task::JoinSet,
    time::{self, timeout},
};
pub struct Config {
    pub redis_bind: SocketAddr,
    pub native_bind: SocketAddr,
    pub password: Option<Bytes>,
    pub ring_capacity: usize,
    pub snapshot: Option<PathBuf>,
    pub journal: Option<PathBuf>,
    pub journal_fsync: super::Fsync,
    pub storage_key_file: Option<PathBuf>,
    pub snapshot_interval: Duration,
    pub max_clients: usize,
    pub config_file: Option<PathBuf>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            redis_bind: ([127, 0, 0, 1], 6379).into(),
            native_bind: ([127, 0, 0, 1], 6380).into(),
            password: None,
            ring_capacity: 4096,
            snapshot: None,
            journal: None,
            journal_fsync: Default::default(),
            storage_key_file: None,
            snapshot_interval: Duration::from_secs(60),
            max_clients: 4096,
            config_file: None,
        }
    }
}
impl Config {
    pub fn validate(&self) -> io::Result<()> {
        if (!self.redis_bind.ip().is_loopback() || !self.native_bind.ip().is_loopback())
            && self.password.as_ref().is_none_or(Bytes::is_empty)
        {
            return Err(io::Error::other(
                "a non-loopback listener requires RIVET_PASSWORD or RIVET_PASSWORD_FILE",
            ));
        }
        if self.ring_capacity == 0 || self.max_clients == 0 || self.snapshot_interval.is_zero() {
            return Err(io::Error::other(
                "ring capacity, max clients and snapshot interval must be positive",
            ));
        }
        Ok(())
    }
}
pub async fn serve(cfg: Config, shutdown: impl Future<Output = ()>) -> io::Result<()> {
    listen(cfg, None, shutdown).await
}

pub async fn serve_with_tls(
    cfg: Config,
    tls: ServerTls,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    listen(cfg, Some(tls), shutdown).await
}

async fn listen(
    cfg: Config,
    tls: Option<ServerTls>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    cfg.validate()?;
    let (stop, _) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let tls = match tls {
        Some(settings) => Some(settings.start(stop.subscribe(), &mut tasks).await?),
        None => None,
    };
    let db = Arc::new(Mutex::new(Engine::new(&cfg)?));
    let redis = TcpListener::bind(cfg.redis_bind).await?;
    let native = TcpListener::bind(cfg.native_bind).await?;
    eprintln!(
        "RIVET {} ready. Redis {}. Native {}.",
        env!("CARGO_PKG_VERSION"),
        redis.local_addr()?,
        native.local_addr()?
    );
    let clients = Arc::new(Semaphore::new(cfg.max_clients));
    let mut id = 0u64;
    let mut expire = time::interval(Duration::from_millis(100));
    expire.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut save = time::interval(cfg.snapshot_interval);
    let mut sync = time::interval(Duration::from_secs(1));
    sync.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    save.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    save.tick().await;
    tokio::pin!(shutdown);
    loop {
        let (conn, native) = tokio::select! {
            _ = &mut shutdown => break,
            _ = expire.tick() => {
                let mut engine = db.lock();
                let now = engine.now();
                let mut completed = Vec::new();
                for space in &mut engine.dbs {
                    space.expire_due(now, 128);
                    space.serve_blocked(now, &mut completed);
                }
                let rev = engine.commit_journal()?.unwrap_or(0);
                for (tx, reply) in completed {
                    let _ = tx.send((reply, rev));
                }
                continue;
            }
            _ = sync.tick(), if cfg.journal.is_some() && cfg.journal_fsync == super::Fsync::Everysec => {
                db.lock().sync_journal()?;
                continue;
            }
            _ = save.tick(), if cfg.snapshot.is_some() => {
                if let Err(error) = db.lock().save() {
                    eprintln!("snapshot write failed: {error}");
                }
                continue;
            }
            result = redis.accept() => (result?, false),
            result = native.accept() => (result?, true),
            _ = tasks.join_next(), if !tasks.is_empty() => continue,
        };
        let Ok(limit) = clients.clone().try_acquire_owned() else {
            drop(conn);
            continue;
        };
        let db = db.clone();
        let mut shutdown = stop.subscribe();
        let tls = tls.as_ref().map(|receiver| receiver.borrow().clone());
        id += 1;
        tasks.spawn(async move {
            let _permit = limit;
            let stream = conn.0;
            if stream.set_nodelay(true).is_err() {
                return;
            }
            if let Some(acceptor) = tls {
                let handshake = timeout(Duration::from_secs(5), acceptor.accept(stream));
                tokio::select! {
                    _ = shutdown.changed() => {}
                    result = handshake => {
                        if let Ok(Ok(stream)) = result {
                            let _ = connection(stream, db, native, id, conn.1, shutdown).await;
                        }
                    }
                }
            } else {
                let _ = connection(stream, db, native, id, conn.1, shutdown).await;
            }
        });
    }
    stop.send_replace(true);
    while tasks.join_next().await.is_some() {}
    if cfg.snapshot.is_some() {
        db.lock().save()?;
    }
    db.lock().sync_journal()?;
    Ok(())
}
async fn write(stream: &mut (impl AsyncWrite + Unpin), b: &[u8]) -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        stream.write_all(b).await?;
        stream.flush().await
    })
    .await
    .map_err(io::Error::other)?
}
async fn connection(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    db: Arc<Mutex<Engine>>,
    native: bool,
    id: u64,
    addr: SocketAddr,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    if native {
        let mut magic = [0; 4];
        timeout(Duration::from_secs(5), stream.read_exact(&mut magic))
            .await
            .map_err(io::Error::other)??;
        if magic != wire::MAGIC {
            return Err(io::Error::other("invalid native protocol version"));
        }
    }
    let (tx, mut pushes) = mpsc::channel::<Delivery>(256);
    let (close, mut slow) = watch::channel(false);
    let peer = Peer {
        tx,
        close,
        budget: Arc::new(Semaphore::new(16 * 1024 * 1024)),
    };
    let mut s = Session {
        addr,
        id,
        last_journal: 0,
        db: 0,
        name: None,
        format: if native {
            Format::Native
        } else {
            Format::Resp2
        },
        authed: db.lock().password.is_none(),
        quit: false,
        members: Default::default(),
        peer,
        watches: vec![],
        queue: None,
        queued_bytes: 0,
        dirty: false,
        rollback: false,
    };
    {
        let mut engine = db.lock();
        engine.connections += 1;
        engine.total_connections += 1;
        engine.admin.clients.insert(id, (addr, s.peer.clone()));
    }
    let result = async {
        let mut input = BytesMut::with_capacity(8192);
        let mut output = Vec::with_capacity(8192);
        loop {
            if *stop.borrow() || *slow.borrow() {
                break;
            }
            output.clear();
            for _ in 0..128 {
                let r = match wire::request(&mut input, native) {
                    Ok(Some(r)) => r,
                    Ok(None) => break,
                    Err(_) => {
                        wire::encode(&Reply::error("ERR Protocol error"), s.format, &mut output);
                        s.quit = true;
                        break;
                    }
                };
                let (replies, waiting) = loop {
                    let mut paused = {
                        let mut engine = db.lock();
                        match engine.pause_for(&s, &r) {
                            Some(paused) => paused,
                            None => break engine.execute(&mut s, r),
                        }
                    };
                    if !output.is_empty() {
                        write(&mut stream, &output).await?;
                        output.clear();
                    }
                    tokio::select! {
                        _ = time::sleep_until(paused.0.into()) => {},
                        _ = paused.1.changed() => {},
                        _ = stop.changed() => return Ok(()),
                        _ = slow.changed() => return Ok(()),
                    }
                };
                for reply in replies {
                    wire::encode(&reply, s.format, &mut output);
                }
                if let Some(mut wait) = waiting {
                    if !output.is_empty() {
                        write(&mut stream, &output).await?;
                        output.clear();
                    }
                    let deadline = wait.deadline;
                    let timer = async {
                        match deadline {
                            Some(end) => time::sleep_until(end.into()).await,
                            None => std::future::pending().await,
                        }
                    };
                    tokio::pin!(timer);
                    loop {
                        let mut buffer = (&mut input).limit(8192);
                        tokio::select! {
                            result = async {
                                match &mut wait.response {
                                    Some(response) => response.await,
                                    None => std::future::pending().await,
                                }
                            } => {
                                let (reply, revision) = result.map_err(io::Error::other)?;
                                s.last_journal = s.last_journal.max(revision);
                                wire::encode(&reply, s.format, &mut output);
                                break;
                            }
                            _ = &mut timer => {
                                let mut engine = db.lock();
                                engine.dbs[s.db].blocked.cancel(id);
                                let reply = if let Some(response) = &mut wait.response {
                                    let (reply, revision) = response.try_recv().unwrap_or((wait.empty, 0));
                                    s.last_journal = s.last_journal.max(revision);
                                    reply
                                } else {
                                    engine.acknowledgements(s.last_journal)
                                };
                                wire::encode(&reply, s.format, &mut output);
                                break;
                            }
                            _ = stop.changed() => return Ok(()),
                            _ = slow.changed() => return Ok(()),
                            delivery = pushes.recv() => {
                                if let Some(delivery) = delivery {
                                    let mut bytes = Vec::new();
                                    wire::encode(&delivery.value, s.format, &mut bytes);
                                    write(&mut stream, &bytes).await?;
                                }
                            }
                            n = stream.read_buf(&mut buffer) => {
                                if n? == 0 { return Ok(()); }
                                if input.len() > wire::MAX_FRAME {
                                    return Err(io::Error::other("blocked connection input limit reached"));
                                }
                            }
                        }
                    }
                }
                if s.quit || output.len() >= 65536 {
                    break;
                }
            }
            if !output.is_empty() {
                write(&mut stream, &output).await?;
                if output.capacity() > 1024 * 1024 {
                    output = Vec::with_capacity(8192);
                }
                if s.quit {
                    break;
                }
                if let Ok(d) = pushes.try_recv() {
                    let mut b = Vec::new();
                    wire::encode(&d.value, s.format, &mut b);
                    write(&mut stream, &b).await?;
                }
                continue;
            }
            let mut read_buffer = (&mut input).limit(8192);
            tokio::select! {
                _ = stop.changed() => break,
                _ = slow.changed() => break,
                delivery = pushes.recv() => {
                    if let Some(delivery) = delivery {
                        wire::encode(&delivery.value, s.format, &mut output);
                        write(&mut stream, &output).await?;
                    }
                }
                count = stream.read_buf(&mut read_buffer) => {
                    if count? == 0 { break; }
                }
            }
        }
        Ok(())
    }
    .await;
    {
        let mut db = db.lock();
        db.connections -= 1;
        db.admin.monitors.remove(&id);
        db.admin.clients.remove(&id);
        db.dbs[s.db].blocked.cancel(id);
        db.unwatch(&mut s);
        db.hub.cleanup(&s.members, s.id);
    }
    result?;
    timeout(Duration::from_secs(5), stream.shutdown())
        .await
        .map_err(io::Error::other)?
}
