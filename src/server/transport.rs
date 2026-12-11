use super::{
    Engine, Session,
    pubsub::{Delivery, Peer},
    wire::{self, Format, Reply},
};
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::{future::Future, io, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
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
    pub snapshot_interval: Duration,
    pub max_clients: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            redis_bind: ([127, 0, 0, 1], 6379).into(),
            native_bind: ([127, 0, 0, 1], 6380).into(),
            password: None,
            ring_capacity: 4096,
            snapshot: None,
            snapshot_interval: Duration::from_secs(60),
            max_clients: 4096,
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
    cfg.validate()?;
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
    let (stop, _) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let mut id = 0u64;
    let mut expire = time::interval(Duration::from_millis(100));
    expire.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut save = time::interval(cfg.snapshot_interval);
    save.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    save.tick().await;
    tokio::pin!(shutdown);
    loop {
        let (conn, native) = tokio::select! {
            _ = &mut shutdown => break,
            _ = expire.tick() => {
                let mut engine = db.lock();
                let now = engine.now();
                for space in &mut engine.dbs {
                    space.expire_due(now, 128);
                }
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
        let shutdown = stop.subscribe();
        id += 1;
        tasks.spawn(async move {
            let _permit = limit;
            let _ = connection(conn.0, db, native, id, shutdown).await;
        });
    }
    stop.send_replace(true);
    while tasks.join_next().await.is_some() {}
    if cfg.snapshot.is_some() {
        db.lock().save()?;
    }
    Ok(())
}
async fn write(stream: &mut TcpStream, b: &[u8]) -> io::Result<()> {
    timeout(Duration::from_secs(5), stream.write_all(b))
        .await
        .map_err(io::Error::other)?
}
async fn connection(
    mut stream: TcpStream,
    db: Arc<Mutex<Engine>>,
    native: bool,
    id: u64,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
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
        id,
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
    };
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
                let replies = db.lock().dispatch(&mut s, r);
                for reply in replies {
                    wire::encode(&reply, s.format, &mut output);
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
        db.unwatch(&mut s);
        db.hub.cleanup(&s.members, s.id);
    }
    result
}
