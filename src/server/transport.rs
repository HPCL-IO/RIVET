use super::{
    Engine, ServerTls, Session,
    pubsub::{Delivery, Peer},
    tenants::Router,
    wire::{self, Format, NamedRequest as Request, Op, Reply},
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU8, Ordering};
use std::{future::Future, io, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{Notify, Semaphore, mpsc, watch},
    task::JoinSet,
    time::{self, timeout},
};
mod buffers;
mod listeners;
pub(super) use listeners::Listeners;
mod v2;
#[derive(Clone)]
pub struct Config {
    pub migrate_targets: Vec<SocketAddr>,
    pub enable_shutdown: bool,
    pub enable_debug: bool,
    pub resp_enabled: bool,
    pub observability: super::Observability,
    pub tier_directory: Option<PathBuf>,
    pub tier_min_bytes: usize,
    pub tier_hot_bytes: usize,
    pub uring_network: bool,
    pub network_poll: Duration,
    pub extensions: super::extensions::Extensions,
    pub tenants_file: Option<PathBuf>,
    pub replica: super::ReplicaConfig,
    pub redis_bind: SocketAddr,
    pub native_bind: SocketAddr,
    pub password: Option<Bytes>,
    pub ring_capacity: usize,
    pub snapshot: Option<PathBuf>,
    pub journal: Option<PathBuf>,
    pub journal_fsync: super::Fsync,
    pub storage_key_file: Option<PathBuf>,
    pub config_file: Option<PathBuf>,
    pub acl_file: Option<PathBuf>,
    pub native_access_file: Option<PathBuf>,
    pub audit_log: Option<PathBuf>,
    pub snapshot_interval: Duration,
    pub max_clients: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            enable_shutdown: false,
            enable_debug: false,
            resp_enabled: true,
            tier_directory: None,
            tier_min_bytes: 256 << 10,
            tier_hot_bytes: 16 << 20,
            uring_network: false,
            network_poll: Duration::ZERO,
            observability: Default::default(),
            tenants_file: None,
            extensions: Default::default(),
            replica: Default::default(),
            redis_bind: ([127, 0, 0, 1], 6379).into(),
            native_bind: ([127, 0, 0, 1], 6380).into(),
            password: None,
            ring_capacity: 4096,
            snapshot: None,
            journal: None,
            journal_fsync: Default::default(),
            storage_key_file: None,
            config_file: None,
            acl_file: None,
            native_access_file: None,
            audit_log: None,
            snapshot_interval: Duration::from_secs(60),
            max_clients: 4096,
            migrate_targets: Vec::new(),
        }
    }
}
impl Config {
    pub fn validate(&self) -> io::Result<()> {
        if std::env::var_os("RIVET_REDIS_COMPAT").is_some() && !super::redis_compat() {
            return Err(io::Error::other("RIVET_REDIS_COMPAT must be 8.0 or unset"));
        }
        if self.replica.tls_ca.is_none()
            && (self.replica.identity.is_some() || self.replica.tls_name.is_some())
        {
            return Err(io::Error::other(
                "replication TLS options require RIVET_REPL_TLS_CA",
            ));
        }
        if ((self.resp_enabled && !self.redis_bind.ip().is_loopback())
            || !self.native_bind.ip().is_loopback())
            && self.acl_file.is_none()
            && self.password.as_ref().is_none_or(Bytes::is_empty)
        {
            return Err(io::Error::other(
                "a non-loopback listener requires RIVET_PASSWORD or RIVET_PASSWORD_FILE",
            ));
        }
        if self.network_poll > Duration::from_millis(1) {
            return Err(io::Error::other(
                "RIVET_NETWORK_POLL_US must be between 0 and 1000",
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
    serve_ready(cfg, None, shutdown, || Ok(())).await
}

pub async fn serve_with_tls(
    cfg: Config,
    tls: ServerTls,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    serve_ready(cfg, Some(tls), shutdown, || Ok(())).await
}

pub async fn serve_ready(
    cfg: Config,
    tls: Option<ServerTls>,
    shutdown: impl Future<Output = ()>,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    cfg.validate()?;
    let mut opened = Router::open(&cfg)?;
    opened.telemetry = super::observability::Telemetry::start(&cfg.observability).await?;
    let router = Arc::new(opened);
    listen_router(cfg, tls, router, shutdown, ready).await
}

pub(super) async fn listen_router(
    mut cfg: Config,
    tls: Option<ServerTls>,
    router: Arc<Router>,
    shutdown: impl Future<Output = ()>,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let (stop, _) = watch::channel(false);
    let (request_stop, mut requested) = tokio::sync::oneshot::channel();
    let allow_shutdown = cfg.enable_shutdown
        && cfg.tenants_file.is_none()
        && router.root.engine.lock().cluster.is_none();
    if allow_shutdown {
        router.root.engine.lock().shutdown = Some(request_stop);
    }
    let mut save_on_exit = true;
    let mut tasks = JoinSet::new();
    let activity = if !cfg.network_poll.is_zero()
        && tokio::runtime::Handle::current().runtime_flavor()
            == tokio::runtime::RuntimeFlavor::CurrentThread
    {
        let activity = Arc::new(NetworkActivity {
            budget: cfg.network_poll,
            ..Default::default()
        });
        tasks.spawn(poll_after_io(activity.clone(), stop.subscribe()));
        Some(activity)
    } else {
        None
    };
    let tls = match tls {
        Some(settings) => {
            let passwords = {
                let mut engine = router.root.engine.lock();
                engine.admin.tls_key_path = Some(settings.identity.private_key.clone());
                engine.admin.tls_key_pass.subscribe()
            };
            Some(
                settings
                    .start(passwords, stop.subscribe(), &mut tasks)
                    .await?,
            )
        }
        None => None,
    };
    let mutable = super::redis_compat()
        && cfg.resp_enabled
        && cfg.tenants_file.is_none()
        && !cfg.uring_network
        && router.root.engine.lock().cluster.is_none()
        && std::env::var_os("RIVET_HANDOFF_FDS").is_none();
    let (port, limit) = router.root.engine.lock().admin.configured_listener();
    if port.is_some() || limit.is_some() {
        if !mutable {
            return Err(io::Error::other(
                "saved listener settings require a standalone Redis compatibility listener",
            ));
        }
        if let Some(port) = port {
            cfg.resp_enabled = port != 0;
            cfg.redis_bind.set_port(port);
        }
        if let Some(limit) = limit {
            cfg.max_clients = limit;
        }
    }
    let (mut redis, mut native, mut handoff) = super::handoff::listeners(&cfg, &router).await?;
    let redis_addr = redis
        .as_ref()
        .map(|socket| socket.local_addr())
        .transpose()?;
    let mut replica = cfg.replica.clone();
    if replica.password.is_none() {
        replica.password = cfg.password.clone();
    }
    let listeners = Arc::new(Listeners::new(
        &cfg,
        redis_addr.map_or(0, |addr| addr.port()),
        mutable,
    ));
    {
        let mut engine = router.root.engine.lock();
        engine.listeners = Some(listeners.clone());
        engine.update_query_limit();
    }
    tasks.spawn(super::replication::supervise(
        router.root.engine.clone(),
        replica,
        stop.subscribe(),
    ));
    // Only this loop admits new clients. A lower limit leaves existing sessions alive.
    let clients = Arc::new(Semaphore::new(Semaphore::MAX_PERMITS));
    let connected = || Semaphore::MAX_PERMITS - clients.available_permits();
    let mut id = 0u64;
    #[cfg(unix)]
    let (gate, _) = watch::channel(false);
    #[cfg(unix)]
    if let Some(links) = &handoff.links {
        for (stream, seed) in links.restore(cfg.max_clients).await? {
            let (registered, rx) = tokio::sync::oneshot::channel();
            let mut client = Client::new(
                seed.format == Format::Native,
                seed.id,
                seed.addr,
                &handoff,
                activity.clone(),
            );
            id = id.max(seed.id);
            client.descriptor = i64::from(std::os::fd::AsRawFd::as_raw_fd(&stream));
            client.restore = Some(super::handoff::sessions::Restore {
                seed,
                registered,
                gate: gate.subscribe(),
            });
            let router = router.clone();
            let shutdown = stop.subscribe();
            let limit = clients
                .clone()
                .try_acquire_owned()
                .map_err(io::Error::other)?;
            tasks.spawn(async move {
                let _limit = limit;
                let _ = connection(stream, router, client, shutdown).await;
            });
            rx.await
                .map_err(|_| io::Error::other("failed to restore session"))?;
        }
    }
    ready()?;
    handoff.ready().await?;
    #[cfg(unix)]
    gate.send_replace(true);
    eprintln!(
        "RIVET {} ready. Redis {}. Native {}.",
        env!("CARGO_PKG_VERSION"),
        redis_addr.map_or_else(|| "off".into(), |addr| addr.to_string()),
        native.local_addr()?
    );
    let mut expire = time::interval(Duration::from_millis(100));
    expire.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut save = time::interval(cfg.snapshot_interval.min(Duration::from_secs(1)));
    let mut sync = time::interval(Duration::from_secs(1));
    sync.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    save.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    save.tick().await;
    tokio::pin!(shutdown);
    loop {
        let draining = handoff.draining();
        if draining && handoff.step(&router, connected()).await? {
            break;
        }
        let (conn, native) = tokio::select! {
            _ = listeners.changed.notified(), if mutable && !draining => {
                if let Some(next) = listeners.next.lock().take() {
                    redis = next.map(super::listener::Listener::Tcp);
                }
                continue;
            }
            result = handoff.request(), if !draining => { result?; continue; }
            _ = time::sleep(Duration::from_millis(5)), if draining => continue,
            _ = &mut shutdown => break,
            request = &mut requested, if allow_shutdown => {
                save_on_exit = request.unwrap_or(true);
                break;
            }
            _ = expire.tick() => {
                let mut period = Duration::from_secs(1);
                for endpoint in router.endpoints() {
                    let Some(mut engine) = endpoint.engine.try_lock() else { period = period.min(expire.period()); continue };
                    let (interval, due) = engine.admin.cron();
                    period = period.min(interval);
                    if !due { continue; }
                    engine.failover_tick();
                    engine.replication.redis_heartbeat();
                    engine.migration.prune();
                    if engine.cron_paused { continue; }
                    engine.maintain_client_buffers();
                    if engine.admin.failover_pause.is_some() { continue; }
                    engine.run_trigger()?;
                    let now = engine.now();
                    if engine.active_expire {
                        let started = engine.admin.latency_clock();
                        for space in &mut engine.dbs {
                            space.expire_due(now, 128);
                        }
                        engine.admin.expire_latency(started, now);
                    }
                    let mut completed = engine.wake_waiters(true, 0, now);
                    engine.commit_waiters(&mut completed)?;
                }
                if period != expire.period() {
                    expire = time::interval_at(time::Instant::now() + period, period);
                    expire.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
                }
                continue;
            }
            _ = sync.tick(), if router.endpoints().any(|e| e.sync) => {
                for endpoint in router.endpoints().filter(|e| e.sync) {
                    let mut engine = acquire(&endpoint.engine).await;
                    if engine.journal.as_ref().is_some_and(|log| log.policy == super::Fsync::Everysec) {engine.sync_journal()?;}
                }
                continue;
            }
            _ = save.tick(), if router.endpoints().any(|e|e.save) => {
                for endpoint in router.endpoints().filter(|e| e.save) {
                    let mut engine = acquire(&endpoint.engine).await;
                    if engine.cron_paused { continue; }
                    engine.reap_snapshot();
                    let changes = engine.total_changes().saturating_sub(engine.saved_changes);
                    if engine.snapshot_job.is_none() && engine.admin.snapshot_due(changes) && let Err(error) = engine.start_snapshot() {
                        eprintln!("cannot start snapshot: {error}");
                    }
                }
                continue;
            }
            result = async { redis.as_mut().unwrap().accept().await }, if !draining && redis.is_some() => (result?, false),
            result = native.accept(), if !draining => (result?, true),
            _ = tasks.join_next(), if !tasks.is_empty() => continue,
        };
        if connected() >= listeners.limit.load(Ordering::Acquire) {
            if !native && tls.is_none() {
                let mut stream = conn.0;
                let _ = timeout(
                    Duration::from_millis(5),
                    stream.write_all(b"-ERR max number of clients reached\r\n"),
                )
                .await;
            }
            continue;
        }
        let Ok(limit) = clients.clone().try_acquire_owned() else {
            drop(conn);
            continue;
        };
        let router = router.clone();
        let mut shutdown = stop.subscribe();
        let tls = tls.as_ref().map(|receiver| receiver.borrow().clone());
        id += 1;
        let mut client = Client::new(native, id, conn.1, &handoff, activity.clone());
        match &conn.0 {
            super::listener::Stream::Tcp(socket) => {
                client.local = socket.local_addr().ok();
                #[cfg(unix)]
                {
                    client.descriptor = i64::from(std::os::fd::AsRawFd::as_raw_fd(socket));
                }
                #[cfg(windows)]
                {
                    client.descriptor =
                        std::os::windows::io::AsRawSocket::as_raw_socket(socket) as i64;
                }
            }
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            super::listener::Stream::Ring(_) => {}
        }
        tasks.spawn(async move {
            let _permit = limit;
            let stream = conn.0;
            if let Some(acceptor) = tls {
                let handshake = timeout(Duration::from_secs(5), acceptor.accept(stream));
                tokio::select! {
                    _ = shutdown.changed() => {}
                    result = handshake => {
                        if let Ok(Ok(stream)) = result {
                            let _ = connection(stream, router, client, shutdown).await;
                        }
                    }
                }
            } else {
                let _ = connection(stream, router, client, shutdown).await;
            }
        });
    }
    stop.send_replace(true);
    while tasks.join_next().await.is_some() {}
    for endpoint in router.endpoints() {
        let db = &endpoint.engine;
        db.lock().admin.snapshot_delay.store(0, Ordering::Relaxed);
        if endpoint.save {
            let pending = db.lock().snapshot_job.clone();
            if let Some(mut job) = pending {
                let _ = job.wait_for(Option::is_some).await;
            }
            if save_on_exit {
                db.lock().save()?;
            }
        }
        db.lock().sync_journal()?;
    }
    drop(router);
    handoff.finish().await
}
async fn acquire(db: &Mutex<Engine>) -> parking_lot::MutexGuard<'_, Engine> {
    for _ in 0..4 {
        if let Some(engine) = db.try_lock() {
            return engine;
        }
        tokio::task::yield_now().await;
    }
    loop {
        if let Some(engine) = db.try_lock() {
            return engine;
        }
        time::sleep(Duration::from_millis(1)).await;
    }
}

struct ConnectionSession {
    session: Session,
    engine: Arc<Mutex<Engine>>,
}
impl Deref for ConnectionSession {
    type Target = Session;
    fn deref(&self) -> &Session {
        &self.session
    }
}
impl DerefMut for ConnectionSession {
    fn deref_mut(&mut self) -> &mut Session {
        &mut self.session
    }
}
impl Drop for ConnectionSession {
    fn drop(&mut self) {
        let mut db = self.engine.lock();
        let s = &mut self.session;
        db.acl.unbind(s.id);
        db.admin.monitors.remove(&s.id);
        db.disconnect_tracking(s.id);
        db.admin.close_client(s.id);
        db.replication.disconnect(s.id);
        db.connections -= 1;
        db.dbs[s.db].blocked.cancel(s.id);
        db.unwatch(s);
        db.hub.cleanup(&s.members, s.id);
    }
}

fn runs_lua(r: &Request) -> bool {
    let op = if r.op == Op::Rvcas {
        let nested = r
            .args
            .get(1)
            .and_then(|n| super::integer(n).ok())
            .and_then(|n| usize::try_from(n).ok())
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(2))
            .and_then(|index| r.args.get(index));
        nested.map_or(Op::Unknown, |name| Op::parse(name))
    } else {
        r.op
    };
    matches!(
        op,
        Op::Eval | Op::Evalsha | Op::EvalRo | Op::EvalshaRo | Op::Fcall | Op::FcallRo
    ) || r.op == Op::Function
        && r.args
            .first()
            .is_some_and(|s| s.eq_ignore_ascii_case(b"LOAD") || s.eq_ignore_ascii_case(b"RESTORE"))
}

enum Buffered {
    Done,
    More,
    Request(Request),
    Replies(super::Replies),
}

fn consume(input: &mut BytesMut, count: usize) {
    if count == input.len() {
        input.clear();
    } else if count != 0 {
        input.advance(count);
    }
}

fn small_reply(reply: &Reply) -> bool {
    match reply {
        Reply::Simple(_) | Reply::Int(_) | Reply::Null => true,
        Reply::Bulk(value) => value.len() <= 4096,
        _ => false,
    }
}

fn before_reply(
    session: &mut Session,
    pushes: &mut mpsc::Receiver<Delivery>,
    output: &mut Vec<u8>,
) {
    for _ in 0..std::mem::take(&mut session.pre_reply_pushes) {
        let Ok(delivery) = pushes.try_recv() else {
            break;
        };
        wire::encode(&delivery.value, session.format, output);
    }
}

fn drain_buffered(
    engine: &mut Engine,
    session: &mut Session,
    input: &mut BytesMut,
    output: &mut Vec<u8>,
    native: bool,
    pushes: &mut mpsc::Receiver<Delivery>,
) -> Buffered {
    let mut remaining = 32;
    let format = session.format;
    if let Some(mut strings) = engine.simple_strings(session) {
        let mut read = 0;
        while remaining != 0 {
            let Ok(Some(frame)) = wire::string_frame(&input[read..], native) else {
                break;
            };
            strings.case = if native {
                wire::CommandCase::UPPER
            } else {
                wire::CommandCase::capture(&input[read + 8..read + 11])
            };
            if let Some(value) = frame.value {
                consume(input, read);
                read = 0;
                let args = wire::take_string_pair(input, frame.end, frame.key, value);
                match strings.set_owned(args) {
                    Ok(None) => wire::ok(format, output),
                    Ok(Some(reply)) if small_reply(&reply) => wire::encode(&reply, format, output),
                    Ok(Some(reply)) => return Buffered::Replies(smallvec::smallvec![reply]),
                    Err([key, value]) => {
                        return Buffered::Request(Request {
                            op: Op::Set,
                            case: strings.case,
                            args: smallvec::smallvec![key, value],
                        });
                    }
                }
            } else {
                let key = &input[read + frame.key.start..read + frame.key.end];
                let Some(value) = strings.get_heap_string(key) else {
                    break;
                };
                read += frame.end;
                match value {
                    Some(bytes) if bytes.len() <= 4096 => wire::bulk(output, format, bytes),
                    Some(bytes) => {
                        consume(input, read);
                        return Buffered::Replies(smallvec::smallvec![Reply::Bulk(bytes.clone())]);
                    }
                    None => wire::encode(&Reply::Null, format, output),
                }
            }
            remaining -= 1;
            if output.len() >= 65536 || read == input.len() {
                consume(input, read);
                return Buffered::Done;
            }
        }
        consume(input, read);
    }
    for _ in 0..remaining {
        let parsed = if session.authed && engine.redis_session(session) {
            wire::redis_request(input, engine.admin.bulk_limit())
        } else {
            wire::request_named(input, native)
        };
        let mut request = match parsed {
            Ok(Some(request)) => request,
            Ok(None) => return Buffered::Done,
            Err(error) => {
                engine.admin.errors.lock().record("ERR Protocol error");
                wire::encode(
                    &Reply::Error(format!("ERR Protocol error: {error}")),
                    session.format,
                    output,
                );
                session.quit = true;
                return Buffered::Done;
            }
        };
        if !super::transactions::single_db_operation(request.op)
            || engine.pause_for(session, &request).is_some()
        {
            return Buffered::Request(request);
        }
        let op = request.op;
        let (replies, waiting) = engine.execute(session, &mut request);
        debug_assert!(waiting.is_none());
        before_reply(session, pushes, output);
        for reply in &replies {
            super::admin::ErrorStats::response(&engine.admin.errors, reply, op, session.format);
        }
        match replies.as_slice() {
            [reply] if small_reply(reply) => wire::encode(reply, session.format, output),
            _ => return Buffered::Replies(replies),
        }
        if output.len() >= 65536 || input.is_empty() {
            return Buffered::Done;
        }
    }
    Buffered::More
}

async fn read_available(
    stream: &mut (impl AsyncRead + Unpin),
    input: &mut BytesMut,
) -> io::Result<usize> {
    input.reserve(8192);
    let mut target = input.limit(8192);
    let read = stream.read_buf(&mut target);
    tokio::pin!(read);
    std::future::poll_fn(|cx| {
        std::task::Poll::Ready(match read.as_mut().poll(cx) {
            std::task::Poll::Ready(result) => result,
            std::task::Poll::Pending => Ok(0),
        })
    })
    .await
}

async fn reject(
    stream: &mut (impl AsyncWrite + Unpin),
    native: bool,
    message: &str,
) -> io::Result<()> {
    let mut bytes = Vec::new();
    wire::encode(
        &Reply::error(message),
        if native {
            Format::Native
        } else {
            Format::Resp2
        },
        &mut bytes,
    );
    write(stream, &bytes).await
}
async fn large_reply(
    stream: &mut (impl AsyncWrite + Unpin),
    out: &mut Vec<u8>,
    format: Format,
    reply: &Reply,
    peer: &Peer,
) -> io::Result<()> {
    if let Reply::Bulk(value) = reply
        && value.len() >= 65536
    {
        // Send large values directly from the stored bytes, preserving pipelined ordering.
        use std::io::Write;
        if peer.pressure.limited() {
            peer.pressure
                .output(out.len() + value.len() + 24, &peer.close)?;
            if out.len() + value.len() + 24 < peer.pressure.flush_at() {
                wire::encode_large(reply, format, out);
                return Ok(());
            }
        }
        write!(out, "${}\r\n", value.len())?;
        write(stream, out).await?;
        out.clear();
        client_write(stream, value, peer).await?;
        out.extend_from_slice(b"\r\n");
    } else {
        wire::encode_large(reply, format, out);
    }
    Ok(())
}

async fn client_write(
    stream: &mut (impl AsyncWrite + Unpin),
    bytes: &[u8],
    peer: &Peer,
) -> io::Result<()> {
    if !peer.pressure.limited() && bytes.len() <= 16 << 10 {
        return write(stream, bytes).await;
    }
    peer.pressure.output(bytes.len(), &peer.close)?;
    let send = async {
        stream.write_all(bytes).await?;
        stream.flush().await
    };
    tokio::pin!(send);
    let first = std::future::poll_fn(|cx| std::task::Poll::Ready(send.as_mut().poll(cx))).await;
    let result = match first {
        std::task::Poll::Ready(result) => result,
        std::task::Poll::Pending => {
            let mut close = peer.close.subscribe();
            if *close.borrow() {
                return Err(io::Error::other("client closed"));
            }
            tokio::select! {
                result = timeout(peer.pressure.timeout(), send) => result.map_err(io::Error::other)?,
                _ = close.changed() => Err(io::Error::other("client closed")),
            }
        }
    };
    peer.pressure.output(0, &peer.close)?;
    result
}

pub(super) async fn write(stream: &mut (impl AsyncWrite + Unpin), b: &[u8]) -> io::Result<()> {
    let send = async {
        stream.write_all(b).await?;
        stream.flush().await
    };
    tokio::pin!(send);
    let first = std::future::poll_fn(|cx| std::task::Poll::Ready(send.as_mut().poll(cx))).await;
    match first {
        std::task::Poll::Ready(result) => result,
        std::task::Poll::Pending => timeout(Duration::from_secs(5), send)
            .await
            .map_err(io::Error::other)?,
    }
}
#[derive(Default)]
struct NetworkActivity {
    budget: Duration,
    last_idle_read: Mutex<Option<std::time::Instant>>,
    state: AtomicU8,
    wake: Notify,
}

impl NetworkActivity {
    const IDLE: u8 = 0;
    const POLLING: u8 = 1;
    const RECEIVED: u8 = 2;

    fn starts_burst(&self, now: std::time::Instant) -> bool {
        self.last_idle_read
            .lock()
            .replace(now)
            .is_some_and(|last| now.saturating_duration_since(last) <= self.budget)
    }

    fn received(&self) {
        match self.state.load(Ordering::Acquire) {
            Self::RECEIVED => return,
            Self::IDLE if !self.starts_burst(std::time::Instant::now()) => return,
            _ => {}
        }
        if self.state.swap(Self::RECEIVED, Ordering::AcqRel) == Self::IDLE {
            self.wake.notify_one();
        }
    }
}

async fn poll_after_io(activity: Arc<NetworkActivity>, mut stop: watch::Receiver<bool>) {
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            _ = activity.wake.notified() => {}
        }
        activity
            .state
            .store(NetworkActivity::POLLING, Ordering::Release);
        let mut deadline = std::time::Instant::now() + activity.budget;
        loop {
            tokio::task::yield_now().await;
            let now = std::time::Instant::now();
            if activity.state.load(Ordering::Acquire) == NetworkActivity::RECEIVED {
                if *stop.borrow() {
                    return;
                }
                activity
                    .state
                    .store(NetworkActivity::POLLING, Ordering::Release);
                deadline = now + activity.budget;
            } else if now >= deadline
                && activity
                    .state
                    .compare_exchange(
                        NetworkActivity::POLLING,
                        NetworkActivity::IDLE,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
            {
                break;
            }
        }
    }
}

struct Client {
    local: Option<SocketAddr>,
    descriptor: i64,
    activity: Option<Arc<NetworkActivity>>,
    native: bool,
    id: u64,
    addr: SocketAddr,
    #[cfg(unix)]
    links: Option<Arc<super::handoff::sessions::Links>>,
    #[cfg(unix)]
    restore: Option<super::handoff::sessions::Restore>,
}
impl Client {
    fn new(
        native: bool,
        id: u64,
        addr: SocketAddr,
        _handoff: &super::handoff::Control,
        activity: Option<Arc<NetworkActivity>>,
    ) -> Self {
        Self {
            activity,
            local: None,
            descriptor: -1,
            native,
            id,
            addr,
            #[cfg(unix)]
            links: _handoff.links.clone(),
            #[cfg(unix)]
            restore: None,
        }
    }
    fn fresh(&self) -> bool {
        #[cfg(unix)]
        if self.restore.is_some() {
            return false;
        }
        true
    }
}
async fn connection(
    mut stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    router: Arc<Router>,
    client: Client,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    let (native, id, addr) = (client.native, client.id, client.addr);
    let mut typed = false;
    if native && client.fresh() {
        let mut magic = [0; 4];
        timeout(Duration::from_secs(5), stream.read_exact(&mut magic))
            .await
            .map_err(io::Error::other)??;
        typed = &magic == crate::rvt2::MAGIC;
        if !typed && magic != wire::MAGIC {
            return Err(io::Error::other("invalid native protocol version"));
        }
    }
    let mut input = BytesMut::with_capacity(8192);
    let mut first = None;
    let mut typed_first = None;
    let endpoint = if typed && router.shared() {
        let Some(mut request) =
            timeout(Duration::from_secs(5), v2::receive(&mut stream, &mut input))
                .await
                .map_err(io::Error::other)??
        else {
            return Ok(());
        };
        let target = match &mut request.command {
            crate::rvt2::Command::Auth { user, password } => match router
                .select_user(user, password, addr)
            {
                Ok(target) => target,
                Err(_) => {
                    return v2::reject(&mut stream, request.id, crate::kernel::Fault::Auth).await;
                }
            },
            _ => router.root.clone(),
        };
        typed_first = Some(request);
        target
    } else if router.shared() && client.fresh() {
        let read = async {
            loop {
                if let Some(request) = wire::request_named(&mut input, native)? {
                    return Ok::<_, io::Error>(request);
                }
                let mut buffer = (&mut input).limit(8192);
                if stream.read_buf(&mut buffer).await? == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "incomplete first command",
                    ));
                }
            }
        };
        let mut request = tokio::select! {
            _=stop.changed()=>return Ok(()),
            v=timeout(Duration::from_secs(5),read)=>v.map_err(io::Error::other)??,
        };
        let selected = match router.select(&mut request, addr) {
            Ok(endpoint) => endpoint,
            Err(error) => {
                reject(&mut stream, native, error).await?;
                return Ok(());
            }
        };
        first = Some(request);
        selected
    } else {
        router.root.clone()
    };
    #[cfg(unix)]
    let endpoint = if let Some(restoring) = &client.restore {
        router
            .endpoints()
            .find(|e| e.name == restoring.seed.namespace)
            .cloned()
            .ok_or_else(|| io::Error::other("missing namespace during upgrade"))?
    } else {
        endpoint
    };
    let _tenant_connection = match &endpoint.slots {
        Some(slots) => match slots.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                if let Some(first) = typed_first {
                    return v2::reject(&mut stream, first.id, crate::kernel::Fault::Capacity).await;
                }
                reject(&mut stream, native, "ERR tenant connection quota reached").await?;
                return Ok(());
            }
        },
        None => None,
    };
    let db = endpoint.engine.clone();
    let control = (&endpoint.running, &endpoint.acl);
    let (cluster, errors, listeners) = {
        let engine = endpoint.engine.lock();
        (
            engine.cluster.clone(),
            engine.admin.errors.clone(),
            engine.listeners.clone(),
        )
    };
    let large_resp = !native && super::redis_compat() && !router.shared() && cluster.is_none();
    let input_limit = || {
        if native {
            return wire::MAX_FRAME;
        }
        let ceiling = if large_resp { 1 << 30 } else { wire::MAX_FRAME };
        listeners.as_ref().map_or(ceiling, |state| {
            state.query.load(Ordering::Acquire).min(ceiling)
        })
    };
    let (tx, mut pushes) = mpsc::channel::<Delivery>(if large_resp { 16_384 } else { 256 });
    let (close, mut slow) = watch::channel(false);
    let peer = Peer {
        tx,
        close,
        budget: Arc::new(Semaphore::new(if large_resp {
            256 << 20
        } else {
            16 << 20
        })),
        pressure: Default::default(),
    };
    let buffers = Arc::new(super::admin::Buffers::default());
    let authed = {
        let mut engine = acquire(&db).await;
        engine.admin.open_client(id, addr, peer.clone(), native);
        engine
            .admin
            .attach_socket(id, client.local, client.descriptor, buffers.clone());
        if !typed {
            engine.tracking.format(
                id,
                if native {
                    Format::Native
                } else {
                    Format::Resp2
                },
            );
        }
        engine.connections += 1;
        engine.total_connections += 1;
        let open = engine.acl.default_open();
        if open {
            engine.acl.bind(id, &Bytes::from_static(b"default"));
        }
        open
    };
    if typed {
        let mut s = super::native::NativeSession {
            id,
            addr,
            db: 0,
            authed,
            user: Bytes::from_static(b"default"),
            engine: db,
        };
        return tokio::select! {
            biased;
            _=stop.changed()=>Ok(()),
            _=slow.changed()=>Ok(()),
            r=v2::run(&mut stream,&endpoint,&mut s,input,typed_first,client.activity.as_deref())=>r,
        };
    }
    let mut release_watches = false;
    let mut s = ConnectionSession {
        engine: db.clone(),
        session: Session {
            pre_reply_pushes: 0,
            no_touch: false,
            no_evict: false,
            reply_off: false,
            skip_next: false,
            asking: false,
            id,
            addr,
            rollback: false,
            last_journal: 0,
            last_replication: 0,
            replication_stream: None,
            failover_addresses: Box::default(),
            redis_reader: Default::default(),
            db: 0,
            name: None,
            format: if native {
                Format::Native
            } else {
                Format::Resp2
            },
            authed,
            user: Bytes::from_static(b"default"),
            quit: false,
            members: Default::default(),
            peer: peer.clone(),
            watches: vec![],
            queue: None,
            queued_bytes: 0,
            dirty: false,
        },
    };
    #[cfg(unix)]
    let links = client.links;
    #[cfg(unix)]
    let mut phase = links.as_ref().map(|l| l.phase.subscribe());
    #[cfg(unix)]
    let mut relay = None;
    #[cfg(unix)]
    if let Some(mut restoring) = client.restore {
        {
            let mut engine = acquire(&db).await;
            restoring.seed.apply(&mut engine, &mut s);
        }
        restoring
            .registered
            .send(())
            .map_err(|_| io::Error::other("upgrade cancelled"))?;
        if !*restoring.gate.borrow() {
            restoring.gate.changed().await.map_err(io::Error::other)?;
        }
        stream.write_u8(b'G').await?;
    }
    let result = async {
        let mut output = Vec::with_capacity(1024);
        let mut query = buffers::Query::default();
        loop {
            #[cfg(unix)]
            let freezing = phase.as_mut().is_some_and(|p| {
                *p.borrow_and_update() == super::handoff::sessions::Phase::Freeze
            });
            #[cfg(unix)]
            let can_park = freezing && first.is_none() && !*slow.borrow()
                && super::handoff::sessions::eligible(&s, &db.lock());
            #[cfg(unix)]
            if can_park
                && let (Some(links), Some(phase)) = (&links, &mut phase)
                && let Some(parked) = links.park(phase, &s, endpoint.name.clone()).await
            {
                let mut pending = Vec::new();
                while let Ok(delivery) = pushes.try_recv() {
                    wire::encode(&delivery.value, s.format, &mut pending);
                }
                relay = Some((parked, pending));
                break;
            }
            if *stop.borrow() || *slow.borrow() {
                break;
            }
            output.clear();
            let flush_at = peer.pressure.flush_at();
            if first.is_none() && !peer.pressure.limited() && !s.reply_off && !s.skip_next
                && !input.is_empty() && input.len() <= 65536
                && cluster.is_none() && endpoint.name.is_none() && router.telemetry.is_none()
            {
                for pass in 0..4 {
                    let buffered = {
                        let Some(mut engine) = db.try_lock() else { break };
                        drain_buffered(&mut engine, &mut s, &mut input, &mut output, native, &mut pushes)
                    };
                    match buffered {
                        Buffered::More => continue,
                        Buffered::Done => {
                            if !input.is_empty() && !output.is_empty() && output.len() < 65536
                                && !s.quit && pass < 3 && input.len() < 8192
                                && let Some(activity) = &client.activity
                            {
                                let extra = read_available(&mut stream, &mut input).await?;
                                if input.len() > input_limit() { return Ok(()); }
                                if extra > 0 {
                                    activity.received();
                                    continue;
                                }
                            }
                        }
                        Buffered::Request(request) => first = Some(request),
                        Buffered::Replies(replies) => {
                            for reply in &replies {
                                if large_resp {
                                    large_reply(&mut stream, &mut output, s.format, reply, &peer).await?;
                                } else {
                                    wire::encode(reply, s.format, &mut output);
                                }
                            }
                        }
                    }
                    break;
                }
            }
            let flush_batch = !output.is_empty() && first.is_none();
            let mut processed = 0;
            for _ in 0..128 {
                if s.quit || flush_batch || output.len() >= flush_at { break; }
                let initial=first.is_some();
                let mut r = match first.take().map(|r|Ok(Some(r))).unwrap_or_else(|| {
                    if large_resp && s.authed { wire::redis_request(&mut input, listeners.as_ref().map_or(wire::MAX_FRAME, |s|s.bulk.load(Ordering::Acquire))) }
                    else { wire::request_named(&mut input, native) }
                }) {
                    Ok(Some(r)) => r,
                    Ok(None) => break,
                    Err(error) => {
                        errors.lock().record("ERR Protocol error");
                        wire::encode(&Reply::Error(format!("ERR Protocol error: {error}")), s.format, &mut output);
                        s.quit = true;
                        break;
                    }
                };
                processed += 1;
                if r.op == Op::Client {
                    let argv = r.op.name().len() + r.args.iter().map(Bytes::len).sum::<usize>();
                    buffers.observe(&input, &output, argv);
                }
                let skip = std::mem::take(&mut s.skip_next);
                let reply_on = r.op == Op::Client && matches!(&r.args[..], [cmd, mode] if cmd.eq_ignore_ascii_case(b"REPLY") && mode.eq_ignore_ascii_case(b"ON"));
                let mut observation = router.telemetry.as_ref().map(|t| t.observe(r.op, s.format));
                if endpoint.name.is_some() && matches!(r.op, Op::Rvrepl | Op::Replicaof | Op::Sync | Op::Psync | Op::Replconf | Op::Debug) {
                    errors.lock().record("NOPERM replication control is disabled in tenant namespaces");
                    if s.queue.is_some() {s.dirty=true;}
                    if !s.reply_off && !skip {wire::encode(&Reply::error("NOPERM replication control is disabled in tenant namespaces"),s.format,&mut output);}continue;
                }
                if endpoint.name.is_some() && r.op == Op::Migrate {
                    if s.queue.is_some() {s.dirty=true;}
                    let reason = "NOPERM outbound migration is disabled in tenant namespaces";
                    errors.lock().record(reason);
                    if !s.reply_off && !skip {wire::encode(&Reply::error(reason),s.format,&mut output);}continue;
                }
                if let Some(tenant)=&endpoint.name && let Err(error)=super::tenants::qualify(&mut r,tenant) {
                    errors.lock().record(error);
                    if !s.reply_off && !skip {wire::encode(&Reply::error(error),s.format,&mut output);}continue;
                }
                if let Some(rate)=&endpoint.rate && !initial && r.op!=Op::Quit
                    && let Err(error)=rate.take() {
                    errors.lock().record(error);
                    if s.queue.is_some() {s.dirty=true;}
                    if !s.reply_off && !skip {wire::encode(&Reply::error(error),s.format,&mut output);}continue;
                }
                let redis_sync = matches!(r.op, Op::Sync | Op::Psync);
                if redis_sync && s.authed && s.queue.is_none() {
                    let delay = {
                        let engine = acquire(&db).await;
                        if engine.acl.full_admin(&s.user) { engine.admin.sync_delay() } else { Duration::ZERO }
                    };
                    if !delay.is_zero() {
                        tokio::select! {
                            _ = time::sleep(delay) => {},
                            _ = stop.changed() => return Ok(()),
                            _ = slow.changed() => return Ok(()),
                        }
                    }
                }
                if r.op == Op::Failover {
                    s.resolve_failover(&r.args, &db).await;
                }
                let command = r.op;
                let immediate = s.authed && s.queue.is_none()
                    && (s.format != Format::Resp2 || s.members.count() == 0)
                    && matches!(r.op, Op::Script | Op::Function) && r.args.len() == 1;
                let kill=immediate && r.args[0].eq_ignore_ascii_case(b"KILL");
                let stats=immediate && r.op==Op::Function && r.args[0].eq_ignore_ascii_case(b"STATS");
                let (replies, waiting) = if kill || stats {
                    let reply = match control.1.check(&s.user,r.op,&r.args,"toplevel",s.addr) {
                        Err(e)=>{let _=control.1.audit(&s,r.op,&r.args,"denied");Reply::Error(e)},
                        Ok(())=>match control.1.audit(&s,r.op,&r.args,"requested") {
                            Err(e)=>Reply::Error(format!("MISCONF administrator audit log: {e}")),
                            Ok(()) if kill=>control.0.kill(r.op),
                            Ok(())=>control.0.stats(),
                        }
                    };
                    (smallvec::smallvec![reply],None)
                } else { let mut previous_pause = None; 'execute: loop {
                    let coordinated=cluster.as_ref().filter(|c|c.coordinated(&s,&r)).cloned();
                    let run_on_worker = coordinated.is_some() || ((r.op == Op::Migrate || runs_lua(&r)) && s.queue.is_none()) || (r.op == Op::Exec && s.queue.as_ref().is_some_and(|q| q.iter().any(runs_lua)));
                    let mut paused = {
                        let mut attempts = 0;
                        let mut engine = loop {
                            if let Some(mut engine) = db.try_lock() {
                                if std::mem::take(&mut release_watches) {
                                    engine.unwatch(&mut s);
                                }
                                break engine;
                            }
                            if s.authed && control.0.busy() {
                                break 'execute (smallvec::smallvec![match control.1.check(&s.user, r.op, &r.args, "toplevel", s.addr) {
                                    Err(reason) => {
                                        let _ = control.1.audit(&s,r.op,&r.args,"denied");
                                        Reply::Error(reason)
                                    }
                                    Ok(()) => s.busy_command(&r, &mut release_watches),
                                }], None);
                            }
                            if attempts < 4 {
                                attempts += 1;
                                tokio::task::yield_now().await;
                            } else {
                                time::sleep(Duration::from_millis(1)).await;
                            }
                        };
                        drop(previous_pause.take());
                        match engine.pause_for(&s, &r) {
                            Some(paused) => Some(paused),
                            None if run_on_worker => None,
                            None => break engine.execute(&mut s, &mut r),
                        }
                    };
                    let Some(mut paused) = paused.take() else {
                        let engine = db.clone();
                        let (session,result) = tokio::task::spawn_blocking(move || {
                            let result = if let Some(local)=coordinated{local.execute(&mut s,r)}else{engine.lock().execute(&mut s,&mut r)};
                            (s,result)
                        }).await.map_err(io::Error::other)?;
                        s=session;
                        break result;
                    };
                    if !output.is_empty() {
                        client_write(&mut stream, &output, &peer).await?;
                        output.clear();
                    }
                    tokio::select! {
                        _ = time::sleep_until(paused.0.into()) => {},
                        _ = paused.1.changed() => {},
                        _ = stop.changed() => return Ok(()),
                        _ = slow.changed() => return Ok(()),
                    }
                    previous_pause = Some(paused.1);
                }};
                if let Some(obs) = &mut observation { obs.failed = replies.iter().any(super::observability::failed); }
                let reset = command == Op::Reset && matches!(replies.as_slice(), [Reply::Simple("RESET")]);
                before_reply(&mut s, &mut pushes, &mut output);
                if reset { while pushes.try_recv().is_ok() {} }
                let replies_enabled = !s.reply_off && !s.skip_next && (reset || !skip || reply_on && matches!(replies.as_slice(), [Reply::Simple("OK")]));
                if peer.pressure.dropped_reply() && replies_enabled {
                    return Err(io::Error::other("client output buffer limit reached"));
                }
                for reply in replies {
                    super::admin::ErrorStats::response(&errors,&reply,command,s.format);
                    if large_resp && !redis_sync && replies_enabled {
                        large_reply(&mut stream, &mut output, s.format, &reply, &peer).await?;
                    } else if redis_sync && (s.redis_reader.snapshot.is_some() || s.redis_reader.psync.is_some()) {
                        if !output.is_empty() { client_write(&mut stream, &output, &peer).await?; output.clear(); }
                    } else if redis_sync || replies_enabled || matches!(reply, Reply::Push(_)) {
                        wire::encode(&reply, s.format, &mut output);
                    }
                    if redis_sync && let Some(mut session) = s.redis_reader.psync.take() {
                        let cursor = std::sync::atomic::AtomicU64::new(session.next);
                        let mut changes = session.changed.clone();
                        let pressure = async {
                            loop {
                                let end = *changes.borrow_and_update();
                                let start = cursor.load(Ordering::Acquire);
                                peer.pressure.backlog(end, start, &peer.close);
                                if changes.changed().await.is_err() { return Ok(()); }
                            }
                        };
                        tokio::pin!(pressure);
                        write(&mut stream, session.header.as_bytes()).await?;
                        if let Some(snapshot) = s.redis_reader.snapshot.take() {
                            tokio::select! {
                                result = snapshot.send(&mut stream) => result?,
                                _ = stop.changed() => return Ok(()),
                                _ = slow.changed() => return Ok(()),
                                result = &mut pressure, if !s.redis_reader.rdb_only => return result,
                            }
                        }
                        if s.redis_reader.rdb_only { return Ok(()); }
                        let (mut reader, mut writer) = tokio::io::split(&mut stream);
                        let acknowledgements = async {
                            loop {
                                while let Some(request) = wire::request(&mut input, false)? {
                                    if request.op != Op::Replconf || !acquire(&db).await.replication.redis_ack(s.id, &request.args) {
                                        return Err(io::Error::other("invalid Redis replication acknowledgement"));
                                    }
                                }
                                if input.len() >= 1024 { return Err(io::Error::other("oversized Redis acknowledgement")); }
                                let room = 1024 - input.len();
                                if reader.read_buf(&mut (&mut input).limit(room)).await? == 0 { return Ok(()); }
                            }
                        };
                        let publish = async {
                            loop {
                                let next = acquire(&db).await.replication.redis_chunk(s.id, session.next)?;
                                if let Some(bytes) = next {
                                    write(&mut writer, &bytes).await?;
                                    session.next += bytes.len() as u64;
                                    cursor.store(session.next, Ordering::Release);
                                    let end = *session.changed.borrow();
                                    peer.pressure.backlog(end, session.next, &peer.close);
                                } else if session.changed.changed().await.is_err() {
                                    return Ok(());
                                }
                            }
                        };
                        return tokio::select! {
                            result = acknowledgements => result,
                            result = publish => result,
                            result = &mut pressure => result,
                            _ = stop.changed() => Ok(()),
                            _ = slow.changed() => Ok(()),
                        };
                    }
                    if redis_sync && let Some(snapshot) = s.redis_reader.snapshot.take() {
                        tokio::select! {
                            result = snapshot.send(&mut stream) => result?,
                            _ = stop.changed() => return Ok(()),
                            _ = slow.changed() => return Ok(()),
                        }
                        if s.redis_reader.rdb_only { return Ok(()); }
                        loop {
                            output.clear();
                            tokio::select! {
                                _ = stop.changed() => return Ok(()),
                                _ = slow.changed() => return Ok(()),
                                _ = stream.read_u8() => return Ok(()),
                                delivery = pushes.recv() => {
                                    let Some(delivery) = delivery else {return Ok(())};
                                    wire::encode(&delivery.value, s.format, &mut output);
                                    client_write(&mut stream, &output, &peer).await?;
                                }
                            }
                        }
                    }
                }
                if let Some(mut wait) = waiting {
                    if let Some(obs) = &mut observation { obs.failed = true; }
                    if !output.is_empty() {
                        client_write(&mut stream, &output, &peer).await?;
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
                            biased;
                            result = async {
                                match &mut wait.response {
                                    Some(response) => response.await,
                                    None => std::future::pending().await,
                                }
                            } => {
                                let (reply, revision) = result.map_err(io::Error::other)?;
                                s.last_journal = s.last_journal.max(revision);
                                if super::db::pop::blocking(command) || matches!(command, Op::Xread | Op::Xreadgroup) {
                                    acquire(&db).await.admin.complete_blocked(id);
                                }
                                if let Some(error) = reply.error_message() {
                                    acquire(&db).await.admin.deferred_failure(command);
                                    errors.lock().record(&error);
                                }
                                if let Some(obs) = &mut observation {obs.failed = super::observability::failed(&reply);}
                                if replies_enabled { wire::encode(&reply, s.format, &mut output); }
                                break;
                            }
                            _ = &mut timer => {
                                let mut engine = acquire(&db).await;
                                engine.dbs[s.db].blocked.cancel(id);
                                engine.admin.complete_blocked(id);
                                let reply = if let Some(response) = &mut wait.response {
                                    let (reply, revision) = response.try_recv().unwrap_or((wait.empty, 0));
                                    s.last_journal = s.last_journal.max(revision);
                                    reply
                                } else {
                                    engine.acknowledgements(s.last_journal,s.last_replication)
                                };
                                if let Some(error) = reply.error_message() {
                                    engine.admin.deferred_failure(command);
                                    errors.lock().record(&error);
                                }
                                if let Some(obs) = &mut observation {obs.failed=super::observability::failed(&reply);}
                                if replies_enabled { wire::encode(&reply, s.format, &mut output); }
                                break;
                            }
                            _ = stop.changed() => return Ok(()),
                            _ = slow.changed() => return Ok(()),
                            delivery = pushes.recv() => {
                                if let Some(delivery) = delivery {
                                    let mut bytes = Vec::new();
                                    wire::encode(&delivery.value, s.format, &mut bytes);
                                    client_write(&mut stream, &bytes, &peer).await?;
                                }
                            }
                            n = stream.read_buf(&mut buffer) => {
                                if n? == 0 { return Ok(()); }
                                if input.len() > input_limit() {
                                    return Err(io::Error::other("blocked connection input limit reached"));
                                }
                            }
                        }
                    }
                }
                if peer.pressure.limited() { peer.pressure.output(output.len(), &peer.close)?; }
                if s.quit || output.len() >= flush_at {
                    break;
                }
            }
            if !output.is_empty() {
                buffers.observe(&input, &output, 0);
                client_write(&mut stream, &output, &peer).await?;
                if output.capacity() > 32 * 1024 {
                    output = Vec::with_capacity(16 * 1024);
                } else {
                    output.clear();
                }
                if s.quit {
                    break;
                }
                if let Ok(d) = pushes.try_recv() {
                    let mut bytes = Vec::new();
                    wire::encode(&d.value, s.format, &mut bytes);
                    client_write(&mut stream, &bytes, &peer).await?;
                }
                if !input.is_empty() {
                    continue;
                }
                #[cfg(unix)]
                if phase.as_ref().is_some_and(|p| *p.borrow() == super::handoff::sessions::Phase::Freeze) {
                    continue;
                }
            }
            if s.quit { break; }
            if processed == 128 && !input.is_empty() { continue; }
            query.prepare(&mut input);
            if !native && s.authed {
                query.reserve_bulk(&mut input, input_limit());
            }
            buffers.observe(&input, &output, 0);
            let wake_for_upgrade=async {
                #[cfg(unix)]
                {super::handoff::sessions::changed(&mut phase).await}
                #[cfg(not(unix))]
                {std::future::pending::<()>().await}
            };
            tokio::select! {
                _ = wake_for_upgrade => continue,
                _ = stop.changed() => break,
                _ = slow.changed() => break,
                _ = buffers.changed.notified() => {
                    let (trim_query, trim_reply) = buffers.trim();
                    if trim_query { query.trim(&mut input); }
                    if trim_reply { output.shrink_to(1024); }
                }
                delivery = pushes.recv() => {
                    if let Some(delivery) = delivery {
                        wire::encode(&delivery.value, s.format, &mut output);
                        client_write(&mut stream, &output, &peer).await?;
                    }
                }
                count = query.read(&mut stream, &mut input) => {
                    if count? == 0 || input.len() > input_limit() { break; }
                    if let Some(activity) = &client.activity {
                        activity.received();
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    result?;
    #[cfg(unix)]
    if let Some((parked, pending)) = relay {
        links
            .unwrap()
            .relay(parked, stream, input.freeze(), pending, *slow.borrow());
        return Ok(());
    }
    timeout(Duration::from_secs(5), stream.shutdown())
        .await
        .map_err(io::Error::other)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_neighboring_reads_start_a_polling_window() {
        let activity = NetworkActivity {
            budget: Duration::from_micros(100),
            ..Default::default()
        };
        let t = std::time::Instant::now();
        assert!(!activity.starts_burst(t));
        assert!(!activity.starts_burst(t + Duration::from_millis(2)));
        assert!(activity.starts_burst(t + Duration::from_micros(2100)));
        assert!(!activity.starts_burst(t + Duration::from_millis(3)));
    }

    #[tokio::test]
    async fn partial_batch_only_appends_already_available_bytes() {
        let (mut tx, mut rx) = tokio::io::duplex(16384);
        let mut input = BytesMut::from(&b"tail"[..]);
        assert_eq!(read_available(&mut rx, &mut input).await.unwrap(), 0);
        assert_eq!(input.as_ref(), b"tail");
        tx.write_all(&[0xa5; 8193]).await.unwrap();
        assert_eq!(read_available(&mut rx, &mut input).await.unwrap(), 8192);
        assert_eq!(&input[..4], b"tail");
        assert_eq!(&input[4..], &[0xa5; 8192]);
        drop(tx);
        assert_eq!(read_available(&mut rx, &mut input).await.unwrap(), 1);
        assert_eq!(read_available(&mut rx, &mut input).await.unwrap(), 0);
        assert_eq!(&input[4..], &[0xa5; 8193]);
    }

    fn write_set(bytes: &mut BytesMut, native: bool, key: &[u8], value: &[u8]) {
        if native {
            bytes.extend_from_slice(&[Op::Set as u8, 0, 2]);
            for field in [key, value] {
                bytes.extend_from_slice(&(field.len() as u32).to_be_bytes());
                bytes.extend_from_slice(field);
            }
        } else {
            bytes.extend_from_slice(b"*3\r\n$3\r\nSET\r\n");
            for field in [key, value] {
                bytes.extend_from_slice(format!("${}\r\n", field.len()).as_bytes());
                bytes.extend_from_slice(field);
                bytes.extend_from_slice(b"\r\n");
            }
        }
    }

    #[test]
    fn buffered_sets_preserve_binary_slowlog_arguments_and_unread_input() {
        for native in [false, true] {
            let mut engine = Engine::new(&Config::default()).unwrap();
            let (_, mut pushes) = mpsc::channel(1);
            let mut session = crate::server::simple::tests::session(&mut engine);
            session.format = if native {
                Format::Native
            } else {
                Format::Resp2
            };
            let mut settings = Request {
                case: wire::CommandCase::UPPER,
                op: Op::Config,
                args: smallvec::smallvec![
                    "SET".into(),
                    "slowlog-log-slower-than".into(),
                    "0".into()
                ],
            };
            assert_eq!(
                engine.execute(&mut session, &mut settings).0.as_slice(),
                &[Reply::ok()]
            );
            let list = Bytes::from_static(b"list");
            engine.dbs[0]
                .run(Op::Rpush, &[list.clone(), "old".into()], 0)
                .unwrap();
            engine.commit_journal().unwrap();
            let inputs: [(&[u8], &[u8]); 3] =
                [(b"\0\xff", b""), (b"", b"\xff\0\r\n"), (&list, b"\0new")];
            let mut input = BytesMut::new();
            for (key, value) in inputs {
                write_set(&mut input, native, key, value);
            }
            let tail: &[u8] = if native {
                &[Op::Set as u8, 0, 2, 0]
            } else {
                b"*3\r\n$3\r\nS"
            };
            input.extend_from_slice(tail);
            let mut output = Vec::new();
            let mut expected = Vec::new();
            for _ in inputs {
                wire::encode(&Reply::ok(), session.format, &mut expected);
            }
            assert!(matches!(
                drain_buffered(
                    &mut engine,
                    &mut session,
                    &mut input,
                    &mut output,
                    native,
                    &mut pushes
                ),
                Buffered::Done
            ));
            assert_eq!(input.as_ref(), tail);
            assert_eq!(output, expected);
            let Reply::Array(log) = engine.admin.slowlog(&["GET".into(), "3".into()]).unwrap()
            else {
                panic!()
            };
            assert_eq!(log.len(), inputs.len());
            for ((key, value), entry) in inputs.into_iter().rev().zip(log) {
                let Reply::Array(fields) = entry else {
                    panic!()
                };
                assert_eq!(
                    fields[3],
                    Reply::Array(vec![
                        Reply::text("SET"),
                        Reply::Bulk(Bytes::copy_from_slice(key)),
                        Reply::Bulk(Bytes::copy_from_slice(value))
                    ])
                );
                assert_eq!(
                    engine.dbs[0].data.entries.get(key).unwrap().value.reply(),
                    Reply::Bulk(Bytes::copy_from_slice(value))
                );
            }
            session.user = Bytes::from_static(b"unknown");
            input.clear();
            write_set(&mut input, native, b"\0", b"\xff");
            input.extend_from_slice(tail);
            let revision = engine.dbs[0].data.revision;
            let Buffered::Request(rejected) = drain_buffered(
                &mut engine,
                &mut session,
                &mut input,
                &mut output,
                native,
                &mut pushes,
            ) else {
                panic!()
            };
            assert_eq!(rejected.op, Op::Set);
            assert_eq!(
                rejected.args.as_slice(),
                &[Bytes::from_static(b"\0"), Bytes::from_static(b"\xff")]
            );
            assert_eq!(input.as_ref(), tail);
            assert_eq!(engine.dbs[0].data.revision, revision);
        }
    }
}
