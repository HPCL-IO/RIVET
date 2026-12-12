use super::{Arc, Config, Engine, Mutex, Notify, Ordering, SocketAddr};
use std::sync::atomic::{AtomicU16, AtomicUsize};
use tokio::net::{TcpListener, TcpSocket};

pub(in crate::server) struct Listeners {
    bind: SocketAddr,
    mutable: bool,
    port: AtomicU16,
    pub(super) limit: AtomicUsize,
    pub(super) query: AtomicUsize,
    pub(super) bulk: AtomicUsize,
    pub(super) changed: Notify,
    pub(super) next: Mutex<Option<Option<TcpListener>>>,
}

impl Listeners {
    pub(super) fn new(cfg: &Config, port: u16, mutable: bool) -> Self {
        Self {
            bind: cfg.redis_bind,
            mutable,
            port: AtomicU16::new(port),
            limit: AtomicUsize::new(cfg.max_clients),
            query: AtomicUsize::new(super::wire::MAX_FRAME),
            bulk: AtomicUsize::new(super::wire::MAX_FRAME),
            changed: Notify::new(),
            next: Mutex::default(),
        }
    }
}

pub(in crate::server) struct PreparedListener {
    state: Arc<Listeners>,
    replacement: Option<(u16, Option<TcpListener>)>,
    limit: Option<usize>,
}

impl PreparedListener {
    pub(in crate::server) fn commit(self) {
        if let Some(limit) = self.limit {
            self.state.limit.store(limit, Ordering::Release);
        }
        if let Some((port, replacement)) = self.replacement {
            *self.state.next.lock() = Some(replacement);
            self.state.port.store(port, Ordering::Release);
            self.state.changed.notify_one();
        }
    }
}

fn bind(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(1024)
}

impl Engine {
    pub(in crate::server) fn update_query_limit(&self) {
        if let Some(state) = &self.listeners {
            state
                .query
                .store(self.admin.query_limit(), Ordering::Release);
            state.bulk.store(self.admin.bulk_limit(), Ordering::Release);
        }
    }

    pub(in crate::server) fn listener_port(&self) -> u16 {
        self.listeners
            .as_ref()
            .map_or(0, |s| s.port.load(Ordering::Acquire))
    }

    pub(in crate::server) fn max_clients(&self) -> usize {
        self.listeners
            .as_ref()
            .map_or(self.max_clients, |s| s.limit.load(Ordering::Acquire))
    }

    // Acquire the replacement socket before committing any configuration changes.
    pub(in crate::server) fn prepare_listener_config(
        &self,
        port: Option<u16>,
        limit: Option<usize>,
    ) -> Result<PreparedListener, &'static str> {
        let state = self
            .listeners
            .as_ref()
            .filter(|s| s.mutable)
            .ok_or("Listener settings are immutable in this configuration")?;
        let replacement = match port.filter(|p| *p != self.listener_port()) {
            Some(0) => Some((0, None)),
            Some(port) => {
                let mut addr = state.bind;
                addr.set_port(port);
                let socket =
                    bind(addr).map_err(|_| "Unable to listen on this port. Check server logs.")?;
                Some((port, Some(socket)))
            }
            None => None,
        };
        Ok(PreparedListener {
            state: state.clone(),
            replacement,
            limit,
        })
    }
}
