use crate::{
    session::{Session, UPSTREAM_FAILED, VERSION},
    store::Cache,
    wire::{IDLE, Wire},
};
use rivet_wire::{rvt1::Error, tls::Stream, upstream::Upstream};
use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpListener, TcpSocket, TcpStream, lookup_host},
    sync::Semaphore,
    time::{sleep, timeout},
};
use tokio_rustls::TlsAcceptor;

const BACKLOG: u32 = 128;

pub struct Settings {
    pub upstream: Upstream,
    pub database: u8,
    pub auth: Option<(Vec<u8>, Vec<u8>)>,
    pub tls: Option<TlsAcceptor>,
    pub max_connections: usize,
}

pub struct Shared {
    settings: Settings,
    started: Instant,
    counters: Mutex<Vec<(&'static str, u64)>>,
}

impl Shared {
    pub fn new(settings: Settings) -> Self {
        Self {
            settings,
            started: Instant::now(),
            counters: Mutex::new(Vec::new()),
        }
    }

    pub fn count(&self, name: &'static str) {
        let mut counters = self
            .counters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match counters.iter_mut().find(|(counter, _)| *counter == name) {
            Some((_, value)) => *value += 1,
            None => counters.push((name, 1)),
        }
    }

    pub fn stats(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let counters = self
            .counters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut rows = vec![
            (b"version".to_vec(), VERSION.to_vec()),
            (
                b"uptime".to_vec(),
                self.started.elapsed().as_secs().to_string().into_bytes(),
            ),
        ];
        rows.extend(
            counters
                .iter()
                .map(|(name, value)| (name.as_bytes().to_vec(), value.to_string().into_bytes())),
        );
        rows
    }
}

pub async fn resolve(host: &str, port: u16) -> io::Result<SocketAddr> {
    let host = if host.is_empty() { "0.0.0.0" } else { host };
    let addresses: Vec<SocketAddr> = lookup_host((host, port)).await?.collect();
    addresses
        .iter()
        .find(|address| address.is_ipv4())
        .or_else(|| addresses.first())
        .copied()
        .ok_or_else(|| io::Error::other(format!("no address for {host}")))
}

pub fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(BACKLOG)
}

pub async fn serve(listener: TcpListener, shared: Arc<Shared>) {
    let slots = Arc::new(Semaphore::new(shared.settings.max_connections));
    loop {
        let socket = match listener.accept().await {
            Ok((socket, _)) => socket,
            Err(_) => {
                sleep(Duration::from_millis(10)).await;
                continue;
            }
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            drop(socket);
            continue;
        };
        let shared = shared.clone();
        tokio::spawn(async move {
            connection(socket, shared).await;
            drop(slot);
        });
    }
}

async fn connection(socket: TcpStream, shared: Arc<Shared>) {
    let _ = socket.set_nodelay(true);
    let settings = &shared.settings;
    let stream: Box<dyn Stream> = match &settings.tls {
        Some(acceptor) => match timeout(IDLE, acceptor.accept(socket)).await {
            Ok(Ok(secured)) => Box::new(secured),
            _ => return,
        },
        None => Box::new(socket),
    };
    shared.count("total_connections");
    let mut wire = Wire::new(stream);
    let auth = settings
        .auth
        .as_ref()
        .map(|(user, password)| (user.as_slice(), password.as_slice()));
    match settings.upstream.connect(settings.database, auth).await {
        Ok(client) => {
            Session::new(wire, Cache::new(client), shared.clone())
                .run()
                .await
        }
        Err(Error::Io(_)) => wire.close().await,
        Err(_) => {
            if wire.write(UPSTREAM_FAILED).await.is_ok() {
                wire.close().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shared() -> Shared {
        Shared::new(Settings {
            upstream: Upstream {
                endpoint: rivet_wire::rvt1::Endpoint::new("127.0.0.1", 6380),
            },
            database: 15,
            auth: None,
            tls: None,
            max_connections: 1,
        })
    }

    #[test]
    fn stats_list_version_uptime_then_counters_in_first_use_order() {
        let shared = shared();
        shared.count("total_connections");
        shared.count("cmd_get");
        shared.count("total_connections");
        let stats = shared.stats();
        let names: Vec<&[u8]> = stats.iter().map(|(name, _)| name.as_slice()).collect();
        assert_eq!(
            names,
            vec![&b"version"[..], b"uptime", b"total_connections", b"cmd_get"]
        );
        assert_eq!(stats[0].1, b"1.6.0-rivet");
        assert_eq!(stats[2].1, b"2");
        assert_eq!(stats[3].1, b"1");
    }

    #[test]
    fn empty_hosts_bind_every_ipv4_interface() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let address = runtime.block_on(resolve("", 11211)).unwrap();
        assert_eq!(address, "0.0.0.0:11211".parse().unwrap());
        let loopback = runtime.block_on(resolve("localhost", 1)).unwrap();
        assert!(loopback.ip().is_loopback());
    }
}
