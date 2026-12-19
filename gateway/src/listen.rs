use crate::http::{self, Gateway};
use futures_util::{StreamExt, stream::SelectAll};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    io,
    net::SocketAddr,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, lookup_host},
    sync::watch,
};
use tokio_rustls::TlsAcceptor;
use tokio_stream::wrappers::TcpListenerStream;

pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(60);
pub const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub struct ConnectionGuard(Arc<AtomicUsize>);

impl ConnectionGuard {
    pub fn new(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter.clone())
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub async fn stopped(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|stopping| *stopping).await;
}

pub fn split_address(address: &str) -> Option<(&str, u16)> {
    let (host, port) = address.rsplit_once(':')?;
    let host = host
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(host);
    Some((host, port.parse().ok()?))
}

async fn addresses(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let mut found: Vec<SocketAddr> = Vec::new();
    for address in lookup_host((host, port)).await? {
        if !found.contains(&address) {
            found.push(address);
        }
    }
    if found.is_empty() {
        return Err(io::Error::other(format!("no address for {host}")));
    }
    Ok(found)
}

pub async fn bind_all(host: &str, port: u16) -> io::Result<Vec<TcpListener>> {
    let mut listeners = Vec::new();
    for address in addresses(host, port).await? {
        let listener = TcpListener::bind(address).await.map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("error while attempting to bind on address {address}: {error}"),
            )
        })?;
        listeners.push(listener);
    }
    Ok(listeners)
}

pub async fn bind_any(host: &str, port: u16) -> io::Result<Vec<TcpListener>> {
    let mut listeners = Vec::new();
    let mut failure = None;
    for address in addresses(host, port).await? {
        match TcpListener::bind(address).await {
            Ok(listener) => listeners.push(listener),
            Err(error) => failure = Some(error),
        }
    }
    if listeners.is_empty() {
        return Err(failure.unwrap_or_else(|| io::Error::other("no address to bind")));
    }
    Ok(listeners)
}

pub fn incoming(listeners: Vec<TcpListener>) -> SelectAll<TcpListenerStream> {
    futures_util::stream::select_all(listeners.into_iter().map(TcpListenerStream::new))
}

pub fn local_addresses(listeners: &[TcpListener]) -> Vec<SocketAddr> {
    listeners
        .iter()
        .filter_map(|listener| listener.local_addr().ok())
        .collect()
}

async fn drive<I>(io: I, gateway: Gateway, local: SocketAddr, mut shutdown: watch::Receiver<bool>)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = service_fn(move |request| {
        let gateway = gateway.clone();
        async move { Ok::<_, Infallible>(http::handle(gateway, request, local).await) }
    });
    let mut connection = pin!(
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(io), service)
            .with_upgrades()
    );
    tokio::select! {
        _ = connection.as_mut() => return,
        _ = stopped(&mut shutdown) => connection.as_mut().graceful_shutdown(),
    }
    let _ = connection.await;
}

pub async fn serve_http(
    listeners: Vec<TcpListener>,
    tls: Option<TlsAcceptor>,
    gateway: Gateway,
    connections: Arc<AtomicUsize>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut incoming = incoming(listeners);
    loop {
        let stream = tokio::select! {
            accepted = incoming.next() => match accepted {
                Some(Ok(stream)) => stream,
                Some(Err(_)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
                None => break,
            },
            _ = stopped(&mut shutdown) => break,
        };
        let _ = stream.set_nodelay(true);
        let Ok(local) = stream.local_addr() else {
            continue;
        };
        let guard = ConnectionGuard::new(&connections);
        let gateway = gateway.clone();
        let tls = tls.clone();
        let stopping = shutdown.clone();
        tokio::spawn(async move {
            let _guard = guard;
            match tls {
                Some(acceptor) => {
                    if let Ok(Ok(secured)) =
                        tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await
                    {
                        drive(secured, gateway, local, stopping).await;
                    }
                }
                None => drive(stream, gateway, local, stopping).await,
            }
        });
    }
    drop(incoming);
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    while connections.load(Ordering::Relaxed) > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_grpc_addresses() {
        assert_eq!(split_address("127.0.0.1:50051"), Some(("127.0.0.1", 50051)));
        assert_eq!(split_address("[::1]:50051"), Some(("::1", 50051)));
        assert_eq!(split_address("localhost:0"), Some(("localhost", 0)));
        assert_eq!(split_address("50051"), None);
        assert_eq!(split_address("host:port"), None);
        assert_eq!(split_address("host:70000"), None);
    }

    #[test]
    fn counts_connections() {
        let counter = Arc::new(AtomicUsize::new(0));
        let first = ConnectionGuard::new(&counter);
        let second = ConnectionGuard::new(&counter);
        assert_eq!(counter.load(Ordering::Relaxed), 2);
        drop(first);
        drop(second);
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn binds_every_resolved_address() {
        let listeners = bind_all("127.0.0.1", 0).await.unwrap();
        assert_eq!(listeners.len(), 1);
        assert!(local_addresses(&listeners)[0].port() > 0);
        assert!(bind_any("127.0.0.1", 0).await.is_ok());
    }
}
