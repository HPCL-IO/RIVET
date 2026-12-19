use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::{CryptoProvider, aws_lc_rs},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    server::WebPkiClientVerifier,
};
use std::{io, net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, lookup_host},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

#[derive(Clone)]
pub struct Connector {
    pub config: Arc<ClientConfig>,
    pub server_name: String,
}

impl Connector {
    pub fn new(config: Arc<ClientConfig>, server_name: impl Into<String>) -> Self {
        Self {
            config,
            server_name: server_name.into(),
        }
    }
}

pub fn provider() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}

pub fn certificates(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let pem = std::fs::read(path)?;
    let chain = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| io::Error::other(format!("invalid PEM certificate in {}", path.display())))?;
    if chain.is_empty() {
        return Err(io::Error::other(format!(
            "missing PEM certificate in {}",
            path.display()
        )));
    }
    Ok(chain)
}

pub fn private_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    let pem = std::fs::read(path)?;
    PrivateKeyDer::from_pem_slice(&pem)
        .map_err(|_| io::Error::other(format!("invalid PEM private key in {}", path.display())))
}

pub fn roots(ca: Option<&Path>) -> io::Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    match ca {
        Some(path) => {
            for cert in certificates(path)? {
                roots.add(cert).map_err(io::Error::other)?;
            }
        }
        None => {
            let found = rustls_native_certs::load_native_certs();
            roots.add_parsable_certificates(found.certs);
            if roots.is_empty() {
                return Err(io::Error::other("no trusted root certificates available"));
            }
        }
    }
    Ok(roots)
}

pub fn client_config(
    ca: Option<&Path>,
    identity: Option<(&Path, &Path)>,
) -> io::Result<Arc<ClientConfig>> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots(ca)?);
    let config = match identity {
        Some((cert, key)) => builder
            .with_client_auth_cert(certificates(cert)?, private_key(key)?)
            .map_err(io::Error::other)?,
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

pub fn server_config(
    cert: &Path,
    key: &Path,
    client_ca: Option<&Path>,
) -> io::Result<Arc<ServerConfig>> {
    let builder = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?;
    let builder = match client_ca {
        Some(ca) => builder.with_client_cert_verifier(
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots(Some(ca))?), provider())
                .build()
                .map_err(io::Error::other)?,
        ),
        None => builder.with_no_client_auth(),
    };
    let config = builder
        .with_single_cert(certificates(cert)?, private_key(key)?)
        .map_err(io::Error::other)?;
    Ok(Arc::new(config))
}

pub fn acceptor(cert: &Path, key: &Path) -> io::Result<TlsAcceptor> {
    Ok(TlsAcceptor::from(server_config(cert, key, None)?))
}

async fn within<T>(
    limit: Option<Duration>,
    work: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, work)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connection timed out"))?,
        None => work.await,
    }
}

pub async fn tcp(host: &str, port: u16, timeout: Option<Duration>) -> io::Result<TcpStream> {
    within(timeout, async {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let mut last = None;
        let addresses: Vec<SocketAddr> = lookup_host((host, port)).await?.collect();
        for address in addresses {
            match TcpStream::connect(address).await {
                Ok(stream) => {
                    stream.set_nodelay(true)?;
                    return Ok(stream);
                }
                Err(error) => last = Some(error),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::other(format!("no address for {host}"))))
    })
    .await
}

pub async fn connect(
    host: &str,
    port: u16,
    tls: Option<&Connector>,
    timeout: Option<Duration>,
) -> io::Result<Box<dyn Stream>> {
    let stream = tcp(host, port, timeout).await?;
    let Some(tls) = tls else {
        return Ok(Box::new(stream));
    };
    let name = ServerName::try_from(tls.server_name.clone()).map_err(io::Error::other)?;
    let secured = within(
        timeout,
        TlsConnector::from(tls.config.clone()).connect(name, stream),
    )
    .await?;
    Ok(Box::new(secured))
}
