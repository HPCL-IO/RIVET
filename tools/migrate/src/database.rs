use crate::{
    address::{Address, Location, TlsSettings, Verification},
    command,
    error::{Error, Result, invalid},
    reply::{Command, Reply},
};
use bytes::Bytes;
use rivet_wire::{
    resp,
    rvt1::Value,
    tls::{self, Connector, Stream},
};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject},
};
use std::{io, path::Path, sync::Arc};

pub struct Database {
    client: resp::Client,
    index: i64,
    watching: bool,
}

#[derive(Debug)]
struct AcceptAnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[derive(Debug)]
struct IgnoreHostname(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for IgnoreHostname {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::NotValidForName
                | rustls::CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            outcome => outcome,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

fn trusted_roots(settings: &TlsSettings) -> io::Result<RootCertStore> {
    let mut roots = tls::roots(None).unwrap_or_else(|_| RootCertStore::empty());
    if let Some(file) = &settings.ca_file {
        for certificate in tls::certificates(file)? {
            roots.add(certificate).map_err(io::Error::other)?;
        }
    }
    if let Some(directory) = &settings.ca_directory {
        for entry in std::fs::read_dir(directory)? {
            let path = entry?.path();
            if path.is_file()
                && let Ok(pem) = std::fs::read(&path)
            {
                roots.add_parsable_certificates(
                    CertificateDer::pem_slice_iter(&pem).filter_map(std::result::Result::ok),
                );
            }
        }
    }
    if let Some(data) = &settings.ca_data {
        let certificates = CertificateDer::pem_slice_iter(data.as_bytes())
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| io::Error::other("invalid PEM certificate in ssl_ca_data"))?;
        for certificate in certificates {
            roots.add(certificate).map_err(io::Error::other)?;
        }
    }
    if roots.is_empty() {
        return Err(io::Error::other("no trusted root certificates available"));
    }
    Ok(roots)
}

fn client_config(settings: &TlsSettings) -> io::Result<Arc<ClientConfig>> {
    let provider = tls::provider();
    let builder = ClientConfig::builder_with_provider(provider.clone());
    let builder = if settings.tls13_only {
        builder.with_protocol_versions(&[&rustls::version::TLS13])
    } else {
        builder.with_safe_default_protocol_versions()
    }
    .map_err(io::Error::other)?;
    let verifier: Arc<dyn ServerCertVerifier> = match settings.verification {
        Verification::Disabled => Arc::new(AcceptAnyCertificate(provider)),
        Verification::Required { check_hostname } => {
            let webpki = WebPkiServerVerifier::builder_with_provider(
                Arc::new(trusted_roots(settings)?),
                provider,
            )
            .build()
            .map_err(io::Error::other)?;
            if check_hostname {
                webpki
            } else {
                Arc::new(IgnoreHostname(webpki))
            }
        }
    };
    let builder = builder
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let identity = match (&settings.certificate, &settings.private_key) {
        (Some(certificate), Some(key)) => Some((certificate.as_path(), key.as_path())),
        (Some(certificate), None) => Some((certificate.as_path(), certificate.as_path())),
        (None, Some(_)) => {
            return Err(io::Error::other(
                "ssl_keyfile requires ssl_certfile in the connection URL",
            ));
        }
        (None, None) => None,
    };
    let config = match identity {
        Some((certificate, key)) => builder
            .with_client_auth_cert(tls::certificates(certificate)?, tls::private_key(key)?)
            .map_err(io::Error::other)?,
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

#[cfg(unix)]
async fn unix_stream(path: &Path) -> io::Result<Box<dyn Stream>> {
    Ok(Box::new(tokio::net::UnixStream::connect(path).await?))
}

#[cfg(not(unix))]
async fn unix_stream(path: &Path) -> io::Result<Box<dyn Stream>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "unix:// connections are not available on this platform: {}",
            path.display()
        ),
    ))
}

async fn open_stream(address: &Address) -> io::Result<Box<dyn Stream>> {
    match &address.location {
        Location::Tcp { host, port } => {
            let connector = match &address.tls {
                Some(settings) => Some(Connector::new(client_config(settings)?, host.clone())),
                None => None,
            };
            tls::connect(host, *port, connector.as_ref(), address.connect_timeout).await
        }
        Location::Unix(path) => match address.connect_timeout {
            Some(limit) => tokio::time::timeout(limit, unix_stream(path))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connection timed out"))?,
            None => unix_stream(path).await,
        },
    }
}

fn is_zero_cursor(cursor: &[u8]) -> bool {
    crate::reply::python_int(cursor) == Some(0)
}

impl Database {
    pub async fn connect(address: &Address, index: i64) -> Result<Self> {
        let stream = open_stream(address).await?;
        let mut database = Self {
            client: resp::Client::open(stream, address.socket_timeout),
            index,
            watching: false,
        };
        database.handshake(address).await?;
        Ok(database)
    }

    async fn handshake(&mut self, address: &Address) -> Result<()> {
        if address.username.is_some() || address.password.is_some() {
            let password = address.password.clone().unwrap_or_default();
            let reply = match &address.username {
                Some(user) => match self.call(command!["AUTH", user, password]).await {
                    Err(Error::Server(message))
                        if message.to_lowercase().contains("wrong number of arguments") =>
                    {
                        self.call(command!["AUTH", password]).await?
                    }
                    outcome => outcome?,
                },
                None => self.call(command!["AUTH", password]).await?,
            };
            if !reply.is_data(b"OK") {
                return Err(invalid("Invalid Username or Password"));
            }
        }
        if let Some(name) = &address.client_name
            && !self
                .call(command!["CLIENT", "SETNAME", name])
                .await?
                .is_data(b"OK")
        {
            return Err(invalid("Error setting client name"));
        }
        if self.index != 0
            && !self
                .call(command!["SELECT", self.index])
                .await?
                .is_data(b"OK")
        {
            return Err(invalid("Invalid Database"));
        }
        Ok(())
    }

    pub fn index(&self) -> i64 {
        self.index
    }

    pub async fn call(&mut self, command: Command) -> Result<Reply> {
        let value = self.client.call(&command).await?;
        Reply::from_value(value)
    }

    pub async fn watch(&mut self, keys: &[&[u8]]) -> Result<()> {
        let mut frame = command!["WATCH"];
        frame.extend(keys.iter().map(|key| key.to_vec()));
        self.call(frame).await?;
        self.watching = true;
        Ok(())
    }

    pub async fn release(&mut self) -> Result<()> {
        if self.watching {
            self.watching = false;
            self.call(command!["UNWATCH"]).await?;
        }
        Ok(())
    }

    pub async fn execute(&mut self, commands: Vec<Command>) -> Result<Vec<Reply>> {
        let mut frames = Vec::with_capacity(commands.len() + 2);
        frames.push(command!["MULTI"]);
        frames.extend(commands);
        frames.push(command!["EXEC"]);
        let mut replies = self.client.pipeline(&frames).await?;
        self.watching = false;
        let exec = replies.pop().ok_or_else(|| invalid("missing EXEC reply"))?;
        if let Some(error) = replies.into_iter().find_map(std::result::Result::err) {
            return Err(error.into());
        }
        match exec? {
            Value::Null => Err(Error::WatchFailed),
            Value::Array(items) => items.into_iter().map(Reply::from_value).collect(),
            other => Err(invalid(format!("unexpected EXEC reply {other:?}"))),
        }
    }

    pub async fn batch(&mut self, commands: &[Command]) -> Result<()> {
        if commands.is_empty() {
            return Ok(());
        }
        for reply in self.client.pipeline(commands).await? {
            reply?;
        }
        Ok(())
    }

    async fn scan(&mut self, cursor: &[u8]) -> Result<(Bytes, Vec<Bytes>)> {
        let reply = self.call(command!["SCAN", cursor]).await?;
        let parts = reply.expect_list("SCAN")?;
        let [next, keys] = parts else {
            return Err(invalid("SCAN returned an unexpected reply"));
        };
        let keys = keys
            .expect_list("SCAN")?
            .iter()
            .map(|key| key.expect_data("SCAN").cloned())
            .collect::<Result<_>>()?;
        Ok((next.expect_data("SCAN")?.clone(), keys))
    }
}

pub struct Scan {
    cursor: Option<Bytes>,
}

impl Default for Scan {
    fn default() -> Self {
        Self {
            cursor: Some(Bytes::from_static(b"0")),
        }
    }
}

impl Scan {
    pub async fn page(&mut self, database: &mut Database) -> Result<Option<Vec<Bytes>>> {
        let Some(cursor) = self.cursor.take() else {
            return Ok(None);
        };
        let (next, keys) = database.scan(&cursor).await?;
        if !is_zero_cursor(&next) {
            self.cursor = Some(next);
        }
        Ok(Some(keys))
    }
}
