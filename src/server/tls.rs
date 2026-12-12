use crate::tls::{Identity, certificates, roots};
use rustls::{ServerConfig, crypto::aws_lc_rs, server::WebPkiClientVerifier};
use std::{io, path::PathBuf, sync::Arc, time::Duration};
use tokio::{fs, sync::watch, task::JoinSet};
use tokio_rustls::TlsAcceptor;
use zeroize::Zeroizing;

#[derive(Clone)]
pub struct ServerTls {
    pub identity: Identity,
    pub client_ca: Option<PathBuf>,
}

#[derive(PartialEq)]
struct Material {
    pass: Option<super::admin::Secret>,
    key_path: PathBuf,
    chain: Vec<u8>,
    key: Zeroizing<Vec<u8>>,
    client_ca: Option<Vec<u8>>,
}

impl ServerTls {
    async fn read(&self, pass: Option<super::admin::Secret>) -> io::Result<Material> {
        Ok(Material {
            pass,
            key_path: self.identity.private_key.clone(),
            chain: fs::read(&self.identity.certificate).await?,
            key: Zeroizing::new(fs::read(&self.identity.private_key).await?),
            client_ca: match &self.client_ca {
                Some(path) => Some(fs::read(path).await?),
                None => None,
            },
        })
    }

    pub(super) async fn start(
        self,
        passwords: watch::Receiver<Option<super::admin::Secret>>,
        mut stop: watch::Receiver<bool>,
        tasks: &mut JoinSet<()>,
    ) -> io::Result<watch::Receiver<TlsAcceptor>> {
        let pass = passwords.borrow().clone();
        let mut current = self.read(pass).await?;
        let (tx, rx) = watch::channel(current.acceptor()?);
        tasks.spawn(async move {
            let mut last_error = None;
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                let update = async {
                    let pass = passwords.borrow().clone();
                    let candidate = self.read(pass).await?;
                    if candidate != current {
                        tx.send_replace(candidate.acceptor()?);
                        current = candidate;
                    }
                    Ok::<(), io::Error>(())
                };
                let result = tokio::select! {
                    _ = stop.changed() => break,
                    result = update => result,
                };
                if let Err(error) = result {
                    let error = error.to_string();
                    if last_error.as_ref() != Some(&error) {
                        eprintln!("TLS reload failed: {error}");
                    }
                    last_error = Some(error);
                } else {
                    last_error = None;
                }
            }
        });
        Ok(rx)
    }
}

impl Material {
    fn acceptor(&self) -> io::Result<TlsAcceptor> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?;
        let builder = if let Some(ca) = &self.client_ca {
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots(ca)?), provider)
                    .build()
                    .map_err(io::Error::other)?;
            builder.with_client_cert_verifier(verifier)
        } else {
            builder.with_no_client_auth()
        };
        let config = builder
            .with_single_cert(
                certificates(&self.chain)?,
                crate::tls::key_with_password(
                    &self.key,
                    &self.key_path,
                    self.pass.as_ref().map(|p| p.as_slice()),
                )?,
            )
            .map_err(io::Error::other)?;
        Ok(TlsAcceptor::from(Arc::new(config)))
    }
}
