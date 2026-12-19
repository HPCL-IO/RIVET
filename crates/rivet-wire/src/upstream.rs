use crate::{
    rvt1::{Client, Endpoint, Error, Result},
    tls::{self, Connector},
};
use std::{env, io, path::PathBuf, time::Duration};

#[derive(Clone)]
pub struct Upstream {
    pub endpoint: Endpoint,
}

fn variable(name: &str) -> Option<String> {
    env::var(name).ok().filter(|v| !v.is_empty())
}

impl Upstream {
    pub fn from_env() -> io::Result<Self> {
        let host = variable("RIVET_GATEWAY_UPSTREAM_HOST").unwrap_or_else(|| "127.0.0.1".into());
        let port = match variable("RIVET_GATEWAY_UPSTREAM_PORT") {
            Some(raw) => raw
                .parse()
                .map_err(|_| io::Error::other("invalid RIVET_GATEWAY_UPSTREAM_PORT"))?,
            None => 6380,
        };
        let seconds: f64 = match variable("RIVET_GATEWAY_TIMEOUT") {
            Some(raw) => raw
                .parse()
                .ok()
                .filter(|s: &f64| s.is_finite() && *s > 0.0)
                .ok_or_else(|| io::Error::other("invalid RIVET_GATEWAY_TIMEOUT"))?,
            None => 10.0,
        };
        let tls = if env::var("RIVET_GATEWAY_UPSTREAM_TLS").as_deref() == Ok("1") {
            let ca = variable("RIVET_GATEWAY_UPSTREAM_CA").map(PathBuf::from);
            let identity = match variable("RIVET_GATEWAY_UPSTREAM_CERT") {
                Some(cert) => Some((
                    PathBuf::from(cert),
                    variable("RIVET_GATEWAY_UPSTREAM_KEY")
                        .map(PathBuf::from)
                        .ok_or_else(|| {
                            io::Error::other("RIVET_GATEWAY_UPSTREAM_KEY is required")
                        })?,
                )),
                None => None,
            };
            let config = tls::client_config(
                ca.as_deref(),
                identity.as_ref().map(|(c, k)| (c.as_path(), k.as_path())),
            )?;
            Some(Connector::new(config, host.clone()))
        } else {
            None
        };
        Ok(Self {
            endpoint: Endpoint {
                host,
                port,
                tls,
                timeout: Some(Duration::from_secs_f64(seconds)),
            },
        })
    }

    pub async fn connect(&self, database: u8, auth: Option<(&[u8], &[u8])>) -> Result<Client> {
        let mut client = Client::connect(&self.endpoint).await.map_err(closed)?;
        if let Some((user, password)) = auth {
            client
                .call("AUTH", &[user, password])
                .await
                .map_err(closed_error)?;
        }
        client
            .call("SELECT", &[database.to_string().as_bytes()])
            .await
            .map_err(closed_error)?;
        Ok(client)
    }
}

fn closed(error: io::Error) -> Error {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        Error::Io(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "upstream connection closed",
        ))
    } else {
        Error::Io(error)
    }
}

fn closed_error(error: Error) -> Error {
    match error {
        Error::Io(error) => closed(error),
        other => other,
    }
}
