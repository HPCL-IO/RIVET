mod checkpoint;
mod cli;
mod event;
mod feed;
mod json;
mod sink;
mod trust;

use anyhow::{Result, anyhow, bail};
use checkpoint::{Owner, Store};
use clap::Parser;
use cli::{Arguments, Settings};
use event::Scope;
use feed::{Failure, Feed, source_failure};
use rivet_wire::rvt1::{self, Client, Endpoint, Value};
use rivet_wire::tls::{self, Connector};
use sink::Sink;
use std::{process::ExitCode, sync::Arc, time::Duration};

struct Source {
    tls: Option<Arc<rustls::ClientConfig>>,
    timeout: Duration,
    user: String,
    password: Option<String>,
    database: String,
}

impl Source {
    fn new(settings: &Settings) -> Result<Self> {
        let tls = match &settings.tls {
            Some(files) => {
                let identity = files
                    .cert
                    .as_deref()
                    .map(|cert| (cert, files.key.as_deref().unwrap_or(cert)));
                Some(tls::client_config(files.ca.as_deref(), identity)?)
            }
            None => None,
        };
        let password = match std::env::var("RIVET_CDC_PASSWORD") {
            Ok(password) => Some(password),
            Err(std::env::VarError::NotPresent) => None,
            Err(error) => bail!("RIVET_CDC_PASSWORD: {error}"),
        };
        Ok(Self {
            tls,
            timeout: settings.timeout,
            user: settings.user.clone(),
            password,
            database: settings.database.to_string(),
        })
    }

    async fn connect(&self, host: &str, port: u16) -> Result<Option<Client>> {
        let endpoint = Endpoint {
            host: host.to_owned(),
            port,
            tls: self
                .tls
                .as_ref()
                .map(|config| Connector::new(config.clone(), host)),
            timeout: Some(self.timeout),
        };
        let Ok(mut client) = Client::connect(&endpoint).await else {
            return Ok(None);
        };
        if let Some(password) = &self.password {
            let arguments: [&[u8]; 2] = [self.user.as_bytes(), password.as_bytes()];
            if !accepted(client.call("AUTH", &arguments).await)? {
                return Ok(None);
            }
        }
        if !accepted(client.call("SELECT", &[self.database.as_bytes()]).await)? {
            return Ok(None);
        }
        Ok(Some(client))
    }
}

fn accepted(reply: rvt1::Result<Value>) -> Result<bool> {
    match reply {
        Ok(_) => Ok(true),
        Err(rvt1::Error::Io(_)) => Ok(false),
        Err(error) => Err(anyhow!(error.to_string())),
    }
}

async fn is_primary(client: &mut Client) -> Result<bool, Failure> {
    let reply = client.call("ROLE", &[]).await.map_err(source_failure)?;
    match reply.items().and_then(<[Value]>::first) {
        Some(Value::Bulk(role)) => Ok(role.as_ref() == b"master"),
        Some(_) => Ok(false),
        None => Err(Failure::Fatal(anyhow!("invalid ROLE reply {reply:?}"))),
    }
}

async fn run(settings: Settings) -> Result<()> {
    let owner = Owner {
        sink: settings.sink.name(),
        source: &settings.source,
        database: settings.database,
        pattern: &settings.pattern,
        topic: &settings.topic,
        target: &settings.target,
    };
    let identity = owner.identity();
    let mut store = Store::open(&settings.checkpoint, settings.timeout)?;
    for (host, port) in &settings.endpoints {
        store.adopt(&identity, &owner.legacy_identity(host, *port))?;
    }
    let mut sink = Sink::open(&settings).await?;
    let source = Source::new(&settings)?;
    let feed = Feed {
        scope: Scope {
            source: &settings.source,
            database: settings.database,
            pattern: &settings.pattern,
        },
        batch: settings.batch,
        resnapshot: settings.resnapshot,
        identity: &identity,
    };
    let failover = settings.endpoints.len() > 1;
    loop {
        for (host, port) in &settings.endpoints {
            let Some(mut client) = source.connect(host, *port).await? else {
                continue;
            };
            loop {
                if failover {
                    match is_primary(&mut client).await {
                        Ok(true) => {}
                        Ok(false) | Err(Failure::Unavailable) => break,
                        Err(Failure::Fatal(error)) => return Err(error),
                    }
                }
                let changed = match feed.advance(&mut store, &mut client, &mut sink).await {
                    Ok(changed) => changed,
                    Err(Failure::Unavailable) => break,
                    Err(Failure::Fatal(error)) => return Err(error),
                };
                if settings.once {
                    return Ok(());
                }
                if !changed {
                    tokio::time::sleep(settings.poll).await;
                }
            }
        }
        if settings.once {
            bail!("no available source");
        }
        tokio::time::sleep(settings.poll).await;
    }
}

fn main() -> ExitCode {
    let settings = Arguments::parse().settings();
    let _ = Arc::unwrap_or_clone(tls::provider()).install_default();
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("rivet-cdc: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(settings)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rivet-cdc: {error:#}");
            ExitCode::FAILURE
        }
    }
}
