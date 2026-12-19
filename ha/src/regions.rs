use crate::etcd::truthy;
use bytes::Bytes;
use rivet_wire::{
    rvt1::{self, Client, Endpoint, Value},
    tls::{self, Connector},
};
use serde_json::Value as Json;
use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub const PAGE: &[u8] = b"128";
pub const RETRY_CAP: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0}: {1}")]
    Read(PathBuf, io::Error),
    #[error("invalid regional replication configuration: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid regional replication settings")]
    Settings,
    #[error("invalid {side} endpoint: {problem}")]
    Endpoint {
        side: &'static str,
        problem: &'static str,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Spec {
    pub host: String,
    pub port: u16,
    pub timeout: Option<Duration>,
    pub tls: bool,
    pub ca: Option<PathBuf>,
    pub identity: Option<(PathBuf, PathBuf)>,
    pub server_name: String,
    pub password_file: Option<PathBuf>,
    pub user: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    pub left: Spec,
    pub right: Spec,
    pub databases: Vec<u8>,
    pub interval: Duration,
    pub refresh: Duration,
}

fn seconds(value: Option<&Json>, default: f64) -> Option<Duration> {
    let seconds = match value {
        None => default,
        Some(value) => value.as_f64()?,
    };
    crate::cli::positive_seconds(seconds)
}

impl Spec {
    fn parse(
        side: &'static str,
        value: Option<&Json>,
        directory: &Path,
    ) -> Result<Self, ConfigError> {
        let problem = |problem| ConfigError::Endpoint { side, problem };
        let spec = value
            .and_then(Json::as_object)
            .ok_or_else(|| problem("expected an object"))?;
        let text = |name: &str| -> Result<Option<&str>, ConfigError> {
            match spec.get(name) {
                None => Ok(None),
                Some(Json::String(text)) => Ok(Some(text)),
                Some(_) => Err(problem("expected text fields")),
            }
        };
        let path = |name: &str| -> Result<Option<PathBuf>, ConfigError> {
            if !truthy(spec.get(name)) {
                return Ok(None);
            }
            Ok(text(name)?.map(|relative| directory.join(relative)))
        };
        let host = text("host")?
            .ok_or_else(|| problem("missing host"))?
            .to_owned();
        let port = match spec.get("port") {
            None => 6380,
            Some(port) => port
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .ok_or_else(|| problem("invalid port"))?,
        };
        let timeout = match spec.get("timeout") {
            Some(Json::Null) => None,
            value => Some(seconds(value, 10.0).ok_or_else(|| problem("invalid timeout"))?),
        };
        let tls = truthy(spec.get("tls")) || truthy(spec.get("ca"));
        let identity = match (tls, path("cert")?) {
            (true, Some(cert)) => {
                let key = text("key")?.ok_or_else(|| problem("a certificate requires its key"))?;
                Some((cert, directory.join(key)))
            }
            _ => None,
        };
        Ok(Self {
            server_name: text("server_name")?.unwrap_or(&host).to_owned(),
            user: text("user")?.unwrap_or("default").to_owned(),
            ca: if tls { path("ca")? } else { None },
            password_file: path("password_file")?,
            host,
            port,
            timeout,
            tls,
            identity,
        })
    }

    pub async fn connect(&self) -> Result<Client, Interruption> {
        let tls = if self.tls {
            let identity = self
                .identity
                .as_ref()
                .map(|(cert, key)| (cert.as_path(), key.as_path()));
            let config = tls::client_config(self.ca.as_deref(), identity)?;
            Some(Connector::new(config, self.server_name.clone()))
        } else {
            None
        };
        let endpoint = Endpoint {
            host: self.host.clone(),
            port: self.port,
            tls,
            timeout: self.timeout,
        };
        let mut client = Client::connect(&endpoint).await?;
        if let Some(path) = &self.password_file {
            let password = crate::cli::read_secret(path)?;
            client
                .call("AUTH", &[self.user.as_bytes(), &password])
                .await?;
        }
        Ok(client)
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| ConfigError::Read(path.to_owned(), error))?;
        let directory = path.parent().unwrap_or_else(|| Path::new(""));
        Self::parse(&text, directory)
    }

    pub fn parse(text: &str, directory: &Path) -> Result<Self, ConfigError> {
        let document: Json = serde_json::from_str(text)?;
        let root = document.as_object().ok_or(ConfigError::Settings)?;
        let databases = match root.get("databases") {
            None => (0..16).collect(),
            Some(Json::Array(items)) => items
                .iter()
                .map(|item| {
                    item.as_u64()
                        .and_then(|n| u8::try_from(n).ok())
                        .filter(|n| *n < 16)
                })
                .collect::<Option<Vec<u8>>>()
                .ok_or(ConfigError::Settings)?,
            Some(_) => return Err(ConfigError::Settings),
        };
        let interval = seconds(root.get("interval_seconds"), 1.0).ok_or(ConfigError::Settings)?;
        let refresh = seconds(root.get("full_sync_seconds"), 300.0).ok_or(ConfigError::Settings)?;
        if databases.is_empty() {
            return Err(ConfigError::Settings);
        }
        Ok(Self {
            left: Spec::parse("left", root.get("left"), directory)?,
            right: Spec::parse("right", root.get("right"), directory)?,
            databases,
            interval,
            refresh,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Interruption {
    #[error("{}", describe(.0))]
    Io(#[from] io::Error),
    #[error("{0}")]
    Server(String),
}

fn describe(error: &io::Error) -> String {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        "incomplete reply".to_owned()
    } else {
        error.to_string()
    }
}

impl From<rvt1::Error> for Interruption {
    fn from(error: rvt1::Error) -> Self {
        match error {
            rvt1::Error::Io(error) => Self::Io(error),
            rvt1::Error::Server(text) | rvt1::Error::Lagged(text) => Self::Server(text),
        }
    }
}

fn protocol(message: &str) -> Interruption {
    Interruption::Io(io::Error::new(
        io::ErrorKind::InvalidData,
        message.to_owned(),
    ))
}

pub type Revisions = HashMap<Bytes, Value>;
pub type Page = (Option<Bytes>, Vec<(Bytes, Value)>);

pub fn decode_page(reply: Value) -> Result<Page, Interruption> {
    let invalid = || protocol("invalid CRDT page");
    let mut parts = reply
        .into_items()
        .filter(|parts| parts.len() == 2)
        .ok_or_else(invalid)?;
    let rows = parts
        .pop()
        .and_then(Value::into_items)
        .ok_or_else(invalid)?;
    let cursor = match parts.pop() {
        Some(Value::Null) => None,
        Some(cursor) => Some(
            cursor
                .text()
                .map(Bytes::copy_from_slice)
                .ok_or_else(invalid)?,
        ),
        None => return Err(invalid()),
    };
    let rows = rows
        .into_iter()
        .map(|row| {
            let mut fields = row
                .into_items()
                .filter(|f| f.len() == 2)
                .ok_or_else(invalid)?;
            let revision = fields.pop().ok_or_else(invalid)?;
            let key = fields
                .pop()
                .and_then(|key| key.text().map(Bytes::copy_from_slice))
                .ok_or_else(invalid)?;
            Ok((key, revision))
        })
        .collect::<Result<Vec<_>, Interruption>>()?;
    Ok((cursor, rows))
}

pub async fn transfer(
    source: &mut Client,
    target: &mut Client,
    database: u8,
    previous: &Revisions,
) -> Result<Revisions, Interruption> {
    let database = database.to_string();
    source.call("SELECT", &[database.as_bytes()]).await?;
    target.call("SELECT", &[database.as_bytes()]).await?;
    let mut sent = Revisions::new();
    let mut start: Option<Bytes> = None;
    loop {
        let mut args: Vec<&[u8]> = vec![PAGE];
        args.extend(start.as_deref());
        let (next, rows) = decode_page(source.call("RVCRDTPAGE", &args).await?)?;
        for (key, revision) in rows {
            if previous.get(&key) != Some(&revision) {
                match source.call("RVCRDTREAD", &[&key, b"EXPORT"]).await {
                    Ok(Value::Null) => {}
                    Ok(state) => {
                        let state = state.text().ok_or_else(|| protocol("invalid CRDT state"))?;
                        target.call("RVCRDT", &[&key, b"MERGE", state]).await?;
                    }
                    Err(rvt1::Error::Server(text)) if text.starts_with("WRONGTYPE") => continue,
                    Err(error) => return Err(error.into()),
                }
            }
            sent.insert(key, revision);
        }
        match next {
            Some(cursor) => start = Some(cursor),
            None => return Ok(sent),
        }
    }
}

async fn exchange(config: &Config, once: bool, failed: &mut bool) -> Result<(), Interruption> {
    let mut left = config.left.connect().await?;
    let mut right = config.right.connect().await?;
    let mut cache: HashMap<(usize, u8), Revisions> = HashMap::new();
    let mut full = Instant::now().checked_add(config.refresh);
    loop {
        if full.is_some_and(|deadline| Instant::now() >= deadline) {
            cache.clear();
            full = Instant::now().checked_add(config.refresh);
        }
        for direction in 0..2 {
            let (source, target) = if direction == 0 {
                (&mut left, &mut right)
            } else {
                (&mut right, &mut left)
            };
            for &database in &config.databases {
                let key = (direction, database);
                let previous = cache.remove(&key).unwrap_or_default();
                let sent = transfer(source, target, database, &previous).await?;
                cache.insert(key, sent);
            }
        }
        if *failed {
            eprintln!("Regional replication resumed");
            *failed = false;
        }
        if once {
            return Ok(());
        }
        tokio::time::sleep(config.interval).await;
    }
}

pub async fn run(config: &Config, once: bool) -> Result<(), Interruption> {
    let mut failed = false;
    loop {
        match exchange(config, once, &mut failed).await {
            Ok(()) => return Ok(()),
            Err(error) if once => return Err(error),
            Err(error) => {
                if !failed {
                    eprintln!("Regional replication interrupted: {error}");
                    failed = true;
                }
                tokio::time::sleep(config.interval.min(RETRY_CAP)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Config, ConfigError> {
        Config::parse(text, Path::new("conf"))
    }

    const ENDPOINTS: &str = r#""left": {"host": "127.0.0.1", "password_file": "secret"}, "right": {"host": "east", "port": 7000, "user": "replicator", "ca": "ca.pem", "cert": "c.pem", "key": "k.pem", "timeout": 2.5}"#;

    #[test]
    fn parses_configuration_relative_to_its_directory() {
        let config = parse(&format!(
            r#"{{{ENDPOINTS}, "databases": [0, 3], "interval_seconds": 0.035, "full_sync_seconds": 0.25}}"#
        ))
        .unwrap();
        assert_eq!(config.databases, vec![0, 3]);
        assert_eq!(config.interval, Duration::from_millis(35));
        assert_eq!(config.refresh, Duration::from_millis(250));
        assert_eq!(
            config.left,
            Spec {
                host: "127.0.0.1".into(),
                port: 6380,
                timeout: Some(Duration::from_secs(10)),
                tls: false,
                ca: None,
                identity: None,
                server_name: "127.0.0.1".into(),
                password_file: Some(Path::new("conf").join("secret")),
                user: "default".into(),
            }
        );
        let right = &config.right;
        assert!(right.tls);
        assert_eq!(right.port, 7000);
        assert_eq!(right.timeout, Some(Duration::from_millis(2500)));
        assert_eq!(right.ca, Some(Path::new("conf").join("ca.pem")));
        assert_eq!(
            right.identity,
            Some((
                Path::new("conf").join("c.pem"),
                Path::new("conf").join("k.pem")
            ))
        );
        assert_eq!(right.server_name, "east");
        assert_eq!(right.user, "replicator");
    }

    #[test]
    fn applies_defaults() {
        let config = parse(&format!("{{{ENDPOINTS}}}")).unwrap();
        assert_eq!(config.databases, (0..16).collect::<Vec<u8>>());
        assert_eq!(config.interval, Duration::from_secs(1));
        assert_eq!(config.refresh, Duration::from_secs(300));
        let config = parse(
            r#"{"left": {"host": "a", "tls": true, "cert": "c", "server_name": "n", "timeout": null, "key": "k"}, "right": {"host": "b", "cert": "c"}}"#,
        )
        .unwrap();
        assert!(config.left.tls && config.left.ca.is_none());
        assert_eq!(config.left.server_name, "n");
        assert_eq!(config.left.timeout, None);
        assert!(!config.right.tls && config.right.identity.is_none());
    }

    #[test]
    fn rejects_invalid_settings() {
        for settings in [
            r#""databases": []"#,
            r#""databases": [16]"#,
            r#""databases": [1.0]"#,
            r#""databases": [true]"#,
            r#""databases": "0""#,
            r#""interval_seconds": 0"#,
            r#""interval_seconds": -1"#,
            r#""full_sync_seconds": 0"#,
            r#""interval_seconds": "1""#,
        ] {
            assert!(
                matches!(
                    parse(&format!("{{{ENDPOINTS}, {settings}}}")),
                    Err(ConfigError::Settings)
                ),
                "{settings}"
            );
        }
        assert!(matches!(parse("[]"), Err(ConfigError::Settings)));
        assert!(matches!(parse("{"), Err(ConfigError::Json(_))));
        assert!(matches!(
            parse(r#"{"left": {"host": "a"}}"#),
            Err(ConfigError::Endpoint { side: "right", .. })
        ));
        assert!(matches!(
            parse(r#"{"left": {"port": 1}, "right": {"host": "b"}}"#),
            Err(ConfigError::Endpoint { side: "left", .. })
        ));
        assert!(matches!(
            parse(r#"{"left": {"host": "a", "port": 70000}, "right": {"host": "b"}}"#),
            Err(ConfigError::Endpoint { .. })
        ));
        assert!(matches!(
            parse(r#"{"left": {"host": "a", "tls": 1, "cert": "c"}, "right": {"host": "b"}}"#),
            Err(ConfigError::Endpoint { .. })
        ));
    }

    #[test]
    fn decodes_crdt_pages() {
        let page = Value::Array(vec![
            Value::Bulk(Bytes::from_static(b"b")),
            Value::Array(vec![Value::Array(vec![
                Value::Bulk(Bytes::from_static(b"a")),
                Value::Int(4),
            ])]),
        ]);
        let (cursor, rows) = decode_page(page).unwrap();
        assert_eq!(cursor.as_deref(), Some(b"b".as_slice()));
        assert_eq!(rows, vec![(Bytes::from_static(b"a"), Value::Int(4))]);
        let (cursor, rows) =
            decode_page(Value::Array(vec![Value::Null, Value::Array(vec![])])).unwrap();
        assert!(cursor.is_none() && rows.is_empty());
        assert!(decode_page(Value::Array(vec![Value::Null])).is_err());
    }

    #[test]
    fn describes_interruptions() {
        let eof = Interruption::from(io::Error::new(io::ErrorKind::UnexpectedEof, "early eof"));
        assert_eq!(eof.to_string(), "incomplete reply");
        let server = Interruption::from(rvt1::Error::Server("NOAUTH x".into()));
        assert_eq!(server.to_string(), "NOAUTH x");
    }
}
