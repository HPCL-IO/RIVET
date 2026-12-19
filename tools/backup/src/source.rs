use crate::Error;
use rivet_wire::{
    resp,
    rvt1::{Endpoint, Value},
    tls::{self, Connector},
};
use std::{path::PathBuf, time::Duration};

pub const DEFAULT_URL: &str = "redis://127.0.0.1:6379";

#[derive(Debug, PartialEq)]
pub struct JournalStatus {
    pub token: Vec<u8>,
    pub revision: u64,
    pub size: u64,
}

pub trait JournalSource {
    async fn status(&mut self) -> Result<JournalStatus, Error>;
    async fn read(&mut self, token: &[u8], start: u64, count: u64) -> Result<Vec<u8>, Error>;
}

#[derive(Debug, Default, PartialEq)]
pub struct Security {
    pub ca: Option<PathBuf>,
    pub certificate: Option<PathBuf>,
    pub key: Option<PathBuf>,
}

#[derive(Debug, PartialEq)]
pub enum Address {
    Tcp {
        host: String,
        port: u16,
        tls: Option<Security>,
    },
    Unix(PathBuf),
}

#[derive(Debug, PartialEq)]
pub struct Target {
    pub address: Address,
    pub username: Option<String>,
    pub password: Option<String>,
    pub database: i64,
    pub timeout: Option<Duration>,
    pub connect_timeout: Option<Duration>,
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = (bytes[index] == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|pair| std::str::from_utf8(pair).ok())
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match escaped {
            Some(byte) => {
                out.push(byte);
                index += 3;
            }
            None => {
                out.push(bytes[index]);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_pairs(query: &str) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = Vec::new();
    for part in query.split(['&', ';']) {
        let Some((name, value)) = part.split_once('=') else {
            continue;
        };
        let decode = |text: &str| percent_decode(&text.replace('+', " "));
        let (name, value) = (decode(name), decode(value));
        if value.is_empty() || pairs.iter().any(|(known, _)| *known == name) {
            continue;
        }
        pairs.push((name, value));
    }
    pairs
}

fn seconds(name: &str, value: &str) -> Result<Duration, Error> {
    value
        .trim()
        .parse::<f64>()
        .ok()
        .and_then(|value| Duration::try_from_secs_f64(value).ok())
        .ok_or_else(|| format!("Invalid value for '{name}' in connection URL.").into())
}

impl Target {
    pub fn parse(url: &str) -> Result<Self, Error> {
        let scheme = ["redis", "rediss", "unix"]
            .into_iter()
            .find(|scheme| {
                url.strip_prefix(scheme)
                    .is_some_and(|rest| rest.starts_with("://"))
            })
            .ok_or(
                "Redis URL must specify one of the following schemes (redis://, rediss://, unix://)",
            )?;
        let rest = &url[scheme.len() + 3..];
        let rest = rest.split_once('#').map_or(rest, |(before, _)| before);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (netloc, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let (userinfo, hostport) = netloc.rsplit_once('@').unwrap_or(("", netloc));
        let (username, password) = match userinfo.split_once(':') {
            Some((user, password)) => (user, Some(password)),
            None => (userinfo, None),
        };
        let username = Some(percent_decode(username)).filter(|text| !text.is_empty());
        let password = password.map(percent_decode).filter(|text| !text.is_empty());
        let mut target = Self {
            address: Address::Unix(PathBuf::new()),
            username,
            password,
            database: 0,
            timeout: None,
            connect_timeout: None,
        };
        let mut security = Security::default();
        let mut database = None;
        for (name, value) in query_pairs(query) {
            match name.as_str() {
                "db" => {
                    database =
                        Some(value.trim().parse::<i64>().map_err(|_| {
                            Error::from("Invalid value for 'db' in connection URL.")
                        })?)
                }
                "socket_timeout" => target.timeout = Some(seconds(&name, &value)?),
                "socket_connect_timeout" => target.connect_timeout = Some(seconds(&name, &value)?),
                "ssl_ca_certs" => security.ca = Some(value.into()),
                "ssl_certfile" => security.certificate = Some(value.into()),
                "ssl_keyfile" => security.key = Some(value.into()),
                _ => {}
            }
        }
        if scheme == "unix" {
            target.address = Address::Unix(percent_decode(path).into());
            target.database = database.unwrap_or(0);
            return Ok(target);
        }
        let (host, port) = if let Some(bracketed) = hostport.strip_prefix('[') {
            let (host, after) = bracketed.split_once(']').ok_or("Invalid IPv6 URL")?;
            (host, after.strip_prefix(':'))
        } else {
            match hostport.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (hostport, None),
            }
        };
        let host = percent_decode(&host.to_lowercase());
        let port = match port.filter(|port| !port.is_empty()) {
            Some(port) => port
                .parse::<u16>()
                .map_err(|_| format!("Port could not be cast to integer value as '{port}'"))?,
            None => 0,
        };
        target.address = Address::Tcp {
            host: if host.is_empty() {
                "localhost".into()
            } else {
                host
            },
            port: if port == 0 { 6379 } else { port },
            tls: (scheme == "rediss").then_some(security),
        };
        target.database = database.unwrap_or_else(|| {
            percent_decode(path)
                .replace('/', "")
                .trim()
                .parse()
                .unwrap_or(0)
        });
        Ok(target)
    }
}

pub struct RespSource {
    client: resp::Client,
}

impl RespSource {
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let target = Target::parse(url)?;
        let connect_timeout = target.connect_timeout.or(target.timeout);
        let mut client = match &target.address {
            Address::Tcp { host, port, tls } => {
                let connector = match tls {
                    Some(security) => {
                        let identity = match (&security.certificate, &security.key) {
                            (Some(certificate), Some(key)) => {
                                Some((certificate.as_path(), key.as_path()))
                            }
                            (Some(certificate), None) => {
                                Some((certificate.as_path(), certificate.as_path()))
                            }
                            _ => None,
                        };
                        let config = tls::client_config(security.ca.as_deref(), identity)?;
                        Some(Connector::new(config, host.clone()))
                    }
                    None => None,
                };
                let mut endpoint = Endpoint::new(host.clone(), *port);
                endpoint.tls = connector;
                endpoint.timeout = connect_timeout;
                resp::Client::connect(&endpoint).await?
            }
            Address::Unix(path) => unix_client(path, connect_timeout).await?,
        };
        client.set_timeout(target.timeout);
        if let Some(password) = &target.password {
            client
                .authenticate(
                    target.username.as_deref().map(str::as_bytes),
                    password.as_bytes(),
                )
                .await?;
        }
        if target.database != 0 {
            client
                .call(&[b"SELECT".as_slice(), target.database.to_string().as_bytes()])
                .await?;
        }
        Ok(Self { client })
    }
}

#[cfg(unix)]
async fn unix_client(
    path: &std::path::Path,
    timeout: Option<Duration>,
) -> Result<resp::Client, Error> {
    let connect = tokio::net::UnixStream::connect(path);
    let stream = match timeout {
        Some(limit) => tokio::time::timeout(limit, connect)
            .await
            .map_err(|_| "connection timed out")??,
        None => connect.await?,
    };
    Ok(resp::Client::open(Box::new(stream), timeout))
}

#[cfg(not(unix))]
async fn unix_client(_: &std::path::Path, _: Option<Duration>) -> Result<resp::Client, Error> {
    Err("unix:// connections require a Unix platform".into())
}

impl JournalSource for RespSource {
    async fn status(&mut self) -> Result<JournalStatus, Error> {
        let reply = self.client.call(&[b"RVBACKUP".as_slice()]).await?;
        parse_status(reply)
    }

    async fn read(&mut self, token: &[u8], start: u64, count: u64) -> Result<Vec<u8>, Error> {
        let reply = self
            .client
            .call(&[
                b"RVBACKUP".as_slice(),
                token,
                start.to_string().as_bytes(),
                count.to_string().as_bytes(),
            ])
            .await?;
        reply
            .into_bulk()
            .map(Vec::from)
            .ok_or_else(|| "incomplete journal read".into())
    }
}

pub fn parse_status(reply: Value) -> Result<JournalStatus, Error> {
    let unexpected = || -> Error { "unexpected RVBACKUP reply".into() };
    let items = reply.into_items().ok_or_else(unexpected)?;
    let [token, revision, size] = <[Value; 3]>::try_from(items).map_err(|_| unexpected())?;
    let token = token.text().ok_or_else(unexpected)?.to_vec();
    let number = |value: &Value| {
        value
            .int()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(unexpected)
    };
    Ok(JournalStatus {
        token,
        revision: number(&revision)?,
        size: number(&size)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(text: &str) -> Value {
        Value::Bulk(text.as_bytes().to_vec().into())
    }

    #[test]
    fn default_url_targets_local_server() {
        let target = Target::parse(DEFAULT_URL).unwrap();
        assert_eq!(
            target.address,
            Address::Tcp {
                host: "127.0.0.1".into(),
                port: 6379,
                tls: None
            }
        );
        assert_eq!(target.database, 0);
        assert!(target.password.is_none() && target.username.is_none());
    }

    #[test]
    fn urls_follow_redis_py_parsing() {
        let target = Target::parse(
            "rediss://ops:p%40ss@Cache.Example:6380/3?ssl_ca_certs=/ca.pem&socket_timeout=2.5",
        )
        .unwrap();
        assert_eq!(
            target.address,
            Address::Tcp {
                host: "cache.example".into(),
                port: 6380,
                tls: Some(Security {
                    ca: Some("/ca.pem".into()),
                    certificate: None,
                    key: None
                })
            }
        );
        assert_eq!(target.username.as_deref(), Some("ops"));
        assert_eq!(target.password.as_deref(), Some("p@ss"));
        assert_eq!(target.database, 3);
        assert_eq!(target.timeout, Some(Duration::from_millis(2500)));
        let target = Target::parse("redis://:secret@[::1]:7000/x?db=5").unwrap();
        assert_eq!(
            target.address,
            Address::Tcp {
                host: "::1".into(),
                port: 7000,
                tls: None
            }
        );
        assert_eq!(target.username, None);
        assert_eq!(target.password.as_deref(), Some("secret"));
        assert_eq!(target.database, 5);
        assert_eq!(Target::parse("redis://host/abc").unwrap().database, 0);
        assert_eq!(
            Target::parse("unix:///run/rivet.sock?db=2").unwrap(),
            Target {
                address: Address::Unix("/run/rivet.sock".into()),
                username: None,
                password: None,
                database: 2,
                timeout: None,
                connect_timeout: None
            }
        );
        assert!(
            Target::parse("http://host")
                .unwrap_err()
                .to_string()
                .starts_with("Redis URL must specify one of the following schemes")
        );
        assert!(Target::parse("redis://host:99999").is_err());
        assert!(Target::parse("redis://host?db=x").is_err());
    }

    #[test]
    fn backup_status_reply_is_validated() {
        let status = parse_status(Value::Array(vec![
            bulk("epoch"),
            Value::Int(9),
            Value::Int(4096),
        ]))
        .unwrap();
        assert_eq!(
            status,
            JournalStatus {
                token: b"epoch".to_vec(),
                revision: 9,
                size: 4096
            }
        );
        assert!(parse_status(Value::Array(vec![bulk("epoch"), Value::Int(9)])).is_err());
        assert!(
            parse_status(Value::Array(vec![bulk("e"), Value::Int(-1), Value::Int(1)])).is_err()
        );
        assert!(parse_status(Value::Null).is_err());
    }
}
