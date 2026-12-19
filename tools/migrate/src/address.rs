use std::{path::PathBuf, time::Duration};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq)]
pub enum Location {
    Tcp { host: String, port: u16 },
    Unix(PathBuf),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Verification {
    Disabled,
    Required { check_hostname: bool },
}

#[derive(Clone, Debug, PartialEq)]
pub struct TlsSettings {
    pub verification: Verification,
    pub ca_file: Option<PathBuf>,
    pub ca_directory: Option<PathBuf>,
    pub ca_data: Option<String>,
    pub certificate: Option<PathBuf>,
    pub private_key: Option<PathBuf>,
    pub tls13_only: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Address {
    pub location: Location,
    pub tls: Option<TlsSettings>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub client_name: Option<String>,
    pub database: i64,
    pub socket_timeout: Option<Duration>,
    pub connect_timeout: Option<Duration>,
}

const IGNORED_OPTIONS: &[&str] = &[
    "socket_keepalive",
    "socket_keepalive_options",
    "socket_read_size",
    "socket_type",
    "retry_on_timeout",
    "retry_on_error",
    "max_connections",
    "health_check_interval",
    "encoding",
    "encoding_errors",
    "decode_responses",
    "lib_name",
    "lib_version",
    "protocol",
    "timeout",
    "legacy_responses",
    "ssl_password",
    "ssl_ciphers",
    "ssl_validate_ocsp",
    "ssl_validate_ocsp_stapled",
    "ssl_include_verify_flags",
    "ssl_exclude_verify_flags",
];

fn percent_decode(text: &str, plus_as_space: bool) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        let hex = |offset: usize| {
            bytes
                .get(index + offset)
                .and_then(|b| (*b as char).to_digit(16))
        };
        if byte == b'%'
            && let (Some(high), Some(low)) = (hex(1), hex(2))
        {
            out.push((high * 16 + low) as u8);
            index += 3;
            continue;
        }
        out.push(if plus_as_space && byte == b'+' {
            b' '
        } else {
            byte
        });
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_pairs(query: &str) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = Vec::new();
    for part in query.split('&') {
        let Some((name, value)) = part.split_once('=') else {
            continue;
        };
        if value.is_empty() {
            continue;
        }
        let name = percent_decode(name, true);
        if pairs.iter().all(|(known, _)| *known != name) {
            pairs.push((name, percent_decode(value, true)));
        }
    }
    pairs
}

fn python_int(text: &str) -> Option<i64> {
    crate::reply::python_int(text.as_bytes())
}

fn python_bool(text: &str) -> bool {
    !matches!(
        text.to_uppercase().as_str(),
        "0" | "F" | "FALSE" | "N" | "NO"
    )
}

fn seconds(name: &str, text: &str) -> Result<Duration, String> {
    crate::reply::python_float(text.as_bytes())
        .and_then(|value| Duration::try_from_secs_f64(value).ok())
        .ok_or_else(|| format!("Invalid value for '{name}' in connection URL."))
}

struct Parts<'a> {
    scheme: String,
    netloc: &'a str,
    path: &'a str,
    query: &'a str,
}

fn split(url: &str) -> Parts<'_> {
    let (scheme, rest) = url.split_once(':').unwrap_or(("", url));
    let rest = rest.split_once('#').map_or(rest, |(before, _)| before);
    let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (netloc, path) = match rest.strip_prefix("//") {
        Some(after) => match after.find('/') {
            Some(slash) => (&after[..slash], &after[slash..]),
            None => (after, ""),
        },
        None => ("", rest),
    };
    Parts {
        scheme: scheme.to_ascii_lowercase(),
        netloc,
        path,
        query,
    }
}

struct Authority {
    username: Option<String>,
    password: Option<String>,
    host: Option<String>,
    port: Option<u16>,
}

fn authority(netloc: &str) -> Result<Authority, String> {
    let (userinfo, hostport) = match netloc.rsplit_once('@') {
        Some((userinfo, hostport)) => (Some(userinfo), hostport),
        None => (None, netloc),
    };
    let (username, password) = match userinfo {
        Some(userinfo) => match userinfo.split_once(':') {
            Some((user, password)) => (Some(user), Some(password)),
            None => (Some(userinfo), None),
        },
        None => (None, None),
    };
    let (host, port) = if let Some(bracketed) = hostport.strip_prefix('[') {
        let (host, after) = bracketed
            .split_once(']')
            .ok_or_else(|| "Invalid IPv6 URL".to_owned())?;
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(format!(
                "'{host}' does not appear to be an IPv4 or IPv6 address"
            ));
        }
        (host, after.strip_prefix(':').unwrap_or(""))
    } else {
        if hostport.contains(']') {
            return Err("Invalid IPv6 URL".to_owned());
        }
        hostport.split_once(':').unwrap_or((hostport, ""))
    };
    let port = if port.is_empty() {
        None
    } else {
        if !port.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(format!(
                "Port could not be cast to integer value as '{port}'"
            ));
        }
        let number: u64 = port
            .parse()
            .map_err(|_| "Port out of range 0-65535".to_owned())?;
        Some(u16::try_from(number).map_err(|_| "Port out of range 0-65535".to_owned())?)
    };
    let present = |text: Option<&str>| {
        text.filter(|text| !text.is_empty())
            .map(|text| percent_decode(text, false))
    };
    Ok(Authority {
        username: present(username),
        password: present(password),
        host: present(Some(host.to_lowercase().as_str())),
        port,
    })
}

pub fn parse(url: &str) -> Result<Address, String> {
    let lowered = url.to_lowercase();
    if !["redis://", "rediss://", "unix://"]
        .iter()
        .any(|scheme| lowered.starts_with(scheme))
    {
        return Err(
            "Redis URL must specify one of the following schemes (redis://, rediss://, unix://)"
                .to_owned(),
        );
    }
    let cleaned: String = url
        .trim_matches(|character: char| character <= ' ')
        .chars()
        .filter(|character| !matches!(character, '\t' | '\r' | '\n'))
        .collect();
    let parts = split(&cleaned);
    let authority = authority(parts.netloc)?;
    let mut options = query_pairs(parts.query);
    let mut take = |name: &str| {
        options
            .iter()
            .position(|(known, _)| known == name)
            .map(|position| options.remove(position).1)
    };
    let invalid_value = |name: &str| format!("Invalid value for '{name}' in connection URL.");
    let database_option = match take("db") {
        Some(text) => Some(python_int(&text).ok_or_else(|| invalid_value("db"))?),
        None => None,
    };
    let socket_timeout = match take("socket_timeout") {
        Some(text) => Some(seconds("socket_timeout", &text)?),
        None => Some(DEFAULT_TIMEOUT),
    };
    let connect_timeout = match take("socket_connect_timeout") {
        Some(text) => Some(seconds("socket_connect_timeout", &text)?),
        None => Some(DEFAULT_TIMEOUT),
    };
    let username = authority.username.or(take("username"));
    let password = authority.password.or(take("password"));
    let client_name = take("client_name");
    let check_hostname = take("ssl_check_hostname").is_none_or(|text| python_bool(&text));
    let certificate_requirement = take("ssl_cert_reqs");
    let ca_file = take("ssl_ca_certs").map(PathBuf::from);
    let ca_directory = take("ssl_ca_path").map(PathBuf::from);
    let ca_data = take("ssl_ca_data");
    let certificate = take("ssl_certfile").map(PathBuf::from);
    let private_key = take("ssl_keyfile").map(PathBuf::from);
    let tls13_only = match take("ssl_min_version") {
        Some(text) => python_int(&text).ok_or_else(|| invalid_value("ssl_min_version"))? >= 772,
        None => false,
    };
    if let Some((name, _)) = options
        .iter()
        .find(|(name, _)| !IGNORED_OPTIONS.contains(&name.as_str()))
    {
        return Err(format!("unsupported connection URL option '{name}'"));
    }
    let (location, database, secure) = if parts.scheme == "unix" {
        (
            Location::Unix(PathBuf::from(percent_decode(parts.path, false))),
            database_option.unwrap_or(0),
            false,
        )
    } else {
        let path_database = if parts.path.is_empty() {
            None
        } else {
            python_int(&percent_decode(parts.path, false).replace('/', ""))
        };
        (
            Location::Tcp {
                host: authority.host.unwrap_or_else(|| "localhost".to_owned()),
                port: authority.port.unwrap_or(6379),
            },
            database_option.or(path_database).unwrap_or(0),
            parts.scheme == "rediss",
        )
    };
    let tls = if secure {
        let verification = match certificate_requirement.as_deref() {
            None | Some("required" | "optional") => Verification::Required { check_hostname },
            Some("none") => Verification::Disabled,
            Some(other) => {
                return Err(format!(
                    "Invalid SSL Certificate Requirements Flag: {other}"
                ));
            }
        };
        Some(TlsSettings {
            verification,
            ca_file,
            ca_directory,
            ca_data,
            certificate,
            private_key,
            tls13_only,
        })
    } else {
        None
    };
    Ok(Address {
        location,
        tls,
        username,
        password,
        client_name,
        database,
        socket_timeout,
        connect_timeout,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tcp(address: &Address) -> (&str, u16) {
        match &address.location {
            Location::Tcp { host, port } => (host, *port),
            Location::Unix(_) => panic!("expected TCP"),
        }
    }

    #[test]
    fn parses_plain_urls() {
        let address = parse("redis://127.0.0.1:16379").unwrap();
        assert_eq!(tcp(&address), ("127.0.0.1", 16379));
        assert_eq!(address.database, 0);
        assert!(address.tls.is_none());
        assert_eq!(address.username, None);
        assert_eq!(address.socket_timeout, Some(DEFAULT_TIMEOUT));
        let defaults = parse("REDIS://").unwrap();
        assert_eq!(tcp(&defaults), ("localhost", 6379));
        assert_eq!(parse("redis://Example.COM/0").unwrap().database, 0);
        assert_eq!(parse("redis://host/3").unwrap().database, 3);
        assert_eq!(parse("redis://host/1/2").unwrap().database, 12);
        assert_eq!(parse("redis://host/abc").unwrap().database, 0);
        assert_eq!(parse("redis://host/3?db=0").unwrap().database, 0);
        assert_eq!(parse("redis://host?db=5").unwrap().database, 5);
        assert_eq!(parse("redis://host?db=").unwrap().database, 0);
        assert_eq!(tcp(&parse("redis://[::1]:7000").unwrap()), ("::1", 7000));
    }

    #[test]
    fn decodes_credentials_and_options() {
        let address = parse(
            "rediss://user%40corp:p%3Ass@cache.internal:6380?client_name=mover&socket_timeout=2.5&ssl_cert_reqs=none&ssl_ca_certs=%2Fca.pem",
        )
        .unwrap();
        assert_eq!(address.username.as_deref(), Some("user@corp"));
        assert_eq!(address.password.as_deref(), Some("p:ss"));
        assert_eq!(address.client_name.as_deref(), Some("mover"));
        assert_eq!(address.socket_timeout, Some(Duration::from_millis(2500)));
        let tls = address.tls.unwrap();
        assert_eq!(tls.verification, Verification::Disabled);
        assert_eq!(tls.ca_file, Some(PathBuf::from("/ca.pem")));
        let only_password = parse("redis://:secret@host").unwrap();
        assert_eq!(only_password.username, None);
        assert_eq!(only_password.password.as_deref(), Some("secret"));
        let hostname = parse("rediss://host?ssl_check_hostname=false").unwrap();
        assert_eq!(
            hostname.tls.unwrap().verification,
            Verification::Required {
                check_hostname: false
            }
        );
        let query_password = parse("redis://host?password=a+b").unwrap();
        assert_eq!(query_password.password.as_deref(), Some("a b"));
    }

    #[test]
    fn rejects_invalid_urls() {
        assert!(parse("http://host").unwrap_err().contains("schemes"));
        assert!(parse("redis:host").is_err());
        assert!(
            parse("redis://host:99999")
                .unwrap_err()
                .contains("out of range")
        );
        assert!(parse("redis://host:port").unwrap_err().contains("integer"));
        assert!(parse("redis://host?db=x").unwrap_err().contains("'db'"));
        assert!(parse("redis://[::1").unwrap_err().contains("IPv6"));
        assert!(parse("rediss://host?ssl_cert_reqs=maybe").is_err());
        assert!(
            parse("redis://host?unknown=1")
                .unwrap_err()
                .contains("unknown")
        );
        assert_eq!(
            parse("unix:///tmp/redis.sock?db=2").unwrap().location,
            Location::Unix(PathBuf::from("/tmp/redis.sock"))
        );
    }
}
