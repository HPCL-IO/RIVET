use super::conninfo::Conninfo;
use crate::event::Event;
use crate::trust::{Identity, Verification, client_config};
use anyhow::{Context, Result, anyhow, bail};
use rivet_wire::tls;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio_postgres::config::SslMode;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config, Statement};
use tokio_postgres_rustls_improved::MakeRustlsConnect;

const CREATE: &str = "CREATE TABLE IF NOT EXISTS rivet_changes (id text PRIMARY KEY, source text NOT NULL, received_order bigint GENERATED ALWAYS AS IDENTITY, event jsonb NOT NULL)";
const INSERT: &str =
    "INSERT INTO rivet_changes(id,source,event) VALUES($1,$2,$3::jsonb) ON CONFLICT(id) DO NOTHING";

const FORWARDED: &[&str] = &[
    "user",
    "password",
    "dbname",
    "host",
    "hostaddr",
    "port",
    "options",
    "application_name",
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_count",
    "tcp_user_timeout",
    "sslnegotiation",
    "target_session_attrs",
    "channel_binding",
    "load_balance_hosts",
];

const LOCAL: &[&str] = &[
    "passfile",
    "connect_timeout",
    "client_encoding",
    "fallback_application_name",
    "sslmode",
    "sslcompression",
    "sslcert",
    "sslkey",
    "sslcertmode",
    "sslrootcert",
    "sslsni",
    "gssencmode",
];

const ENVIRONMENT: &[(&str, &str)] = &[
    ("PGHOST", "host"),
    ("PGHOSTADDR", "hostaddr"),
    ("PGPORT", "port"),
    ("PGDATABASE", "dbname"),
    ("PGUSER", "user"),
    ("PGPASSWORD", "password"),
    ("PGPASSFILE", "passfile"),
    ("PGCHANNELBINDING", "channel_binding"),
    ("PGOPTIONS", "options"),
    ("PGAPPNAME", "application_name"),
    ("PGCLIENTENCODING", "client_encoding"),
    ("PGSSLMODE", "sslmode"),
    ("PGSSLNEGOTIATION", "sslnegotiation"),
    ("PGSSLCERT", "sslcert"),
    ("PGSSLKEY", "sslkey"),
    ("PGSSLCERTMODE", "sslcertmode"),
    ("PGSSLROOTCERT", "sslrootcert"),
    ("PGSSLSNI", "sslsni"),
    ("PGGSSENCMODE", "gssencmode"),
    ("PGTARGETSESSIONATTRS", "target_session_attrs"),
    ("PGLOADBALANCEHOSTS", "load_balance_hosts"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl Mode {
    fn parse(text: &str) -> Result<Self> {
        Ok(match text {
            "disable" => Self::Disable,
            "allow" => Self::Allow,
            "prefer" => Self::Prefer,
            "require" => Self::Require,
            "verify-ca" => Self::VerifyCa,
            "verify-full" => Self::VerifyFull,
            other => bail!("invalid sslmode value: \"{other}\""),
        })
    }
}

pub struct Postgres {
    client: Client,
    insert: Statement,
    source: String,
}

fn settings_directory() -> Option<PathBuf> {
    if cfg!(windows) {
        std::env::var_os("APPDATA").map(|base| PathBuf::from(base).join("postgresql"))
    } else {
        std::env::var_os("HOME").map(|base| PathBuf::from(base).join(".postgresql"))
    }
}

fn default_password_file() -> Option<PathBuf> {
    if cfg!(windows) {
        std::env::var_os("APPDATA")
            .map(|base| PathBuf::from(base).join("postgresql").join("pgpass.conf"))
    } else {
        std::env::var_os("HOME").map(|base| PathBuf::from(base).join(".pgpass"))
    }
}

const DEFAULT_SOCKET_DIRECTORY: &str = "/tmp";

fn resolve(info: &mut Conninfo) -> Result<()> {
    for (variable, key) in ENVIRONMENT {
        if let Ok(value) = std::env::var(variable)
            && !value.is_empty()
        {
            info.set_default(key, value)?;
        }
    }
    for key in info.keys() {
        if !FORWARDED.contains(&key) && !LOCAL.contains(&key) {
            bail!("connection option \"{key}\" is not supported");
        }
    }
    if matches!(info.get("gssencmode"), Some("require")) {
        bail!("gssencmode=require is not supported");
    }
    if let Some(fallback) = info.get("fallback_application_name").map(str::to_owned) {
        info.set_default("application_name", fallback)?;
    }
    if info.get("host").is_none() && info.get("hostaddr").is_none() {
        let host = if cfg!(windows) {
            "localhost"
        } else {
            DEFAULT_SOCKET_DIRECTORY
        };
        info.set("host", host)?;
    }
    Ok(())
}

fn tls_settings(info: &Conninfo) -> Result<(Mode, MakeRustlsConnect)> {
    let directory = settings_directory();
    let in_directory = |name: &str| directory.as_ref().map(|base| base.join(name));
    let rootcert = info.get("sslrootcert");
    let mode = match info.get("sslmode") {
        Some(text) => Mode::parse(text)?,
        None if rootcert == Some("system") => Mode::VerifyFull,
        None => Mode::Prefer,
    };
    if rootcert == Some("system") && mode != Mode::VerifyFull {
        bail!(
            "weak sslmode \"{}\" may not be used with sslrootcert=system (use \"verify-full\")",
            info.get("sslmode").unwrap_or_default()
        );
    }
    let roots = match rootcert {
        Some("system") => Some(tls::roots(None)?),
        _ => {
            let path = rootcert
                .map(PathBuf::from)
                .or_else(|| in_directory("root.crt"));
            match path {
                Some(path) if path.is_file() => Some(tls::roots(Some(&path))?),
                path if matches!(mode, Mode::VerifyCa | Mode::VerifyFull) => bail!(
                    "root certificate file \"{}\" does not exist\nEither provide the file, use the system's trusted roots with sslrootcert=system, or change sslmode to disable server certificate verification.",
                    path.map(|path| path.display().to_string())
                        .unwrap_or_default()
                ),
                _ => None,
            }
        }
    };
    let verification = match roots {
        Some(roots) if mode == Mode::VerifyFull => Verification::Full(roots),
        Some(roots) => Verification::ChainOnly(roots),
        None => Verification::Disabled,
    };
    let certificate_mode = info.get("sslcertmode").unwrap_or("allow");
    if !matches!(certificate_mode, "allow" | "disable" | "require") {
        bail!("invalid sslcertmode value: \"{certificate_mode}\"");
    }
    let certificate = info
        .get("sslcert")
        .map(PathBuf::from)
        .or_else(|| in_directory("postgresql.crt"))
        .filter(|path| path.is_file() && certificate_mode != "disable");
    let identity = match certificate {
        Some(certificate) => {
            let key = info
                .get("sslkey")
                .map(PathBuf::from)
                .or_else(|| in_directory("postgresql.key"))
                .filter(|path| path.is_file())
                .ok_or_else(|| {
                    anyhow!(
                        "certificate present, but not private key file \"{}\"",
                        info.get("sslkey").unwrap_or("postgresql.key")
                    )
                })?;
            Some(Identity::from_files(&certificate, &key)?)
        }
        None if certificate_mode == "require" => {
            bail!("sslcertmode=require requires a client certificate")
        }
        None => None,
    };
    let config = client_config(verification, identity, &[b"postgresql"])?;
    Ok((mode, MakeRustlsConnect::new(config)))
}

fn password_field(line: &str) -> Vec<(String, bool)> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut escaped_any = false;
    let mut characters = line.chars();
    while let Some(character) = characters.next() {
        match character {
            '\\' => {
                escaped_any = true;
                current.extend(characters.next());
            }
            ':' if fields.len() < 4 => {
                fields.push((std::mem::take(&mut current), escaped_any));
                escaped_any = false;
            }
            ':' => break,
            other => current.push(other),
        }
    }
    fields.push((current, escaped_any));
    fields
}

pub fn password_from_file(
    contents: &str,
    host: &str,
    port: &str,
    database: &str,
    user: &str,
) -> Option<String> {
    let wanted = [host, port, database, user];
    for line in contents.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields = password_field(line);
        if fields.len() != 5 {
            continue;
        }
        let matches = fields[..4]
            .iter()
            .zip(wanted)
            .all(|((field, escaped), value)| (field == "*" && !escaped) || field == value);
        if matches {
            return Some(fields[4].0.clone());
        }
    }
    None
}

fn first(list: &str) -> &str {
    list.split(',').next().unwrap_or_default()
}

fn stored_password(info: &Conninfo) -> Result<Option<String>> {
    let Some(path) = info
        .get("passfile")
        .map(PathBuf::from)
        .or_else(default_password_file)
    else {
        return Ok(None);
    };
    let Ok(contents) = std::fs::read_to_string(&path) else {
        return Ok(None);
    };
    if !private_file(&path) {
        eprintln!(
            "WARNING: password file \"{}\" has group or world access; permissions should be u=rw (0600) or less",
            path.display()
        );
        return Ok(None);
    }
    let user = match info.get("user") {
        Some(user) => user.to_owned(),
        None => whoami::username()?,
    };
    let host = match info.get("host").map(first) {
        Some(host) if !host.is_empty() && host != DEFAULT_SOCKET_DIRECTORY => host.to_owned(),
        Some(_) => "localhost".to_owned(),
        None => first(info.get("hostaddr").unwrap_or("localhost")).to_owned(),
    };
    let port = info.get("port").map(first).filter(|port| !port.is_empty());
    let database = info.get("dbname").unwrap_or(&user).to_owned();
    Ok(password_from_file(
        &contents,
        &host,
        port.unwrap_or("5432"),
        &database,
        &user,
    ))
}

#[cfg(unix)]
fn private_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|meta| meta.permissions().mode() & 0o077 == 0)
}

#[cfg(not(unix))]
fn private_file(_path: &Path) -> bool {
    true
}

async fn attempt(
    config: &Config,
    mode: SslMode,
    connector: &MakeRustlsConnect,
    timeout: Duration,
) -> Result<Client> {
    let mut config = config.clone();
    config.ssl_mode(mode);
    let (client, connection) = tokio::time::timeout(timeout, config.connect(connector.clone()))
        .await
        .map_err(|_| anyhow!("connection timeout expired"))??;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

impl Postgres {
    pub async fn open(target: &str, source: &str, timeout_seconds: f64) -> Result<Self> {
        let mut info = Conninfo::parse(target)?;
        resolve(&mut info)?;
        let (mode, connector) = tls_settings(&info)?;
        let mut config: Config = info.render(FORWARDED).parse()?;
        if config.get_password().is_none()
            && let Some(password) = stored_password(&info)?
        {
            config.password(password);
        }
        let timeout = Duration::from_secs((timeout_seconds as u64).max(2));
        config.connect_timeout(timeout);
        let client = match mode {
            Mode::Disable => attempt(&config, SslMode::Disable, &connector, timeout).await,
            Mode::Allow => match attempt(&config, SslMode::Disable, &connector, timeout).await {
                Ok(client) => Ok(client),
                Err(_) => attempt(&config, SslMode::Require, &connector, timeout).await,
            },
            Mode::Prefer => match attempt(&config, SslMode::Prefer, &connector, timeout).await {
                Ok(client) => Ok(client),
                Err(_) => attempt(&config, SslMode::Disable, &connector, timeout).await,
            },
            Mode::Require | Mode::VerifyCa | Mode::VerifyFull => {
                attempt(&config, SslMode::Require, &connector, timeout).await
            }
        }
        .context("cannot connect to PostgreSQL")?;
        client.batch_execute(CREATE).await?;
        let insert = client
            .prepare_typed(INSERT, &[Type::TEXT, Type::TEXT, Type::TEXT])
            .await?;
        Ok(Self {
            client,
            insert,
            source: source.to_owned(),
        })
    }

    pub async fn deliver(&mut self, event: &Event) -> Result<()> {
        self.client
            .execute(&self.insert, &[&event.id, &self.source, &event.body])
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_file_matches_like_libpq() {
        let contents = "# comment\nother:5432:*:*:wrong\n\
            db.example:*:app:alice:s3cr\\:et:ignored\n\
            *:*:*:*:fallback\r\n";
        assert_eq!(
            password_from_file(contents, "db.example", "5433", "app", "alice").as_deref(),
            Some("s3cr:et")
        );
        assert_eq!(
            password_from_file(contents, "db.example", "5433", "other", "alice").as_deref(),
            Some("fallback")
        );
        let literal = "h:5432:\\*:u:p\n";
        assert_eq!(password_from_file(literal, "h", "5432", "db", "u"), None);
        assert_eq!(
            password_from_file(literal, "h", "5432", "*", "u").as_deref(),
            Some("p")
        );
    }

    #[test]
    fn verification_follows_sslmode() {
        let directory = tempfile::tempdir().unwrap();
        let missing = directory.path().join("missing.crt");
        let info = Conninfo::parse(&format!(
            "host=h sslmode=verify-ca sslrootcert='{}' sslcert='{}'",
            missing.display(),
            missing.display()
        ))
        .unwrap();
        let error = tls_settings(&info).err().unwrap().to_string();
        assert!(error.starts_with("root certificate file"), "{error}");
        let info = Conninfo::parse(&format!(
            "host=h sslmode=require sslrootcert='{}' sslcert='{}'",
            missing.display(),
            missing.display()
        ))
        .unwrap();
        assert_eq!(tls_settings(&info).unwrap().0, Mode::Require);
        let info = Conninfo::parse("host=h sslmode=prefer sslrootcert=system").unwrap();
        assert!(tls_settings(&info).is_err());
        assert!(Mode::parse("verify").is_err());
    }
}
