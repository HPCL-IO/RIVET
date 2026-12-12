use rivet_kv::{
    server::{Config, ServerTls, encrypt_snapshot, recover_with_key, serve_ready},
    tls::Identity,
};
use std::{env, io, path::PathBuf, time::Duration};

fn password(variable: &str, file: &str) -> io::Result<Option<bytes::Bytes>> {
    if let Some(path) = env::var_os(file) {
        let mut bytes = std::fs::read(path)?;
        while matches!(bytes.last(), Some(b'\n' | b'\r')) {
            bytes.pop();
        }
        Ok(Some(bytes.into()))
    } else {
        Ok(env::var(variable).ok().map(Into::into))
    }
}

fn config() -> io::Result<Config> {
    let mut c = Config {
        enable_shutdown: match env::var("RIVET_ENABLE_SHUTDOWN").as_deref() {
            Ok("1") => true,
            Ok("0") | Err(env::VarError::NotPresent) => false,
            _ => return Err(io::Error::other("RIVET_ENABLE_SHUTDOWN must be 0 or 1")),
        },
        enable_debug: match env::var("RIVET_ENABLE_DEBUG").as_deref() {
            Ok("1") => true,
            Ok("0") | Err(env::VarError::NotPresent) => false,
            _ => return Err(io::Error::other("RIVET_ENABLE_DEBUG must be 0 or 1")),
        },
        ..Config::default()
    };
    if let Ok(value) = env::var("RIVET_NETWORK_BACKEND") {
        c.uring_network = match value.as_str() {
            "tokio" => false,
            "io_uring" => true,
            _ => {
                return Err(io::Error::other(
                    "RIVET_NETWORK_BACKEND must be tokio or io_uring",
                ));
            }
        };
    }
    macro_rules! number {
        ($n:literal,$dst:expr) => {
            if let Ok(value) = env::var($n) {
                $dst = value
                    .parse()
                    .map_err(|_| io::Error::other(concat!("invalid ", $n)))?;
            }
        };
    }
    c.observability.metrics_bind = env::var("RIVET_METRICS_BIND")
        .ok()
        .map(|addr| addr.parse())
        .transpose()
        .map_err(io::Error::other)?;
    c.observability.traces_endpoint =
        env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
            .ok()
            .or_else(|| {
                env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
                    .ok()
                    .map(|base| format!("{}/v1/traces", base.trim_end_matches('/')))
            });
    c.observability.trace_every = env::var("RIVET_TRACE_EVERY")
        .ok()
        .map(|value| value.parse())
        .transpose()
        .map_err(io::Error::other)?;
    c.resp_enabled = match env::var("RIVET_RESP").as_deref() {
        Ok("on") | Err(env::VarError::NotPresent) => true,
        Ok("off") => false,
        _ => return Err(io::Error::other("RIVET_RESP expects on or off")),
    };
    if c.resp_enabled {
        number!("RIVET_REDIS_BIND", c.redis_bind);
    }
    c.tier_directory = env::var_os("RIVET_TIER_DIRECTORY").map(PathBuf::from);
    number!("RIVET_TIER_MIN_BYTES", c.tier_min_bytes);
    number!("RIVET_TIER_HOT_BYTES", c.tier_hot_bytes);
    number!("RIVET_NATIVE_BIND", c.native_bind);
    number!("RIVET_MAX_CLIENTS", c.max_clients);
    number!("RIVET_RING_CAPACITY", c.ring_capacity);
    let mut poll_us = 0u64;
    number!("RIVET_NETWORK_POLL_US", poll_us);
    c.network_poll = Duration::from_micros(poll_us);
    let mut seconds = c.snapshot_interval.as_secs();
    number!("RIVET_SNAPSHOT_SECONDS", seconds);
    c.snapshot_interval = Duration::from_secs(seconds);
    c.snapshot = env::var_os("RIVET_SNAPSHOT").map(PathBuf::from);
    c.config_file = env::var_os("RIVET_CONFIG").map(PathBuf::from);
    if let Ok(list) = env::var("RIVET_MIGRATE_TARGETS") {
        for item in list
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
        {
            let target = item.parse::<std::net::SocketAddr>().map_err(|_| {
                io::Error::other("RIVET_MIGRATE_TARGETS expects comma-separated IP:port endpoints")
            })?;
            if target.port() == 0 || target.ip().is_unspecified() || target.ip().is_multicast() {
                return Err(io::Error::other("invalid RIVET_MIGRATE_TARGETS endpoint"));
            }
            c.migrate_targets.push(target);
        }
    }
    c.journal = env::var_os("RIVET_JOURNAL").map(PathBuf::from);
    c.storage_key_file = env::var_os("RIVET_STORAGE_KEY_FILE").map(PathBuf::from);
    if let Ok(value) = env::var("RIVET_FSYNC") {
        c.journal_fsync = value.parse()?;
    }
    c.tenants_file = env::var_os("RIVET_TENANTS_FILE").map(PathBuf::from);
    c.acl_file = env::var_os("RIVET_ACL_FILE").map(PathBuf::from);
    c.native_access_file = env::var_os("RIVET_NATIVE_ACCESS_FILE").map(PathBuf::from);
    c.audit_log = env::var_os("RIVET_AUDIT_LOG").map(PathBuf::from);
    c.password = password("RIVET_PASSWORD", "RIVET_PASSWORD_FILE")?;
    c.replica.password = password("RIVET_REPL_PASSWORD", "RIVET_REPL_PASSWORD_FILE")?;
    c.replica.username = env::var("RIVET_REPL_USER").ok().map(Into::into);
    c.replica.tls_ca = env::var_os("RIVET_REPL_TLS_CA").map(Into::into);
    c.replica.tls_name = env::var("RIVET_REPL_TLS_NAME").ok();
    c.replica.identity = match (
        env::var_os("RIVET_REPL_TLS_CERT"),
        env::var_os("RIVET_REPL_TLS_KEY"),
    ) {
        (Some(certificate), Some(private_key)) => Some(Identity {
            certificate: certificate.into(),
            private_key: private_key.into(),
        }),
        (None, None) => None,
        _ => {
            return Err(io::Error::other(
                "replication TLS requires both certificate and private key",
            ));
        }
    };
    if let Ok(address) = env::var("RIVET_REPLICAOF") {
        let (host, port) = address
            .rsplit_once(':')
            .ok_or_else(|| io::Error::other("expected RIVET_REPLICAOF=host:port"))?;
        c.replica.primary = Some((
            host.trim_matches(['[', ']']).to_owned(),
            port.parse().map_err(io::Error::other)?,
        ));
    }
    c.validate()?;
    Ok(c)
}
#[cfg(windows)]
#[path = "service/windows.rs"]
mod windows;
fn main() -> io::Result<()> {
    #[cfg(windows)]
    if env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--windows-service")) {
        let mut args = env::args_os().skip(2);
        let name = args.next().unwrap_or_else(|| "Rivet".into());
        if args.next().is_some() {
            return Err(io::Error::other("expected --windows-service [name]"));
        }
        return windows::dispatch(&name);
    }
    runtime()?.block_on(console())
}

fn runtime() -> io::Result<tokio::runtime::Runtime> {
    let single = match env::var_os("TOKIO_WORKER_THREADS") {
        Some(workers) => workers.to_str().and_then(|n| n.parse::<usize>().ok()) == Some(1),
        None => std::thread::available_parallelism().is_ok_and(|n| n.get() == 1),
    };
    let mut builder = if single {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    builder.enable_all().build()
}

async fn console() -> io::Result<()> {
    match env::args().nth(1).as_deref() {
        Some("--handoff-version") => {
            println!("2");
            return Ok(());
        }
        Some("--encrypt-snapshot") => {
            let args: Vec<_> = env::args_os().skip(2).collect();
            let [source, output] = &args[..] else {
                return Err(io::Error::other(
                    "expected --encrypt-snapshot <snapshot> <new-encrypted-snapshot>",
                ));
            };
            let key = env::var_os("RIVET_STORAGE_KEY_FILE")
                .ok_or_else(|| io::Error::other("set RIVET_STORAGE_KEY_FILE"))?;
            return encrypt_snapshot(source.as_ref(), output.as_ref(), key.as_ref());
        }
        Some(command @ ("--import-rdb" | "--export-rdb")) => {
            let args: Vec<_> = env::args_os().skip(2).collect();
            let [source, output] = &args[..] else {
                return Err(io::Error::other(
                    "expected a source file and a new output file",
                ));
            };
            let convert = if command == "--import-rdb" {
                rivet_kv::server::import_rdb
            } else {
                rivet_kv::server::export_rdb
            };
            return convert(
                source.as_ref(),
                output.as_ref(),
                Config {
                    storage_key_file: env::var_os("RIVET_STORAGE_KEY_FILE").map(PathBuf::from),
                    ..Config::default()
                },
            );
        }
        Some("--recover-journal") => {
            let args: Vec<_> = env::args_os().skip(2).collect();
            let [source, revision, output] = &args[..] else {
                return Err(io::Error::other(
                    "expected --recover-journal <journal> <revision> <new-snapshot>",
                ));
            };
            let revision = revision
                .to_str()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::other("invalid journal revision"))?;
            let key = env::var_os("RIVET_STORAGE_KEY_FILE").map(PathBuf::from);
            return recover_with_key(source.as_ref(), revision, output.as_ref(), key.as_deref());
        }
        Some("--version") => {
            println!("rivet-server {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Some("--help") => {
            println!(
                "RIVET_TIER_DIRECTORY=<SSD directory> RIVET_TIER_MIN_BYTES=262144 RIVET_TIER_HOT_BYTES=16777216"
            );
            #[cfg(windows)]
            println!("rivet-server --windows-service [service-name]");
            println!(
                "rivet-server --import-rdb <source.rdb> <new.rvt>\nrivet-server --export-rdb <source.rvt> <new.rdb>"
            );
            println!(
                "rivet-server\nRIVET_RESP=on|off\nRIVET_REDIS_COMPAT=8.0 (optional)\nRIVET_REDIS_BIND=127.0.0.1:6379\nRIVET_NATIVE_BIND=127.0.0.1:6380\nRIVET_PASSWORD or RIVET_PASSWORD_FILE\nRIVET_ACL_FILE=<user-rules-file> RIVET_AUDIT_LOG=<jsonl-file>\nRIVET_TENANTS_FILE=<tenant-manifest.json>\nRIVET_SNAPSHOT=<file> RIVET_SNAPSHOT_SECONDS=60\nRIVET_JOURNAL=<file> RIVET_FSYNC=always|everysec|no\nRIVET_STORAGE_KEY_FILE=<32-byte-key-file>\nRIVET_RING_CAPACITY=4096 RIVET_MAX_CLIENTS=4096\nrivet-server --recover-journal <journal> <revision> <new-snapshot>\nrivet-server --encrypt-snapshot <snapshot> <new-encrypted-snapshot>\nRIVET_CONFIG=<runtime-settings-file>\nTLS: RIVET_TLS_CERT=<chain.pem> RIVET_TLS_KEY=<key.pem> [RIVET_TLS_CLIENT_CA=<roots.pem>]"
            );
            return Ok(());
        }
        Some(_) => return Err(io::Error::other("unknown option; use --help")),
        None => {}
    }
    let shutdown = async {
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    };
    run_server(shutdown, || Ok(())).await
}

async fn run_server(
    shutdown: impl Future<Output = ()>,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let path = |name| env::var_os(name).map(PathBuf::from);
    let tls = match (
        path("RIVET_TLS_CERT"),
        path("RIVET_TLS_KEY"),
        path("RIVET_TLS_CLIENT_CA"),
    ) {
        (None, None, None) => None,
        (Some(certificate), Some(private_key), client_ca) => {
            let tls = ServerTls {
                identity: Identity {
                    certificate,
                    private_key,
                },
                client_ca,
            };
            Some(tls)
        }
        _ => {
            return Err(io::Error::other(
                "TLS requires both RIVET_TLS_CERT and RIVET_TLS_KEY",
            ));
        }
    };
    let cfg = config()?;
    if let Some(file) = path("RIVET_CLUSTER_CONFIG") {
        return rivet_kv::server::serve_cluster_ready(cfg, tls, &file, shutdown, ready).await;
    }
    serve_ready(cfg, tls, shutdown, ready).await
}
