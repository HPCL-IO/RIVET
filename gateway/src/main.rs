mod backend;
mod decode;
mod failure;
mod grpc;
mod http;
mod input;
mod listen;
mod openapi;
mod route;
mod telemetry;
mod validation;
mod values;

use backend::Backend;
use clap::{CommandFactory, Parser, error::ErrorKind};
use rivet_wire::upstream::Upstream;
use std::{
    io,
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, atomic::AtomicUsize},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Parser)]
#[command(
    name = "rivet-gateway",
    about = "Serve HTTP, WebSocket and gRPC clients against the RIVET native listener."
)]
struct Options {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    #[arg(long, default_value_t = 8080)]
    port: u16,
    #[arg(long, value_name = "HOST:PORT")]
    grpc: Option<String>,
    #[arg(long)]
    cert: Option<PathBuf>,
    #[arg(long)]
    key: Option<PathBuf>,
}

struct Tls {
    cert: PathBuf,
    key: PathBuf,
}

fn supplied(path: Option<PathBuf>) -> Option<PathBuf> {
    path.filter(|path| !path.as_os_str().is_empty())
}

async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn serve(options: Options, tls: Option<Tls>) -> io::Result<()> {
    let upstream = Upstream::from_env()?;
    let backend = Arc::new(Backend::new(upstream));
    let (stop, shutdown) = watch::channel(false);
    let paths = tls
        .as_ref()
        .map(|tls| (tls.cert.as_path(), tls.key.as_path()));
    let grpc = match &options.grpc {
        Some(address) => Some((address.clone(), grpc::bind(address, paths).await?)),
        None => None,
    };
    let acceptor = match &tls {
        Some(tls) => Some(rivet_wire::tls::acceptor(&tls.cert, &tls.key)?),
        None => None,
    };
    let listeners = listen::bind_all(&options.host, options.port).await?;
    let scheme = if tls.is_some() { "https" } else { "http" };
    for address in listen::local_addresses(&listeners) {
        eprintln!("rivet-gateway serving HTTP on {scheme}://{address}");
    }
    let grpc_task = grpc.map(|(address, listener)| {
        for local in listen::local_addresses(&listener.listeners) {
            eprintln!("rivet-gateway serving gRPC on {local} ({address})");
        }
        tokio::spawn(grpc::serve(listener, backend.clone(), shutdown.clone()))
    });
    let connections = Arc::new(AtomicUsize::new(0));
    let gateway = http::Gateway::new(
        backend,
        connections.clone(),
        shutdown.clone(),
        acceptor.is_some(),
    );
    let http_task = tokio::spawn(listen::serve_http(
        listeners,
        acceptor,
        gateway,
        connections,
        shutdown,
    ));
    stop_signal().await;
    let _ = stop.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), http_task).await;
    if let Some(task) = grpc_task
        && let Ok(Ok(Err(error))) = tokio::time::timeout(Duration::from_secs(10), task).await
    {
        return Err(io::Error::other(error));
    }
    Ok(())
}

fn main() -> ExitCode {
    let mut options = Options::parse();
    let cert = supplied(options.cert.take());
    let key = supplied(options.key.take());
    let tls = match (cert, key) {
        (Some(cert), Some(key)) => Some(Tls { cert, key }),
        (None, None) => None,
        _ => Options::command()
            .error(
                ErrorKind::ArgumentConflict,
                "--cert and --key must be supplied together",
            )
            .exit(),
    };
    let provider = match telemetry::setup() {
        Ok(provider) => provider,
        Err(error) => {
            eprintln!("rivet-gateway: {error}");
            return ExitCode::FAILURE;
        }
    };
    let outcome = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .and_then(|runtime| {
            let outcome = runtime.block_on(serve(options, tls));
            runtime.shutdown_timeout(Duration::from_secs(1));
            outcome
        });
    if let Some(provider) = provider {
        let _ = provider.shutdown();
    }
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rivet-gateway: {error}");
            ExitCode::FAILURE
        }
    }
}
