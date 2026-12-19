mod cluster;
mod manifests;
mod reconciler;

use std::io::IsTerminal;
use std::process::ExitCode;
use std::time::Duration;

use kube::{Client, Config};
use tracing::error;
use tracing_subscriber::EnvFilter;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    match clients().await {
        Ok((watch_client, request_client)) => {
            reconciler::run(watch_client, request_client).await;
            ExitCode::SUCCESS
        }
        Err(failure) => {
            error!("Kubernetes API: {failure}");
            ExitCode::FAILURE
        }
    }
}

async fn clients() -> Result<(Client, Client), kube::Error> {
    let config = Config::infer().await.map_err(kube::Error::InferConfig)?;
    let mut request_config = config.clone();
    request_config.connect_timeout = Some(REQUEST_TIMEOUT);
    request_config.read_timeout = Some(REQUEST_TIMEOUT);
    request_config.write_timeout = Some(REQUEST_TIMEOUT);
    Ok((Client::try_from(config)?, Client::try_from(request_config)?))
}
