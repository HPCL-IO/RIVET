mod manifest;
mod operations;
mod repository;
mod source;

use clap::{Parser, Subcommand};
use repository::{Location, Repository, s3::S3};
use source::{DEFAULT_URL, RespSource};
use std::{path::PathBuf, process::ExitCode};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(
    name = "rivet-backup",
    version,
    about = "Push an incremental RIVET journal backup to S3 or restore a backup to a new journal."
)]
struct Cli {
    #[arg(long, help = "s3://bucket/optional-prefix")]
    repository: String,
    #[arg(long, help = "S3-compatible service URL")]
    endpoint: Option<String>,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    Push {
        #[arg(long, help = "previous manifest ID")]
        base: Option<String>,
    },
    Restore {
        manifest: String,
        output: PathBuf,
    },
}

async fn run(cli: Cli) -> Result<String, Error> {
    let location = Location::parse(&cli.repository)?;
    let store = S3::connect(&location.bucket, cli.endpoint.as_deref()).await;
    let repository = Repository::new(store, location.prefix);
    match cli.command {
        Action::Push { base } => {
            let url = std::env::var("RIVET_BACKUP_URL").unwrap_or_else(|_| DEFAULT_URL.into());
            let mut source = RespSource::connect(&url).await?;
            let pushed = operations::push(&repository, &mut source, base.as_deref()).await?;
            Ok(format!(
                "Manifest {} at revision {}, uploaded {} journal bytes",
                pushed.identifier, pushed.revision, pushed.sent
            ))
        }
        Action::Restore { manifest, output } => {
            let revision = operations::restore(&repository, &manifest, &output).await?;
            Ok(format!("Restored revision {revision}"))
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("rivet-backup: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(cli)) {
        Ok(line) => {
            println!("{line}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("rivet-backup: {error}");
            ExitCode::FAILURE
        }
    }
}
