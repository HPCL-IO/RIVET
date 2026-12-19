mod protocol;
#[cfg(unix)]
mod supervisor;

use clap::{CommandFactory, Parser, Subcommand, error::ErrorKind};
use std::{path::PathBuf, process::ExitCode};

#[derive(Parser)]
#[command(
    name = "rivet-upgrade",
    version,
    about = "Run RIVET with inherited Unix listeners and replace the serving executable."
)]
struct Cli {
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
#[cfg_attr(not(unix), allow(dead_code))]
enum Action {
    Serve {
        #[arg(long)]
        control: PathBuf,
        #[arg(long)]
        binary: PathBuf,
        #[arg(long, default_value_t = 1000, allow_negative_numbers = true)]
        drain_ms: i64,
    },
    Replace {
        #[arg(long)]
        control: PathBuf,
        #[arg(long)]
        binary: PathBuf,
    },
    Status {
        #[arg(long)]
        control: PathBuf,
    },
}

#[cfg(unix)]
fn execute(action: Action) -> ExitCode {
    let outcome = match action {
        Action::Serve {
            control,
            binary,
            drain_ms,
        } => supervisor::supervise(
            &binary,
            &supervisor::resolve(&control),
            drain_ms.unsigned_abs(),
        )
        .map(|()| true),
        Action::Replace { control, binary } => {
            supervisor::request("replace", &control, Some(&binary))
        }
        Action::Status { control } => supervisor::request("status", &control, None),
    };
    match outcome {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("rivet-upgrade: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn execute(_: Action) -> ExitCode {
    eprintln!(
        "rivet-upgrade: Unix descriptor inheritance is required; the upgrade supervisor runs only on Unix platforms"
    );
    ExitCode::FAILURE
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if let Action::Serve { drain_ms, .. } = &cli.action
        && !(1..=60_000).contains(drain_ms)
    {
        Cli::command()
            .error(
                ErrorKind::ValueValidation,
                "--drain-ms must be between 1 and 60000",
            )
            .exit();
    }
    execute(cli.action)
}
