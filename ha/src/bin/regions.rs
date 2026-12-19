use clap::Parser;
use rivet_ha::regions::{Config, run};
use std::{path::PathBuf, process::ExitCode};

const PROGRAM: &str = "rivet-regions";

#[derive(Parser, Debug)]
#[command(
    name = PROGRAM,
    version,
    about = "Exchange active-active CRDT states over authenticated RVT/1 connections.",
    infer_long_args = true,
    args_override_self = true
)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    once: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let config = match Config::load(&args.config) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{PROGRAM}: {error}");
            return ExitCode::FAILURE;
        }
    };
    let outcome = tokio::select! {
        outcome = run(&config, args.once) => outcome,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{PROGRAM}: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_flags() {
        let args = Args::try_parse_from(["rivet-regions", "--config", "r.json", "--once"]).unwrap();
        assert_eq!(args.config, PathBuf::from("r.json"));
        assert!(args.once);
        let args = Args::try_parse_from(["rivet-regions", "--conf", "r.json"]).unwrap();
        assert!(!args.once);
        assert!(Args::try_parse_from(["rivet-regions"]).is_err());
    }
}
