mod address;
mod copy;
mod database;
mod error;
mod json;
mod module_dump;
mod record;
mod reply;
mod search;
mod stream;
mod token;

use clap::{CommandFactory, Parser, error::ErrorKind};
use database::Database;
use std::process::ExitCode;

const SOURCE_VARIABLE: &str = "RIVET_SOURCE_URL";
const TARGET_VARIABLE: &str = "RIVET_TARGET_URL";
const DATABASES: std::ops::Range<i64> = 0..16;

#[derive(Parser)]
#[command(
    name = "rivet-migrate",
    about = "Copy and verify a quiesced Redis logical database, preserving absolute expiration.",
    infer_long_args = true
)]
struct Options {
    #[arg(
        long,
        allow_negative_numbers = true,
        value_parser = parse_database,
        help = "logical database (0..15)"
    )]
    db: i64,
    #[arg(long, help = "copy only data keys")]
    skip_search_indexes: bool,
}

fn parse_database(text: &str) -> Result<i64, String> {
    reply::python_int(text.as_bytes()).ok_or_else(|| format!("invalid int value: '{text}'"))
}

fn usage_error(message: &str) -> ! {
    Options::command()
        .error(ErrorKind::ValueValidation, message)
        .exit()
}

fn endpoint(variable: &str) -> Result<address::Address, String> {
    let url = std::env::var(variable).unwrap_or_default();
    if url.is_empty() {
        usage_error(&format!(
            "set {variable} to a redis:// or rediss:// URL without a database suffix"
        ));
    }
    let address = address::parse(&url)?;
    if address.database != 0 {
        usage_error("choose the database using --db");
    }
    Ok(address)
}

async fn run(
    source: &address::Address,
    target: &address::Address,
    database: i64,
    include_indexes: bool,
) -> error::Result<u64> {
    let mut source = Database::connect(source, database).await?;
    let mut target = Database::connect(target, database).await?;
    copy::copy(&mut source, &mut target, include_indexes).await
}

fn main() -> ExitCode {
    let options = Options::parse();
    if !DATABASES.contains(&options.db) {
        usage_error("--db must be in 0..15");
    }
    let addresses =
        endpoint(SOURCE_VARIABLE).and_then(|source| Ok((source, endpoint(TARGET_VARIABLE)?)));
    let (source, target) = match addresses {
        Ok(addresses) => addresses,
        Err(message) => {
            eprintln!("rivet-migrate: {message}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("rivet-migrate: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(
        &source,
        &target,
        options.db,
        !options.skip_search_indexes,
    )) {
        Ok(count) => {
            println!("Copied {count} keys. Both directions verified.");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("rivet-migrate: {error}");
            ExitCode::FAILURE
        }
    }
}
