mod binary;
mod meta;
mod number;
mod options;
mod server;
mod session;
mod store;
mod text;
mod wire;

use options::{Exit, Options, PROGRAM};
use rivet_wire::{read_secret, tls, upstream::Upstream};
use server::{Settings, Shared};
use std::{env, io, path::Path, process::ExitCode, sync::Arc};
use tokio::sync::Semaphore;

fn credentials() -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
    let Some(path) = env::var_os("RIVET_MEMCACHED_PASSWORD_FILE").filter(|path| !path.is_empty())
    else {
        return Ok(None);
    };
    let user = match env::var("RIVET_MEMCACHED_USER") {
        Ok(user) => user,
        Err(env::VarError::NotPresent) => "default".into(),
        Err(env::VarError::NotUnicode(_)) => {
            return Err(io::Error::other(
                "RIVET_MEMCACHED_USER is not valid Unicode",
            ));
        }
    };
    let path = Path::new(&path);
    let password = read_secret(path).map_err(|error| within(path, error))?;
    Ok(Some((user.into_bytes(), password)))
}

fn within(path: &Path, error: io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

fn settings(options: &Options) -> io::Result<Settings> {
    let tls = match (&options.cert, &options.key) {
        (Some(cert), Some(key)) if !cert.is_empty() => Some(
            tls::acceptor(Path::new(cert), Path::new(key))
                .map_err(|error| io::Error::new(error.kind(), format!("{cert}, {key}: {error}")))?,
        ),
        _ => None,
    };
    let max_connections = usize::try_from(options.max_connections)
        .unwrap_or(usize::MAX)
        .min(Semaphore::MAX_PERMITS);
    Ok(Settings {
        upstream: Upstream::from_env()?,
        database: options.database,
        auth: credentials()?,
        tls,
        max_connections,
    })
}

async fn run(options: Options, settings: Settings) -> io::Result<()> {
    let port = u16::try_from(options.port)
        .map_err(|_| io::Error::other("bind(): port must be 0-65535."))?;
    let address = server::resolve(&options.host, port).await?;
    let listener = server::listen(address)?;
    server::serve(listener, Arc::new(Shared::new(settings))).await;
    Ok(())
}

fn main() -> ExitCode {
    let options = match options::parse(env::args_os().skip(1)) {
        Ok(options) => options,
        Err(Exit::Help(text)) => {
            print!("{text}");
            return ExitCode::SUCCESS;
        }
        Err(Exit::Usage(text)) => {
            eprint!("{text}");
            return ExitCode::from(2);
        }
    };
    let outcome = settings(&options).and_then(|settings| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(run(options, settings))
    });
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{PROGRAM}: {error}");
            ExitCode::FAILURE
        }
    }
}
