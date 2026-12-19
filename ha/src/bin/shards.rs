use clap::Parser;
use rivet_ha::{
    cli,
    session::Listener,
    shards::{Options, Service, Shards},
};
use std::{net::SocketAddr, sync::Arc};

const PROGRAM: &str = "rivet-shards";

#[derive(Parser, Debug)]
#[command(
    name = PROGRAM,
    version,
    about = "Run one Redis Cluster endpoint with a dedicated RIVET worker and local shard volume.",
    infer_long_args = true,
    args_override_self = true
)]
struct Args {
    #[command(flatten)]
    options: Options,
}

fn fatal(error: impl std::fmt::Display) -> ! {
    cli::fatal(PROGRAM, error)
}

#[tokio::main]
async fn main() {
    let Args { options } = Args::parse();
    let host = options
        .check()
        .unwrap_or_else(|message| cli::usage_error::<Args>(message));
    let node = Arc::new(Shards::open(&options).unwrap_or_else(|error| fatal(error)));
    let port = options.listen_port(node.members[node.member].port);
    let listener = Listener::bind(SocketAddr::new(host, port), None)
        .await
        .unwrap_or_else(|error| fatal(error));
    let password =
        cli::read_password(options.password_file.as_deref()).unwrap_or_else(|error| fatal(error));
    let admin = match options.admin_password_file.as_deref() {
        Some(path) => Some(cli::read_secret(path).unwrap_or_else(|error| fatal(error))),
        None => password.clone(),
    };
    if password.as_deref() == Some(b"") || admin.as_deref() == Some(b"") {
        cli::usage_error::<Args>("empty listener password");
    }
    let listener = match options.tls_cert.as_deref().zip(options.tls_key.as_deref()) {
        Some((cert, key)) => listener
            .secure(rivet_wire::tls::acceptor(cert, key).unwrap_or_else(|error| fatal(error))),
        None => listener,
    };
    let maintenance = tokio::spawn(node.clone().maintain());
    let service = Arc::new(Service::new(node, password, admin));
    tokio::select! {
        () = listener.serve(service) => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    maintenance.abort();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_command_line() {
        let args = Args::try_parse_from([
            PROGRAM,
            "--members",
            "m.json",
            "--node",
            "0",
            "--volume",
            "v.sqlite",
            "--etcd",
            "http://127.0.0.1:2379",
            "--group",
            "g",
            "--worker-password-file",
            "w",
            "--admin-pass",
            "a",
        ])
        .unwrap();
        assert!(args.options.check().is_ok());
        assert_eq!(
            args.options.admin_password_file.as_deref(),
            Some(std::path::Path::new("a"))
        );
        assert!(Args::try_parse_from([PROGRAM, "--node", "0"]).is_err());
    }
}
