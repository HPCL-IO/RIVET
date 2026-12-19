use bytes::Bytes;
use clap::Parser;
use rivet_ha::{
    Result, cli,
    etcd::EtcdArgs,
    quorum::Node,
    session::{Handler, Listener, Session},
    worker::WorkerArgs,
};
use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Arc,
};

const PROGRAM: &str = "rivet-quorum";

#[derive(Parser, Debug)]
#[command(
    name = PROGRAM,
    version,
    about = "Serve Redis data commands through a RIVET worker and an etcd Raft group.",
    infer_long_args = true,
    args_override_self = true
)]
struct Args {
    #[command(flatten)]
    etcd: EtcdArgs,
    #[command(flatten)]
    worker: WorkerArgs,
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    #[arg(long, default_value_t = 6379)]
    port: u16,
    #[arg(long)]
    password_file: Option<PathBuf>,
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    #[arg(long)]
    tls_key: Option<PathBuf>,
}

impl Args {
    fn check(&self) -> std::result::Result<IpAddr, &'static str> {
        if !self.etcd.valid() {
            return Err("invalid group or etcd timeout");
        }
        let host = cli::listener_host(&self.host).ok_or("invalid listener address")?;
        if !host.is_loopback() && self.password_file.is_none() {
            return Err("a public listener requires a password file");
        }
        if !cli::paired(&self.tls_cert, &self.tls_key) || !self.etcd.paired() {
            return Err("a certificate requires its private key");
        }
        Ok(host)
    }
}

struct Quorum {
    node: Node,
    password: Option<Vec<u8>>,
}

impl Handler for Quorum {
    type State = Session;

    fn open(&self) -> Session {
        Session::new(self.password.as_deref())
    }

    async fn command(&self, session: &mut Session, args: Vec<Bytes>) -> Result<Vec<u8>> {
        session
            .command(&self.node, self.password.as_deref(), &args)
            .await
    }
}

fn fatal(error: impl std::fmt::Display) -> ! {
    cli::fatal(PROGRAM, error)
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let host = args
        .check()
        .unwrap_or_else(|message| cli::usage_error::<Args>(message));
    let listener = Listener::bind(SocketAddr::new(host, args.port), None)
        .await
        .unwrap_or_else(|error| fatal(error));
    let node = Node::new(&args.etcd, &args.worker).unwrap_or_else(|error| fatal(error));
    let password =
        cli::read_password(args.password_file.as_deref()).unwrap_or_else(|error| fatal(error));
    if password.as_deref() == Some(b"") {
        cli::usage_error::<Args>("empty listener password");
    }
    let listener = match args.tls_cert.as_deref().zip(args.tls_key.as_deref()) {
        Some((cert, key)) => listener
            .secure(rivet_wire::tls::acceptor(cert, key).unwrap_or_else(|error| fatal(error))),
        None => listener,
    };
    let handler = Arc::new(Quorum { node, password });
    tokio::select! {
        () = listener.serve(handler) => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(extra: &[&str]) -> std::result::Result<IpAddr, &'static str> {
        let base = [
            "rivet-quorum",
            "--etcd",
            "http://127.0.0.1:2379",
            "--group",
            "orders",
            "--worker-password-file",
            "worker",
        ];
        Args::try_parse_from([base.as_slice(), extra].concat())
            .unwrap()
            .check()
    }

    #[test]
    fn validates_arguments_like_the_python_endpoint() {
        assert!(check(&[]).is_ok_and(|host| host.is_loopback()));
        assert_eq!(
            check(&["--group", "a/b"]),
            Err("invalid group or etcd timeout")
        );
        assert_eq!(
            check(&["--etcd-timeout", "0"]),
            Err("invalid group or etcd timeout")
        );
        assert_eq!(
            check(&["--etcd-timeout", "-2"]),
            Err("invalid group or etcd timeout")
        );
        assert_eq!(
            check(&["--host", "0.0.0.0"]),
            Err("a public listener requires a password file")
        );
        assert!(check(&["--host", "0.0.0.0", "--password-file", "pw"]).is_ok());
        assert_eq!(
            check(&["--host", "example"]),
            Err("invalid listener address")
        );
        assert_eq!(
            check(&["--tls-cert", "c.pem"]),
            Err("a certificate requires its private key")
        );
        assert_eq!(
            check(&["--etcd-key", "k.pem"]),
            Err("a certificate requires its private key")
        );
        assert!(
            check(&[
                "--tls-cert",
                "c",
                "--tls-key",
                "k",
                "--etcd-cert",
                "c",
                "--etcd-key",
                "k"
            ])
            .is_ok()
        );
    }

    #[test]
    fn parses_flags_like_argparse() {
        let args = Args::try_parse_from([
            "rivet-quorum",
            "--etcd=http://a:2379",
            "--etcd",
            "http://b:2379",
            "--group",
            "first",
            "--group",
            "g",
            "--worker-password-file",
            "w",
            "--etcd-ti",
            "1.5",
            "--worker-port",
            "16380",
        ])
        .unwrap();
        assert_eq!(args.etcd.etcd, ["http://a:2379", "http://b:2379"]);
        assert_eq!(args.etcd.group, "g");
        assert_eq!(args.etcd.etcd_timeout, 1.5);
        assert_eq!(args.worker.worker_port, 16380);
        assert_eq!(args.worker.worker_host, "127.0.0.1");
        assert_eq!((args.host.as_str(), args.port), ("127.0.0.1", 6379));
        assert!(
            Args::try_parse_from([
                "rivet-quorum",
                "--group",
                "g",
                "--worker-password-file",
                "w"
            ])
            .is_err()
        );
        assert!(Args::try_parse_from(["rivet-quorum", "--etcd", "x", "--group", "g"]).is_err());
        assert!(
            Args::try_parse_from([
                "rivet-quorum",
                "--etcd=x",
                "--group=g",
                "--worker-password-file=w",
                "--etcd-t=1",
            ])
            .is_err()
        );
    }
}
