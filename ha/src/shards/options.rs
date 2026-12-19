use crate::{cli, etcd::EtcdArgs, worker::WorkerArgs};
use clap::Args;
use std::{net::IpAddr, path::PathBuf};

#[derive(Args, Clone, Debug)]
pub struct Options {
    #[arg(long)]
    pub members: PathBuf,
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub volume: PathBuf,
    #[arg(long)]
    pub storage_key_file: Option<PathBuf>,
    #[command(flatten)]
    pub etcd: EtcdArgs,
    #[command(flatten)]
    pub worker: WorkerArgs,
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,
    #[arg(long)]
    pub port: Option<u16>,
    #[arg(long)]
    pub password_file: Option<PathBuf>,
    #[arg(long)]
    pub admin_password_file: Option<PathBuf>,
    #[arg(long, default_value_t = 15.0, allow_negative_numbers = true)]
    pub move_timeout: f64,
    #[arg(long)]
    pub peer_ca: Option<PathBuf>,
    #[arg(long)]
    pub tls_cert: Option<PathBuf>,
    #[arg(long)]
    pub tls_key: Option<PathBuf>,
}

impl Options {
    pub fn check(&self) -> Result<IpAddr, &'static str> {
        if !self.etcd.valid() || cli::positive_seconds(self.move_timeout).is_none() {
            return Err("invalid group or timeout");
        }
        let host = cli::listener_host(&self.host).ok_or("invalid listener address")?;
        if !host.is_loopback()
            && (self.password_file.is_none() || self.admin_password_file.is_none())
        {
            return Err("a public listener requires data and administrator passwords");
        }
        if !cli::paired(&self.tls_cert, &self.tls_key) || !self.etcd.paired() {
            return Err("certificate and key must be provided together");
        }
        Ok(host)
    }

    pub fn listen_port(&self, advertised: u16) -> u16 {
        self.port.filter(|port| *port != 0).unwrap_or(advertised)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    #[command(infer_long_args = true, args_override_self = true)]
    struct Harness {
        #[command(flatten)]
        options: Options,
    }

    const BASE: [&str; 13] = [
        "rivet-shards",
        "--members",
        "m.json",
        "--node",
        "0",
        "--volume",
        "v.sqlite",
        "--etcd",
        "http://127.0.0.1:2379",
        "--group",
        "orders",
        "--worker-password-file",
        "w",
    ];

    fn parse(extra: &[&str]) -> Options {
        Harness::try_parse_from([BASE.as_slice(), extra].concat())
            .unwrap()
            .options
    }

    fn check(extra: &[&str]) -> Result<IpAddr, &'static str> {
        parse(extra).check()
    }

    #[test]
    fn parses_flags_like_argparse() {
        let options = parse(&[]);
        assert_eq!(options.host, "127.0.0.1");
        assert_eq!(options.port, None);
        assert_eq!(options.move_timeout, 15.0);
        assert_eq!(options.etcd.etcd_timeout, 2.0);
        assert_eq!(options.worker.worker_port, 6380);
        assert_eq!(options.listen_port(7001), 7001);
        let options = parse(&[
            "--port",
            "7100",
            "--move-t",
            "1",
            "--etcd",
            "http://b:2379",
            "--node",
            "east",
            "--storage-key-file",
            "k",
            "--peer-ca",
            "ca.pem",
        ]);
        assert_eq!(options.listen_port(7001), 7100);
        assert_eq!(options.move_timeout, 1.0);
        assert_eq!(options.node, "east");
        assert_eq!(
            options.etcd.etcd,
            ["http://127.0.0.1:2379", "http://b:2379"]
        );
        assert_eq!(parse(&["--port", "0"]).listen_port(7001), 7001);
        for missing in [
            "--members",
            "--node",
            "--volume",
            "--etcd",
            "--group",
            "--worker-password-file",
        ] {
            let position = BASE.iter().position(|flag| *flag == missing).unwrap();
            let mut argv = BASE.to_vec();
            argv.drain(position..position + 2);
            assert!(Harness::try_parse_from(argv).is_err(), "{missing}");
        }
    }

    #[test]
    fn validates_like_the_python_service() {
        assert!(check(&[]).is_ok_and(|host| host.is_loopback()));
        assert_eq!(check(&["--group", "a/b"]), Err("invalid group or timeout"));
        assert_eq!(
            check(&["--move-timeout", "0"]),
            Err("invalid group or timeout")
        );
        assert_eq!(
            check(&["--move-timeout", "-1"]),
            Err("invalid group or timeout")
        );
        assert_eq!(
            check(&["--etcd-timeout", "-1"]),
            Err("invalid group or timeout")
        );
        assert_eq!(
            check(&["--host", "0.0.0.0", "--password-file", "p"]),
            Err("a public listener requires data and administrator passwords")
        );
        assert_eq!(
            check(&["--host", "0.0.0.0", "--admin-password-file", "a"]),
            Err("a public listener requires data and administrator passwords")
        );
        assert!(
            check(&[
                "--host",
                "0.0.0.0",
                "--password-file",
                "p",
                "--admin-password-file",
                "a"
            ])
            .is_ok()
        );
        assert_eq!(
            check(&["--host", "localhost"]),
            Err("invalid listener address")
        );
        assert_eq!(
            check(&["--tls-cert", "c"]),
            Err("certificate and key must be provided together")
        );
        assert_eq!(
            check(&["--etcd-cert", "c"]),
            Err("certificate and key must be provided together")
        );
        assert!(check(&["--tls-cert", "c", "--tls-key", "k"]).is_ok());
    }
}
