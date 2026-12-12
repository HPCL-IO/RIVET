#[path = "cli/v2.rs"]
mod v2;

use rivet_kv::{
    client::NativeClient,
    protocol::{Op, Reply},
    tls::Identity,
};
use std::{
    env,
    io::{self, Read, Write},
    net::TcpStream,
    path::PathBuf,
    time::Duration,
};
fn main() -> io::Result<()> {
    let mut args = env::args().skip(1).peekable();
    let mut v2 = false;
    let mut options = v2::Options::default();
    let mut addr = "127.0.0.1:6380".to_string();
    let (mut ca, mut cert, mut key, mut name) = (None, None, None, None);
    while args
        .peek()
        .is_some_and(|a| a.starts_with("--") && a != "--help")
    {
        let opt = args.next().unwrap();
        if opt == "--rvt2" {
            v2 = true;
            continue;
        }
        if opt == "--cluster" {
            options.cluster = true;
            continue;
        }
        if opt == "--stdin" {
            options.stdin = true;
            continue;
        }
        let value = args
            .next()
            .ok_or_else(|| io::Error::other(format!("missing value for {opt}")))?;
        match opt.as_str() {
            "--addr" => addr = value,
            "--db" => options.database = Some(value.parse().map_err(io::Error::other)?),
            "--epoch" => options.epoch = Some(v2::decode_epoch(&value)?),
            "--if-rev" => options.expected = Some(value.parse().map_err(io::Error::other)?),
            "--tls-ca" => ca = Some(PathBuf::from(value)),
            "--tls-cert" => cert = Some(PathBuf::from(value)),
            "--tls-key" => key = Some(PathBuf::from(value)),
            "--tls-name" => name = Some(value),
            _ => return Err(io::Error::other(format!("unknown option {opt}"))),
        }
    }
    let command = args.next();
    if command.as_deref() == Some("--help") || command.is_none() {
        println!(
            "rivet-cli [--addr HOST:PORT] [--tls-ca ROOTS.pem] [--tls-name HOST] [--tls-cert CERT.pem --tls-key KEY.pem] COMMAND [ARG ...]\nUses native RVT/1 by default. Set RIVET_PASSWORD to authenticate.\nRVT/2: --rvt2 [--db N | --cluster] [--epoch HEX] [--if-rev N] [--stdin] EPOCH|GET|REV|PUT|DELETE|ADD|DOT [ARG ...]. See NATIVE.md."
        );
        return Ok(());
    }
    if !v2 && options != v2::Options::default() {
        return Err(io::Error::other(
            "--db, --cluster, --epoch, --if-rev and --stdin require --rvt2",
        ));
    }
    let command = command.unwrap();
    let args: Vec<_> = args.collect();
    let action = v2.then(|| options.action(&command, &args)).transpose()?;
    let op = Op::parse(command.as_bytes());
    let bytes: Vec<_> = args.iter().map(String::as_bytes).collect();
    let timeout = Some(Duration::from_secs(5));
    if let Some(ca) = ca {
        let identity = match (cert, key) {
            (Some(certificate), Some(private_key)) => Some(Identity {
                certificate,
                private_key,
            }),
            (None, None) => None,
            _ => return Err(io::Error::other("mTLS requires --tls-cert and --tls-key")),
        };
        let host = addr
            .rsplit_once(':')
            .map(|(h, _)| h.trim_matches(['[', ']']))
            .ok_or_else(|| io::Error::other("expected HOST:PORT"))?;
        if let Some(action) = action {
            let stream = rivet_kv::client::tls_stream(
                addr.as_str(),
                name.as_deref().unwrap_or(host),
                &ca,
                identity.as_ref(),
            )?;
            return v2::run(stream, action);
        }
        let c = NativeClient::connect_tls(
            addr.as_str(),
            name.as_deref().unwrap_or(host),
            &ca,
            identity.as_ref(),
        )?;
        c.set_timeout(timeout)?;
        run(c, op, &bytes)
    } else {
        if cert.is_some() || key.is_some() || name.is_some() {
            return Err(io::Error::other("TLS requires --tls-ca"));
        }
        if let Some(action) = action {
            let stream = TcpStream::connect(addr)?;
            stream.set_nodelay(true)?;
            stream.set_read_timeout(timeout)?;
            stream.set_write_timeout(timeout)?;
            return v2::run(stream, action);
        }
        let c = NativeClient::connect(addr)?;
        c.set_timeout(timeout)?;
        run(c, op, &bytes)
    }
}

fn run<S: Read + Write>(mut c: NativeClient<S>, op: Op, bytes: &[&[u8]]) -> io::Result<()> {
    if let Ok(p) = env::var("RIVET_PASSWORD")
        && let Reply::Error(e) = c.call(Op::Auth, &[p.as_bytes()])?
    {
        return Err(io::Error::other(e));
    }
    match c.call(op, bytes)? {
        Reply::Status(s) => println!("{s}"),
        Reply::Bulk(b) => {
            use std::io::Write;
            io::stdout().write_all(&b)?;
            println!();
        }
        Reply::Int(n) => println!("{n}"),
        Reply::Error(e) => return Err(io::Error::other(e)),
        r => println!("{r:?}"),
    }
    Ok(())
}
