use rivet_kv::{
    client::NativeClient,
    protocol::{Op, Reply},
    tls::Identity,
};
use std::{
    env,
    io::{self, Read, Write},
    path::PathBuf,
    time::Duration,
};
fn main() -> io::Result<()> {
    let mut args = env::args().skip(1).peekable();
    let mut addr = "127.0.0.1:6380".to_string();
    let (mut ca, mut cert, mut key, mut name) = (None, None, None, None);
    while args
        .peek()
        .is_some_and(|a| a.starts_with("--") && a != "--help")
    {
        let opt = args.next().unwrap();
        let value = args
            .next()
            .ok_or_else(|| io::Error::other(format!("missing value for {opt}")))?;
        match opt.as_str() {
            "--addr" => addr = value,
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
            "rivet-cli [--addr HOST:PORT] [--tls-ca ROOTS.pem] [--tls-name HOST] [--tls-cert CERT.pem --tls-key KEY.pem] COMMAND [ARG ...]\nUses native RVT/1. Set RIVET_PASSWORD to authenticate."
        );
        return Ok(());
    }
    let op = Op::parse(command.unwrap().as_bytes());
    let args: Vec<_> = args.collect();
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
