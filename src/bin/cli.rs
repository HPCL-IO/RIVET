use rivet_kv::{
    client::NativeClient,
    protocol::{Op, Reply},
};
use std::{env, io, time::Duration};
fn main() -> io::Result<()> {
    let mut args = env::args().skip(1);
    let mut command = args.next();
    let addr = if command.as_deref() == Some("--addr") {
        let a = args
            .next()
            .ok_or_else(|| io::Error::other("missing address"))?;
        command = args.next();
        a
    } else {
        "127.0.0.1:6380".to_string()
    };
    if command.as_deref() == Some("--help") || command.is_none() {
        println!(
            "rivet-cli [--addr HOST:PORT] COMMAND [ARG ...]\nUses native RVT/1. Set RIVET_PASSWORD to authenticate."
        );
        return Ok(());
    }
    let op = Op::parse(command.unwrap().as_bytes());
    let args: Vec<_> = args.collect();
    let bytes: Vec<_> = args.iter().map(String::as_bytes).collect();
    let mut c = NativeClient::connect(addr)?;
    c.set_timeout(Some(Duration::from_secs(5)))?;
    if let Ok(p) = env::var("RIVET_PASSWORD")
        && let Reply::Error(e) = c.call(Op::Auth, &[p.as_bytes()])?
    {
        return Err(io::Error::other(e));
    }
    match c.call(op, &bytes)? {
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
