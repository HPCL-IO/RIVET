use bytes::Bytes;
use rivet_kv::{
    protocol::Reply,
    server::{
        Config, Fsync,
        extensions::{Access, Context, Extensions},
        serve,
    },
};
use std::{env, io};

fn count(ctx: &mut Context<'_>, key: usize) -> Result<i64, String> {
    match ctx.get(key, "sample.counter")? {
        None => Ok(0),
        Some((1, data)) => Ok(i64::from_be_bytes(
            data.as_ref().try_into().map_err(|_| "invalid counter")?,
        )),
        Some(_) => Err("unsupported counter version".into()),
    }
}
fn register() -> Result<Extensions, String> {
    let mut extensions = Extensions::default();
    extensions.register_type("sample.counter", 1, |data| {
        if data.len() == 8 {
            Ok(())
        } else {
            Err("invalid counter encoding".into())
        }
    })?;
    extensions.register_command("sample.add", Access::Write, 1, |ctx, args| {
        let [step] = args else {
            return Err("ERR expected increment".into());
        };
        let step = std::str::from_utf8(step)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or("ERR invalid increment")?;
        let value = count(ctx, 0)?
            .checked_add(step)
            .ok_or("ERR counter overflow")?;
        ctx.put(
            0,
            "sample.counter",
            Bytes::copy_from_slice(&value.to_be_bytes()),
        )?;
        Ok(Reply::Int(value))
    })?;
    extensions.register_command("sample.count", Access::Read, 1, |ctx, args| {
        if !args.is_empty() {
            return Err("ERR unexpected argument".into());
        }
        Ok(Reply::Int(count(ctx, 0)?))
    })?;
    extensions.register_command("sample.transfer", Access::Write, 2, |ctx, args| {
        let [amount] = args else {
            return Err("ERR expected amount".into());
        };
        let amount = std::str::from_utf8(amount)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|n| *n >= 0)
            .ok_or("ERR invalid amount")?;
        let balance = count(ctx, 0)?;
        if amount > balance {
            return Err("ERR insufficient balance".into());
        }
        ctx.put(
            0,
            "sample.counter",
            Bytes::copy_from_slice(&(balance - amount).to_be_bytes()),
        )?;
        let other = count(ctx, 1)?
            .checked_add(amount)
            .ok_or("ERR counter overflow")?;
        ctx.put(
            1,
            "sample.counter",
            Bytes::copy_from_slice(&other.to_be_bytes()),
        )?;
        Ok(Reply::Int(other))
    })?;
    Ok(extensions)
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut config = Config {
        extensions: register().map_err(io::Error::other)?,
        ..Default::default()
    };
    if let Ok(bind) = env::var("RIVET_REDIS_BIND") {
        config.redis_bind = bind.parse().map_err(io::Error::other)?;
    }
    if let Ok(bind) = env::var("RIVET_NATIVE_BIND") {
        config.native_bind = bind.parse().map_err(io::Error::other)?;
    }
    config.snapshot = env::var_os("RIVET_SNAPSHOT").map(Into::into);
    config.journal = env::var_os("RIVET_JOURNAL").map(Into::into);
    config.journal_fsync = Fsync::Always;
    serve(config, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
