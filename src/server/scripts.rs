use super::{
    db::Db,
    wire::{Op, Reply},
};
use bytes::Bytes;
use mlua::{ChunkMode, HookTriggers, Lua, LuaOptions, MultiValue, StdLib, Value, VmState};
use sha1::{Digest, Sha1};
use std::{
    cell::RefCell,
    time::{Duration, Instant},
};

pub(super) fn digest(source: &Bytes) -> Bytes {
    format!("{:x}", Sha1::digest(source)).into()
}
fn to_lua(lua: &Lua, r: Reply) -> mlua::Result<Value> {
    Ok(match r {
        Reply::Null | Reply::NullArray => Value::Boolean(false),
        Reply::Simple(s) => {
            let t = lua.create_table()?;
            t.set("ok", s)?;
            Value::Table(t)
        }
        Reply::Status(s) => {
            let t = lua.create_table()?;
            t.set("ok", s)?;
            Value::Table(t)
        }
        Reply::Error(s) => {
            let t = lua.create_table()?;
            t.set("err", s)?;
            Value::Table(t)
        }
        Reply::Int(n) => Value::Integer(n as _),
        Reply::Double(n) => Value::String(lua.create_string(super::wire::double_text(n))?),
        Reply::Scored(items) => {
            let t = lua.create_table()?;
            for (i, (member, score)) in items.into_iter().enumerate() {
                t.raw_set(2 * i + 1, lua.create_string(member)?)?;
                t.raw_set(
                    2 * i + 2,
                    lua.create_string(super::wire::double_text(score))?,
                )?;
            }
            Value::Table(t)
        }
        Reply::Bulk(b) => Value::String(lua.create_string(b)?),
        Reply::Array(a) | Reply::Set(a) | Reply::Push(a) => {
            let t = lua.create_table()?;
            for (i, v) in a.into_iter().enumerate() {
                t.raw_set(i + 1, to_lua(lua, v)?)?;
            }
            Value::Table(t)
        }
        Reply::Map(m) => {
            let t = lua.create_table()?;
            for (i, (k, v)) in m.into_iter().enumerate() {
                t.raw_set(2 * i + 1, to_lua(lua, k)?)?;
                t.raw_set(2 * i + 2, to_lua(lua, v)?)?;
            }
            Value::Table(t)
        }
        Reply::Streams(items) => {
            let t = lua.create_table()?;
            for (i, (key, entries)) in items.into_iter().enumerate() {
                t.raw_set(i + 1, to_lua(lua, Reply::Array(vec![key, entries]))?)?;
            }
            Value::Table(t)
        }
    })
}
fn consume_bytes(budget: &mut usize, n: usize) -> mlua::Result<()> {
    *budget = budget
        .checked_sub(n)
        .ok_or_else(|| mlua::Error::runtime("script result too large"))?;
    Ok(())
}
fn from_lua(v: Value, depth: usize, budget: &mut usize) -> mlua::Result<Reply> {
    if depth > 32 || *budget == 0 {
        return Err(mlua::Error::runtime("script result too large"));
    }
    consume_bytes(budget, 32)?;
    Ok(match v {
        Value::Nil | Value::Boolean(false) => Reply::Null,
        Value::Boolean(true) => Reply::Int(1),
        Value::Integer(n) => Reply::Int(n as _),
        Value::Number(n) => Reply::Int(n as i64),
        Value::String(s) => {
            consume_bytes(budget, s.as_bytes().len())?;
            Reply::Bulk(Bytes::copy_from_slice(&s.as_bytes()))
        }
        Value::Table(t) => {
            if let Some(err) = t.raw_get::<Option<mlua::String>>("err")? {
                consume_bytes(budget, err.as_bytes().len())?;
                return Ok(Reply::Error(err.to_string_lossy()));
            }
            if let Some(ok) = t.raw_get::<Option<mlua::String>>("ok")? {
                consume_bytes(budget, ok.as_bytes().len())?;
                return Ok(Reply::Status(ok.to_string_lossy()));
            }
            let mut items = Vec::new();
            for i in 1usize.. {
                let v = t.raw_get(i)?;
                if matches!(v, Value::Nil) {
                    break;
                }
                items.push(from_lua(v, depth + 1, budget)?);
            }
            Reply::Array(items)
        }
        _ => Reply::Null,
    })
}
pub(super) fn validate(source: &Bytes) -> mlua::Result<()> {
    Lua::new()
        .load(source.as_ref())
        .set_mode(ChunkMode::Text)
        .into_function()
        .map(drop)
}
pub(super) fn run(
    db: &mut Db,
    source: &Bytes,
    keys: &[Bytes],
    args: &[Bytes],
    now: i64,
) -> mlua::Result<Reply> {
    let lua = Lua::new_with(
        StdLib::TABLE | StdLib::STRING | StdLib::MATH,
        LuaOptions::default(),
    )?;
    lua.set_memory_limit(16 * 1024 * 1024)?;
    let until = Instant::now() + Duration::from_millis(100);
    lua.set_hook(
        HookTriggers::new().every_nth_instruction(1000),
        move |_, _| {
            if Instant::now() > until {
                Err(mlua::Error::runtime("script time limit exceeded"))
            } else {
                Ok(VmState::Continue)
            }
        },
    )?;
    let env = lua.create_table()?;
    for name in [
        "tonumber", "tostring", "type", "pairs", "ipairs", "next", "unpack", "select", "assert",
        "error", "table", "math", "string",
    ] {
        env.set(name, lua.globals().get::<Value>(name)?)?;
    }
    for (name, values) in [("KEYS", keys), ("ARGV", args)] {
        let t = lua.create_table()?;
        for (i, b) in values.iter().enumerate() {
            t.raw_set(i + 1, lua.create_string(b)?)?;
        }
        env.set(name, t)?;
    }
    let shared = RefCell::new(db);
    lua.scope(|scope| {
        let api = lua.create_table()?;
        for (method, raise) in [("call", true), ("pcall", false)] {
            let db = &shared;
            api.set(
                method,
                scope.create_function(move |lua, mut values: MultiValue| {
                    let Some(Value::String(cmd)) = values.pop_front() else {
                        return Err(mlua::Error::runtime("missing command"));
                    };
                    let op = Op::parse(&cmd.as_bytes());
                    let args = values
                        .into_iter()
                        .map(|v| match v {
                            Value::String(s) => Ok(Bytes::copy_from_slice(&s.as_bytes())),
                            Value::Integer(i) => Ok(i.to_string().into()),
                            Value::Number(n) => Ok(n.to_string().into()),
                            _ => Err(mlua::Error::runtime("invalid command argument")),
                        })
                        .collect::<mlua::Result<Vec<_>>>()?;
                    let result = match op {
                        Op::Flushdb | Op::Rvchanges | Op::Rvsnapshot | Op::Unknown => {
                            Err("ERR command unavailable in script")
                        }
                        _ => db.borrow_mut().run(op, &args, now),
                    };
                    match result {
                        Ok(r) => to_lua(lua, r),
                        Err(e) if raise => Err(mlua::Error::runtime(e)),
                        Err(e) => to_lua(lua, Reply::error(e)),
                    }
                })?,
            )?;
        }
        env.set("redis", api)?;
        let value = lua
            .load(source.as_ref())
            .set_mode(ChunkMode::Text)
            .set_environment(env)
            .eval::<Value>()?;
        from_lua(value, 0, &mut (16 * 1024 * 1024))
    })
}
