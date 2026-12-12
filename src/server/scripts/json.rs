use mlua::{Error, Lua, Result, Table, Value};
use parking_lot::Mutex;
use std::{io::Write, sync::Arc};

const LIMIT: usize = 16 * 1024 * 1024;
const NODES: usize = 131_072;

struct Settings {
    encode_depth: usize,
    decode_depth: usize,
    invalid: bool,
    keep: bool,
    buffer: Vec<u8>,
}

fn error(msg: &'static str) -> Error {
    Error::runtime(msg)
}

struct Output(Vec<u8>);

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > LIMIT - self.0.len() {
            return Err(std::io::Error::other(
                "encoded JSON exceeds the result limit",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn encode(
    value: Value,
    depth: usize,
    nodes: &mut usize,
    invalid: bool,
    out: &mut Output,
) -> Result<()> {
    *nodes = nodes
        .checked_sub(1)
        .ok_or_else(|| error("too many JSON values"))?;
    match value {
        Value::Nil => out.write_all(b"null")?,
        Value::LightUserData(p) if p.0.is_null() => out.write_all(b"null")?,
        Value::Boolean(v) => out.write_all(if v { b"true" } else { b"false" })?,
        Value::Integer(n) => write!(out, "{n}")?,
        Value::Number(n) if n.is_finite() => {
            serde_json::to_writer(out, &n).map_err(Error::external)?
        }
        Value::Number(n) if invalid => out.write_all(if n.is_nan() {
            b"NaN"
        } else if n.is_sign_negative() {
            b"-Infinity"
        } else {
            b"Infinity"
        })?,
        Value::Number(_) => return Err(error("Cannot serialise number: must not be NaN or Inf")),
        Value::String(s) => {
            serde_json::to_writer(out, s.to_str()?.as_ref()).map_err(Error::external)?
        }
        Value::Table(t) => {
            if depth == 0 {
                return Err(error("Cannot serialise: excessive nesting"));
            }
            let mut max = 0;
            let mut count = 0usize;
            let mut array = true;
            for pair in t.clone().pairs::<Value, Value>() {
                let (key, _) = pair?;
                count += 1;
                if count > *nodes {
                    return Err(error("too many JSON values"));
                }
                match key {
                    Value::Integer(i) if i > 0 => {
                        max = max.max(usize::try_from(i).unwrap_or(usize::MAX))
                    }
                    Value::Integer(_) | Value::Number(_) | Value::String(_) => array = false,
                    _ => return Err(error("Cannot serialise table: invalid key type")),
                }
            }
            if array && count != 0 {
                if max > *nodes || max > 10 && max > count.saturating_mul(2) {
                    return Err(error("Cannot serialise table: excessively sparse array"));
                }
                out.write_all(b"[")?;
                for i in 1..=max {
                    if i > 1 {
                        out.write_all(b",")?;
                    }
                    encode(t.raw_get(i)?, depth - 1, nodes, invalid, out)?;
                }
                out.write_all(b"]")?;
            } else {
                out.write_all(b"{")?;
                for (index, entry) in t.pairs::<Value, Value>().enumerate() {
                    let (k, v) = entry?;
                    if index != 0 {
                        out.write_all(b",")?;
                    }
                    match k {
                        Value::String(s) => serde_json::to_writer(&mut *out, s.to_str()?.as_ref())
                            .map_err(Error::external)?,
                        Value::Integer(n) => write!(out, "\"{n}\"")?,
                        Value::Number(n) if n.is_finite() => write!(out, "\"{n}\"")?,
                        _ => return Err(error("Cannot serialise table: invalid key type")),
                    }
                    out.write_all(b":")?;
                    encode(v, depth - 1, nodes, invalid, out)?;
                }
                out.write_all(b"}")?;
            }
        }
        _ => return Err(error("Cannot serialise this Lua type")),
    }
    Ok(())
}

fn decoded(lua: &Lua, value: serde_json::Value, depth: usize) -> Result<Value> {
    use serde_json::Value as J;
    Ok(match value {
        J::Null => Value::NULL,
        J::Bool(v) => Value::Boolean(v),
        J::Number(n) => Value::Number(n.as_f64().ok_or_else(|| error("invalid number"))?),
        J::String(s) => Value::String(lua.create_string(s)?),
        J::Array(a) => {
            if depth == 0 {
                return Err(error("Cannot decode JSON: excessive nesting"));
            }
            let t = lua.create_table_with_capacity(a.len(), 0)?;
            for (i, v) in a.into_iter().enumerate() {
                t.raw_set(i + 1, decoded(lua, v, depth - 1)?)?;
            }
            Value::Table(t)
        }
        J::Object(map) => {
            if depth == 0 {
                return Err(error("Cannot decode JSON: excessive nesting"));
            }
            let t = lua.create_table_with_capacity(0, map.len())?;
            for (k, v) in map {
                t.raw_set(k, decoded(lua, v, depth - 1)?)?;
            }
            Value::Table(t)
        }
    })
}

pub(super) fn library(lua: &Lua) -> Result<Table> {
    let t = lua.create_table()?;
    t.raw_set("null", Value::NULL)?;
    let state = Arc::new(Mutex::new(Settings {
        encode_depth: 1000,
        decode_depth: 1000,
        invalid: false,
        keep: true,
        buffer: Vec::new(),
    }));
    for method in ["encode_max_depth", "decode_max_depth"] {
        let state = state.clone();
        t.raw_set(
            method,
            lua.create_function(move |_, value: Option<usize>| {
                let mut settings = state.lock();
                let limit = if method == "encode_max_depth" {
                    &mut settings.encode_depth
                } else {
                    &mut settings.decode_depth
                };
                if let Some(n) = value {
                    if n == 0 || n > i32::MAX as usize {
                        return Err(error("invalid JSON depth"));
                    }
                    *limit = n;
                }
                Ok(*limit)
            })?,
        )?;
    }
    for method in ["encode_invalid_numbers", "encode_keep_buffer"] {
        let state = state.clone();
        t.raw_set(
            method,
            lua.create_function(move |_, value: Option<bool>| {
                let mut settings = state.lock();
                if method == "encode_keep_buffer" {
                    if let Some(on) = value {
                        settings.keep = on;
                        if !on {
                            settings.buffer = Vec::new();
                        }
                    }
                    Ok(settings.keep)
                } else {
                    if let Some(on) = value {
                        settings.invalid = on;
                    }
                    Ok(settings.invalid)
                }
            })?,
        )?;
    }
    let encoding = state.clone();
    t.raw_set(
        "encode",
        lua.create_function(move |lua, v: Value| {
            let (buf, depth, invalid) = {
                let mut cfg = encoding.lock();
                (
                    std::mem::take(&mut cfg.buffer),
                    cfg.encode_depth.min(96),
                    cfg.invalid,
                )
            };
            let mut out = Output(buf);
            out.0.clear();
            let mut remaining = NODES;
            encode(v, depth, &mut remaining, invalid, &mut out)?;
            let value = lua.create_string(&out.0)?;
            let mut cfg = encoding.lock();
            if cfg.keep && out.0.capacity() <= 64 * 1024 {
                out.0.clear();
                cfg.buffer = out.0;
            }
            Ok(value)
        })?,
    )?;
    t.raw_set(
        "decode",
        lua.create_function(move |lua, text: mlua::String| {
            let bytes = text.as_bytes();
            if bytes.len() > LIMIT {
                return Err(error("JSON input exceeds limit"));
            }
            let (mut quoted, mut escape, mut tokens) = (false, false, 0);
            for &c in bytes.iter() {
                if quoted {
                    if escape {
                        escape = false;
                    } else if c == b'\\' {
                        escape = true;
                    } else if c == b'"' {
                        quoted = false;
                    }
                } else if c == b'"' {
                    quoted = true;
                } else if matches!(c, b',' | b'[' | b'{') {
                    tokens += 1;
                    if tokens >= NODES {
                        return Err(error("too many JSON values"));
                    }
                }
            }
            let value = serde_json::from_slice(&bytes).map_err(Error::external)?;
            decoded(lua, value, state.lock().decode_depth.min(96))
        })?,
    )?;
    Ok(t)
}
