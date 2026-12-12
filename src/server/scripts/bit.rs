use mlua::{Error, Lua, MultiValue, Result, Table, Value};

fn word(lua: &Lua, value: Value) -> Result<u32> {
    let number = lua
        .coerce_number(value)?
        .ok_or_else(|| Error::runtime("number expected"))?;
    Ok(number.round_ties_even().rem_euclid(4294967296.0) as u32)
}

pub(super) fn library(lua: &Lua) -> Result<Table> {
    let api = lua.create_table()?;
    for op in ["tobit", "bnot", "bswap"] {
        api.raw_set(
            op,
            lua.create_function(move |lua, v: Value| {
                let n = word(lua, v)?;
                Ok(match op {
                    "bnot" => !n,
                    "bswap" => n.swap_bytes(),
                    _ => n,
                } as i32)
            })?,
        )?;
    }
    for op in ["band", "bor", "bxor"] {
        api.raw_set(
            op,
            lua.create_function(move |lua, mut args: MultiValue| {
                let mut acc = word(lua, args.pop_front().unwrap_or(Value::Nil))?;
                for value in args {
                    let n = word(lua, value)?;
                    acc = match op {
                        "band" => acc & n,
                        "bor" => acc | n,
                        _ => acc ^ n,
                    };
                }
                Ok(acc as i32)
            })?,
        )?;
    }
    for op in ["lshift", "rshift", "arshift", "rol", "ror"] {
        api.raw_set(
            op,
            lua.create_function(move |lua, (x, shift): (Value, Value)| {
                let n = word(lua, x)?;
                let shift = word(lua, shift)? & 31;
                Ok(match op {
                    "lshift" => n << shift,
                    "rshift" => n >> shift,
                    "arshift" => ((n as i32) >> shift) as u32,
                    "rol" => n.rotate_left(shift),
                    _ => n.rotate_right(shift),
                } as i32)
            })?,
        )?;
    }
    api.raw_set(
        "tohex",
        lua.create_function(|lua, (x, width): (Value, Option<i32>)| {
            let w = width.unwrap_or(8);
            let n = word(lua, x)?;
            let digits = if w < 0 {
                format!("{n:08X}")
            } else {
                format!("{n:08x}")
            };
            lua.create_string(&digits[8 - w.unsigned_abs().min(8) as usize..])
        })?,
    )?;
    Ok(api)
}
