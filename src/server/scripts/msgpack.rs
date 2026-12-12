use mlua::{Error, Lua, MultiValue, Result, Table, Value};

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_ITEMS: usize = 1 << 20;

fn append(out: &mut Vec<u8>, data: &[u8]) -> Result<()> {
    if data.len() > MAX_BYTES - out.len() {
        return Err(Error::runtime("MessagePack output too large"));
    }
    out.extend_from_slice(data);
    Ok(())
}

fn numeric(out: &mut Vec<u8>, tag: u8, data: &[u8]) -> Result<()> {
    append(out, &[tag])?;
    append(out, data)
}

fn integer(out: &mut Vec<u8>, n: i64) -> Result<()> {
    match n {
        -32..=127 => append(out, &[n as u8]),
        128..=255 => numeric(out, 0xcc, &[n as u8]),
        256..=65535 => numeric(out, 0xcd, &(n as u16).to_be_bytes()),
        65536..=4294967295 => numeric(out, 0xce, &(n as u32).to_be_bytes()),
        4294967296.. => numeric(out, 0xcf, &(n as u64).to_be_bytes()),
        -128..=-33 => numeric(out, 0xd0, &[n as u8]),
        -32768..=-129 => numeric(out, 0xd1, &(n as i16).to_be_bytes()),
        -2147483648..=-32769 => numeric(out, 0xd2, &(n as i32).to_be_bytes()),
        _ => numeric(out, 0xd3, &n.to_be_bytes()),
    }
}

fn length(out: &mut Vec<u8>, kind: u8, count: usize) -> Result<()> {
    let (fixed, tag) = match kind {
        0xa0 => (32, 0xda),
        0x90 => (16, 0xdc),
        _ => (16, 0xde),
    };
    if count < fixed {
        append(out, &[kind | count as u8])
    } else if kind == 0xa0 && count <= 255 {
        numeric(out, 0xd9, &[count as u8])
    } else if let Ok(n) = u16::try_from(count) {
        numeric(out, tag, &n.to_be_bytes())
    } else {
        let n = u32::try_from(count).map_err(Error::external)?;
        numeric(out, tag + 1, &n.to_be_bytes())
    }
}

fn pack(out: &mut Vec<u8>, v: Value, depth: usize, budget: &mut usize) -> Result<()> {
    *budget = budget
        .checked_sub(1)
        .ok_or_else(|| Error::runtime("too many MessagePack items"))?;
    match v {
        Value::Boolean(v) => append(out, &[if v { 0xc3 } else { 0xc2 }]),
        Value::Integer(n) => integer(out, n),
        Value::Number(n) if n >= i64::MIN as f64 && n < -(i64::MIN as f64) && n.fract() == 0.0 => {
            integer(out, n as i64)
        }
        Value::Number(n) if f64::from(n as f32) == n => {
            numeric(out, 0xca, &(n as f32).to_be_bytes())
        }
        Value::Number(n) => numeric(out, 0xcb, &n.to_be_bytes()),
        Value::String(s) => {
            let bytes = s.as_bytes();
            length(out, 0xa0, bytes.len())?;
            append(out, &bytes)
        }
        Value::Table(t) if depth < 16 => {
            let mut count = 0usize;
            let mut max = 0;
            let mut array = true;
            for pair in t.clone().pairs::<Value, Value>() {
                let (key, _) = pair?;
                count += 1;
                if count > *budget {
                    return Err(Error::runtime("too many MessagePack items"));
                }
                match key {
                    Value::Integer(n) if n > 0 => max = max.max(n as usize),
                    _ => array = false,
                }
            }
            if array && max == count {
                length(out, 0x90, count)?;
                for i in 1..=count {
                    pack(out, t.raw_get(i)?, depth + 1, budget)?;
                }
            } else {
                length(out, 0x80, count)?;
                for pair in t.pairs::<Value, Value>() {
                    let (k, v) = pair?;
                    pack(out, k, depth + 1, budget)?;
                    pack(out, v, depth + 1, budget)?;
                }
            }
            Ok(())
        }
        _ => append(out, &[0xc0]),
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    items: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (data, rest) = self
            .bytes
            .split_at_checked(n)
            .ok_or_else(|| Error::runtime("truncated MessagePack value"))?;
        self.bytes = rest;
        Ok(data)
    }
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("fixed read length"))
    }
    fn value(&mut self, lua: &Lua, depth: usize) -> Result<Value> {
        if depth > 64 || self.items == 0 {
            return Err(Error::runtime("MessagePack value exceeds limits"));
        }
        self.items -= 1;
        let tag = self.fixed::<1>()?[0];
        Ok(match tag {
            0x00..=0x7f => Value::Integer(tag.into()),
            0xe0..=0xff => Value::Integer((tag as i8).into()),
            0xc0 => Value::Nil,
            0xc2 | 0xc3 => Value::Boolean(tag == 0xc3),
            0xca => Value::Number(f32::from_be_bytes(self.fixed()?).into()),
            0xcb => Value::Number(f64::from_be_bytes(self.fixed()?)),
            0xcc => Value::Integer(self.fixed::<1>()?[0].into()),
            0xcd => Value::Integer(u16::from_be_bytes(self.fixed()?).into()),
            0xce => Value::Number(u32::from_be_bytes(self.fixed()?) as f64),
            0xcf => Value::Number(u64::from_be_bytes(self.fixed()?) as f64),
            0xd0 => Value::Integer((self.fixed::<1>()?[0] as i8).into()),
            0xd1 => Value::Integer(i16::from_be_bytes(self.fixed()?).into()),
            0xd2 => Value::Number(i32::from_be_bytes(self.fixed()?) as f64),
            0xd3 => Value::Number(i64::from_be_bytes(self.fixed()?) as f64),
            0xa0..=0xbf | 0xc4..=0xc6 | 0xd9..=0xdb => {
                let size = match tag {
                    0xa0..=0xbf => usize::from(tag & 31),
                    0xc4 | 0xd9 => self.fixed::<1>()?[0].into(),
                    0xc5 | 0xda => u16::from_be_bytes(self.fixed()?).into(),
                    _ => u32::from_be_bytes(self.fixed()?) as usize,
                };
                Value::String(lua.create_string(self.take(size)?)?)
            }
            0x80..=0x9f | 0xdc..=0xdf => {
                let map = !(0x90..0xde).contains(&tag);
                let size = match tag {
                    0x80..=0x9f => usize::from(tag & 15),
                    0xdc | 0xde => u16::from_be_bytes(self.fixed()?).into(),
                    _ => u32::from_be_bytes(self.fixed()?) as usize,
                };
                let slots = size
                    .checked_mul(if map { 2 } else { 1 })
                    .ok_or_else(|| Error::runtime("invalid MessagePack length"))?;
                if slots > self.bytes.len() || slots > self.items {
                    return Err(Error::runtime("invalid MessagePack length"));
                }
                let t = if map {
                    lua.create_table_with_capacity(0, size)?
                } else {
                    lua.create_table_with_capacity(size, 0)?
                };
                for index in 1..=size {
                    if map {
                        let k = self.value(lua, depth + 1)?;
                        t.raw_set(k, self.value(lua, depth + 1)?)?;
                    } else {
                        t.raw_set(index, self.value(lua, depth + 1)?)?;
                    }
                }
                Value::Table(t)
            }
            _ => return Err(Error::runtime("unsupported MessagePack tag")),
        })
    }
}

fn unpack(
    lua: &Lua,
    data: mlua::String,
    limit: Option<usize>,
    offset: usize,
) -> Result<MultiValue> {
    let data = data.as_bytes();
    if data.len() > MAX_BYTES {
        return Err(Error::runtime("MessagePack input too large"));
    }
    let mut reader = Reader {
        bytes: data
            .get(offset..)
            .ok_or_else(|| Error::runtime("offset out of bounds"))?,
        items: MAX_ITEMS,
    };
    let mut values = MultiValue::new();
    while !reader.bytes.is_empty() && limit.is_none_or(|n| values.len() < n) {
        if values.len() >= 65536 {
            return Err(Error::runtime("too many MessagePack return values"));
        }
        values.push_back(reader.value(lua, 0)?);
    }
    if limit.is_some() {
        values.push_front(Value::Integer(if reader.bytes.is_empty() {
            -1
        } else {
            (data.len() - reader.bytes.len()) as _
        }));
    }
    Ok(values)
}

pub(super) fn library(lua: &Lua) -> Result<Table> {
    let t = lua.create_table()?;
    t.raw_set(
        "pack",
        lua.create_function(|lua, values: MultiValue| {
            if values.is_empty() {
                return Err(Error::runtime("pack needs an argument"));
            }
            let mut buf = Vec::new();
            let mut budget = MAX_ITEMS;
            for v in values {
                pack(&mut buf, v, 0, &mut budget)?;
            }
            lua.create_string(buf)
        })?,
    )?;
    t.raw_set(
        "unpack",
        lua.create_function(|lua, s: mlua::String| unpack(lua, s, None, 0))?,
    )?;
    t.raw_set(
        "unpack_one",
        lua.create_function(|lua, (s, offset): (mlua::String, Option<usize>)| {
            unpack(lua, s, Some(1), offset.unwrap_or(0))
        })?,
    )?;
    t.raw_set(
        "unpack_limit",
        lua.create_function(
            |lua, (s, n, offset): (mlua::String, usize, Option<usize>)| {
                let offset = offset.unwrap_or(0);
                unpack(
                    lua,
                    s,
                    if n == 0 && offset == 0 { None } else { Some(n) },
                    offset,
                )
            },
        )?,
    )?;
    Ok(t)
}
