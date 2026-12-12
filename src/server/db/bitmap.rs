use super::{ARITY, Db, Object, Op, Reply, Result, SYNTAX, eq, integer, string};
use bytes::Bytes;
use std::ops::Range;

const OFFSET: &str = "ERR bit offset is not an integer or out of range";
const BIT: &str = "ERR bit is not an integer or out of range";

fn offset(bytes: &[u8], width: usize, limit: usize) -> Result<usize> {
    let (raw, scale) = match bytes.strip_prefix(b"#") {
        Some(raw) if width != 0 => (raw, width),
        _ => (bytes, 1),
    };
    usize::try_from(integer(raw).map_err(|_| OFFSET)?)
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .filter(|n| *n <= limit.saturating_mul(8) - width.max(1))
        .ok_or(OFFSET)
}

fn bit_value(value: &[u8]) -> Result<bool> {
    match value {
        b"1" => Ok(true),
        b"0" => Ok(false),
        _ => Err(BIT),
    }
}

fn read_bit(bytes: &[u8], i: usize) -> bool {
    bytes
        .get(i / 8)
        .is_some_and(|byte| byte & (0x80 >> (i % 8)) != 0)
}

fn write_bit(bytes: &mut [u8], i: usize, value: bool) {
    let mask = 0x80 >> (i % 8);
    if value {
        bytes[i / 8] |= mask;
    } else {
        bytes[i / 8] &= !mask;
    }
}

pub(super) fn byte_range(start: i64, end: i64, len: usize, invert_empty: bool) -> Range<usize> {
    if len == 0 || invert_empty && start < 0 && end < 0 && start > end {
        return 0..0;
    }
    let index = |i: i64| {
        if i < 0 {
            (len as i64 + i).max(0) as usize
        } else {
            i as usize
        }
    };
    let low = index(start).min(len);
    low..index(end).min(len - 1).saturating_add(1).max(low)
}

fn scan_bits(op: Op, value: Result<Option<Bytes>>, args: &[Bytes]) -> Result<Reply> {
    let (target, bounds) = if op == Op::Bitpos {
        (Some(bit_value(&args[0])?), &args[1..])
    } else {
        (None, args)
    };
    let (start, end, unit) = match bounds {
        [] => (0, -1, 8),
        [start] if target.is_some() => (integer(start)?, -1, 8),
        [start, end] => (integer(start)?, integer(end)?, 8),
        [start, end, u] if eq(u, b"BIT") || eq(u, b"BYTE") => (
            integer(start)?,
            integer(end)?,
            if eq(u, b"BIT") { 1 } else { 8 },
        ),
        _ => return Err(SYNTAX),
    };
    let Some(value) = value? else {
        return Ok(Reply::Int(if target == Some(true) { -1 } else { 0 }));
    };
    let span = byte_range(start, end, value.len() * 8 / unit, target.is_none());
    let (start, end) = (span.start * unit, span.end * unit);
    let mut total = 0;
    for (i, &byte) in value[start / 8..end.div_ceil(8)].iter().enumerate() {
        let base = (i + start / 8) * 8;
        let mask =
            (0xffu8 >> start.saturating_sub(base)) & (0xffu8 << (base + 8).saturating_sub(end));
        let bits = if target == Some(false) {
            !byte & mask
        } else {
            byte & mask
        };
        if target.is_none() {
            total += i64::from(bits.count_ones());
        } else if bits != 0 {
            return Ok(Reply::Int((base + bits.leading_zeros() as usize) as i64));
        }
    }
    Ok(Reply::Int(if target.is_none() {
        total
    } else if target == Some(false) && bounds.len() < 2 && start < end {
        end as i64
    } else {
        -1
    }))
}

#[derive(Clone, Copy)]
enum Overflow {
    Wrap,
    Saturate,
    Fail,
}

fn fields(
    readonly: bool,
    args: &[Bytes],
    initial: Bytes,
    limit: usize,
) -> Result<(Reply, Option<Bytes>)> {
    let mut rest = args;
    let mut mode = Overflow::Wrap;
    let mut output = Vec::new();
    let mut changes: Option<Vec<u8>> = None;
    let mut dirty = false;
    while !rest.is_empty() {
        let command = &rest[0];
        if eq(command, b"OVERFLOW") {
            let value = rest.get(1).ok_or(SYNTAX)?;
            mode = if eq(value, b"FAIL") {
                Overflow::Fail
            } else if eq(value, b"SAT") {
                Overflow::Saturate
            } else if eq(value, b"WRAP") {
                Overflow::Wrap
            } else {
                return Err(SYNTAX);
            };
            rest = &rest[2..];
            continue;
        }
        let get = eq(command, b"GET");
        let increment = eq(command, b"INCRBY");
        if readonly && (increment || eq(command, b"SET")) {
            return Err("ERR BITFIELD_RO only supports the GET subcommand");
        }
        if !get && !increment && !eq(command, b"SET") {
            return Err(SYNTAX);
        }
        let args = rest.get(..if get { 3 } else { 4 }).ok_or(SYNTAX)?;
        rest = &rest[args.len()..];
        let (&sign, num) = args[1].split_first().ok_or(SYNTAX)?;
        let signed = sign == b'i';
        let width = usize::try_from(integer(num)?)
            .ok()
            .filter(|n| (1..=63 + usize::from(signed)).contains(n))
            .ok_or(SYNTAX)?;
        if !signed && sign != b'u' {
            return Err(SYNTAX);
        }
        let begin = offset(&args[2], width, limit)?;
        let data = changes.as_deref().unwrap_or(&initial);
        let modulus = 1i128 << width;
        let mut old = 0i128;
        for i in begin..begin + width {
            old = (old << 1) | i128::from(read_bit(data, i));
        }
        if signed && old >= modulus / 2 {
            old -= modulus;
        }
        if get {
            output.push(Reply::Int(old as i64));
            continue;
        }
        let value = i128::from(integer(&args[3])?) + if increment { old } else { 0 };
        let low = if signed { -modulus / 2 } else { 0 };
        let high = low + modulus - 1;
        let data = changes.get_or_insert_with(|| initial.to_vec());
        let required = (begin + width).div_ceil(8);
        dirty |= required > data.len();
        data.resize(data.len().max(required), 0);
        let result = if (low..=high).contains(&value) {
            value
        } else {
            match mode {
                Overflow::Fail => {
                    output.push(Reply::Null);
                    continue;
                }
                Overflow::Saturate => value.clamp(low, high),
                Overflow::Wrap => low + (value - low).rem_euclid(modulus),
            }
        };
        dirty |= increment || result != old;
        for n in 0..width {
            write_bit(data, begin + n, (result >> (width - 1 - n)) & 1 == 1);
        }
        output.push(Reply::Int(if increment { result } else { old } as i64));
    }
    Ok((
        Reply::Array(output),
        changes.filter(|_| dirty).map(Into::into),
    ))
}

impl Db {
    pub(super) fn bitmap(&mut self, op: Op, a: &[Bytes], now: i64, limit: usize) -> Result<Reply> {
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        if op == Op::Bitop {
            return self.bit_op(a, now);
        }
        let key = &a[0];
        let value = string(self.get(key));
        if matches!(op, Op::Bitpos | Op::Bitcount) {
            return scan_bits(op, value, &a[1..]);
        }
        let value = value?.unwrap_or_default();
        if matches!(op, Op::Bitfield | Op::BitfieldRo) {
            let (reply, next) = fields(op == Op::BitfieldRo, &a[1..], value, limit)?;
            if let Some(next) = next {
                self.update(key, Object::string(next));
            }
            return Ok(reply);
        }
        let i = offset(&a[1], 0, limit)?;
        let previous = read_bit(&value, i);
        if op == Op::Setbit {
            let next = bit_value(&a[2])?;
            if next != previous || i / 8 >= value.len() {
                let mut bytes = value.to_vec();
                bytes.resize(bytes.len().max(i / 8 + 1), 0);
                write_bit(&mut bytes, i, next);
                self.update(key, Object::string(bytes.into()));
            }
        }
        Ok(Reply::Int(i64::from(previous)))
    }

    fn bit_op(&mut self, a: &[Bytes], now: i64) -> Result<Reply> {
        let op = a[0].to_ascii_uppercase();
        match op.as_slice() {
            b"NOT" if a.len() == 3 => {}
            b"AND" | b"OR" | b"XOR" | b"DIFF" | b"DIFF1" | b"ANDOR" | b"ONE" => {}
            _ => return Err(SYNTAX),
        }
        let sources = a[2..]
            .iter()
            .map(|k| {
                self.expire_key(k, now);
                Ok(string(self.get(k))?.unwrap_or_default())
            })
            .collect::<Result<Vec<_>>>()?;
        let len = sources.iter().map(Bytes::len).max().unwrap_or(0);
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let mut bytes = sources.iter().map(|s| s.get(i).copied().unwrap_or(0));
            let first = bytes.next().unwrap();
            let byte = match op.as_slice() {
                b"NOT" => !first,
                b"AND" => bytes.fold(first, |x, y| x & y),
                b"OR" => bytes.fold(first, |x, y| x | y),
                b"XOR" => bytes.fold(first, |x, y| x ^ y),
                b"ONE" => {
                    let (seen, multiple) = bytes.fold((first, 0), |(seen, multiple), b| {
                        (seen | b, multiple | (seen & b))
                    });
                    seen & !multiple
                }
                operation => {
                    let rest = bytes.fold(0, |x, y| x | y);
                    match operation {
                        b"DIFF" => first & !rest,
                        b"DIFF1" => rest & !first,
                        _ => first & rest,
                    }
                }
            };
            out.push(byte);
        }
        self.expire_key(&a[1], now);
        if out.is_empty() {
            self.delete(&a[1]);
        } else {
            self.store(&a[1], Object::string(out.into()), None);
        }
        Ok(Reply::Int(len as i64))
    }
}
