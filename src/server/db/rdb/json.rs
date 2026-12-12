use super::*;
use crate::server::db::json::Document;
use ciborium::value::Value as Cbor;
use serde_json::{Map, Number, Value};
use std::sync::Arc;

const JSON_V3: u64 = 0x45e25238df912c03;
const JSON_V4: u64 = JSON_V3 + 1;

pub(super) fn encode(out: &mut impl Write, doc: &Document) -> io::Result<()> {
    out.write_all(&[129])?;
    out.write_all(&JSON_V3.to_be_bytes())?;
    out.write_all(&[5])?;
    write_string(out, doc.0.to_string().as_bytes())?;
    out.write_all(&[0])
}
pub(super) fn decode(r: &mut Reader<impl Read>) -> io::Result<Object> {
    if r.byte()? != 129 {
        return Err(invalid("unknown module encoding"));
    }
    let id = u64::from_be_bytes(r.fixed()?);
    if !matches!(id, JSON_V3 | JSON_V4) || r.byte()? != 5 {
        return Err(invalid("unsupported Redis module encoding"));
    }
    let data = r.string()?;
    if r.byte()? != 0 {
        return Err(invalid("invalid JSON module terminator"));
    }
    let value = if id == JSON_V3 {
        serde_json::from_slice(&data).map_err(invalid)?
    } else {
        let mut bytes = &data[..];
        let v = ciborium::de::from_reader_with_recursion_limit(&mut bytes, 128).map_err(invalid)?;
        if !bytes.is_empty() {
            return Err(invalid("trailing CBOR data"));
        }
        convert(v, &mut r.budget)?
    };
    Ok(Object::Json(Document(Arc::new(value))))
}
fn finite(n: f64) -> io::Result<Value> {
    Number::from_f64(n)
        .map(Value::Number)
        .ok_or_else(|| invalid("non-finite JSON number"))
}
fn charge(budget: &mut usize, count: usize) -> io::Result<()> {
    *budget = budget
        .checked_sub(count.saturating_mul(std::mem::size_of::<Value>()))
        .ok_or_else(|| invalid("JSON allocation limit exceeded"))?;
    Ok(())
}
fn typed(tag: u64, bytes: &[u8], budget: &mut usize) -> io::Result<Value> {
    let width = match tag {
        64 | 68 | 72 => 1,
        65 | 69 | 73 | 77 | 80 | 84 => 2,
        66 | 70 | 74 | 78 | 81 | 85 => 4,
        67 | 71 | 75 | 79 | 82 | 86 => 8,
        _ => return Err(invalid("unsupported typed CBOR array")),
    };
    if !bytes.len().is_multiple_of(width) {
        return Err(invalid("invalid typed CBOR array"));
    }
    charge(budget, bytes.len() / width)?;
    let mut values = Vec::with_capacity(bytes.len() / width);
    for chunk in bytes.chunks_exact(width) {
        let raw = if matches!(tag,68..=71|76..=79|84..=86) {
            chunk
                .iter()
                .rev()
                .fold(0u64, |n, b| (n << 8) | u64::from(*b))
        } else {
            chunk.iter().fold(0u64, |n, b| (n << 8) | u64::from(*b))
        };
        values.push(match tag {
            64..=71 => Value::from(raw),
            72..=79 => {
                let shift = 64 - 8 * width;
                Value::from(((raw << shift) as i64) >> shift)
            }
            80 | 84 => {
                let sign = if raw & 0x8000 == 0 { 1.0 } else { -1.0 };
                let exp = ((raw >> 10) & 31) as i32;
                let mant = (raw & 1023) as f64;
                if exp == 31 {
                    return Err(invalid("non-finite JSON number"));
                }
                finite(
                    sign * if exp == 0 {
                        mant * 2.0_f64.powi(-24)
                    } else {
                        (1.0 + mant / 1024.0) * 2.0_f64.powi(exp - 15)
                    },
                )?
            }
            81 | 85 => finite(f32::from_bits(raw as u32) as f64)?,
            _ => finite(f64::from_bits(raw))?,
        });
    }
    Ok(Value::Array(values))
}
fn convert(v: Cbor, budget: &mut usize) -> io::Result<Value> {
    charge(budget, 1)?;
    Ok(match v {
        Cbor::Null => Value::Null,
        Cbor::Bool(b) => Value::Bool(b),
        Cbor::Text(s) => Value::String(s),
        Cbor::Integer(n) => {
            let i = i128::from(n);
            if i < 0 {
                Value::from(i64::try_from(i).map_err(invalid)?)
            } else {
                Value::from(u64::try_from(i).map_err(invalid)?)
            }
        }
        Cbor::Float(f) => finite(f)?,
        Cbor::Array(a) => Value::Array(
            a.into_iter()
                .map(|v| convert(v, budget))
                .collect::<io::Result<_>>()?,
        ),
        Cbor::Map(m) => {
            let mut result = Map::new();
            for (k, v) in m {
                let Cbor::Text(k) = k else {
                    return Err(invalid("invalid JSON key"));
                };
                if result.insert(k, convert(v, budget)?).is_some() {
                    return Err(invalid("duplicate JSON key"));
                }
            }
            Value::Object(result)
        }
        Cbor::Tag(t, v) => {
            let Cbor::Bytes(b) = *v else {
                return Err(invalid("invalid CBOR tag"));
            };
            typed(t, &b, budget)?
        }
        _ => return Err(invalid("invalid CBOR JSON value")),
    })
}
