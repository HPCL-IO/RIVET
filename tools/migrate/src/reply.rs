use crate::error::{Error, Result, invalid};
use bytes::Bytes;
use rivet_wire::rvt1::Value;
use std::collections::HashMap;

pub type Command = Vec<Vec<u8>>;

#[macro_export]
macro_rules! command {
    ($($part:expr),* $(,)?) => {
        vec![$($crate::reply::Arg::to_arg(&$part)),*]
    };
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reply {
    Nil,
    Int(i64),
    Data(Bytes),
    List(Vec<Reply>),
}

impl Reply {
    pub fn from_value(value: Value) -> Result<Self> {
        Ok(match value {
            Value::Null => Self::Nil,
            Value::Int(number) => Self::Int(number),
            Value::Status(text) => Self::Data(Bytes::from(text)),
            Value::Bulk(data) => Self::Data(data),
            Value::Error(message) => return Err(Error::Server(message)),
            Value::Array(items) | Value::Set(items) | Value::Push(items) => Self::List(
                items
                    .into_iter()
                    .map(Self::from_value)
                    .collect::<Result<_>>()?,
            ),
            Value::Map(pairs) => {
                let mut items = Vec::with_capacity(pairs.len() * 2);
                for (name, item) in pairs {
                    items.push(Self::from_value(name)?);
                    items.push(Self::from_value(item)?);
                }
                Self::List(items)
            }
        })
    }

    pub fn data(&self) -> Option<&Bytes> {
        match self {
            Self::Data(data) => Some(data),
            _ => None,
        }
    }

    pub fn int(&self) -> Option<i64> {
        match self {
            Self::Int(number) => Some(*number),
            _ => None,
        }
    }

    pub fn list(&self) -> Option<&[Reply]> {
        match self {
            Self::List(items) => Some(items),
            _ => None,
        }
    }

    pub fn is_data(&self, expected: &[u8]) -> bool {
        self.data().is_some_and(|data| data.as_ref() == expected)
    }

    pub fn is_truthy(&self) -> bool {
        match self {
            Self::Nil => false,
            Self::Int(number) => *number != 0,
            Self::Data(data) => !data.is_empty(),
            Self::List(items) => !items.is_empty(),
        }
    }

    pub fn expect_data(&self, context: &str) -> Result<&Bytes> {
        self.data().ok_or_else(|| {
            invalid(format!(
                "{context}: expected a string, got {}",
                reply_repr(self)
            ))
        })
    }

    pub fn expect_int(&self, context: &str) -> Result<i64> {
        self.int().ok_or_else(|| {
            invalid(format!(
                "{context}: expected an integer, got {}",
                reply_repr(self)
            ))
        })
    }

    pub fn expect_list(&self, context: &str) -> Result<&[Reply]> {
        self.list().ok_or_else(|| {
            invalid(format!(
                "{context}: expected a list, got {}",
                reply_repr(self)
            ))
        })
    }

    pub fn to_float(&self, context: &str) -> Result<f64> {
        let parsed = match self {
            Self::Int(number) => Some(*number as f64),
            Self::Data(data) => python_float(data),
            _ => None,
        };
        parsed.ok_or_else(|| {
            invalid(format!(
                "{context}: could not convert {} to float",
                reply_repr(self)
            ))
        })
    }

    pub fn to_integer(&self, context: &str) -> Result<i64> {
        let parsed = match self {
            Self::Int(number) => Some(*number),
            Self::Data(data) => python_int(data),
            _ => None,
        };
        parsed.ok_or_else(|| {
            invalid(format!(
                "{context}: invalid literal for int(): {}",
                reply_repr(self)
            ))
        })
    }

    pub fn to_argument(&self) -> Result<Vec<u8>> {
        match self {
            Self::Data(data) => Ok(data.to_vec()),
            Self::Int(number) => Ok(number.to_string().into_bytes()),
            other => Err(invalid(format!(
                "Invalid input of type {} for a command argument",
                reply_repr(other)
            ))),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Properties(Vec<(Reply, Reply)>);

impl Properties {
    pub fn from_list(values: &[Reply]) -> Result<Self> {
        if !values.len().is_multiple_of(2) {
            return Err(invalid("zip() argument 2 is shorter than argument 1"));
        }
        let mut entries: Vec<(Reply, Reply)> = Vec::with_capacity(values.len() / 2);
        let mut positions: HashMap<Reply, usize> = HashMap::with_capacity(values.len() / 2);
        for pair in values.chunks_exact(2) {
            match positions.get(&pair[0]) {
                Some(&position) => entries[position].1 = pair[1].clone(),
                None => {
                    positions.insert(pair[0].clone(), entries.len());
                    entries.push((pair[0].clone(), pair[1].clone()));
                }
            }
        }
        Ok(Self(entries))
    }

    pub fn from_reply(reply: &Reply, context: &str) -> Result<Self> {
        Self::from_list(reply.expect_list(context)?)
    }

    pub fn get(&self, name: &[u8]) -> Option<&Reply> {
        self.0
            .iter()
            .find(|(key, _)| key.is_data(name))
            .map(|(_, value)| value)
    }

    pub fn require(&self, name: &[u8]) -> Result<&Reply> {
        self.get(name)
            .ok_or_else(|| invalid(format!("missing field {}", bytes_repr(name))))
    }

    pub fn keys(&self) -> impl Iterator<Item = &Reply> {
        self.0.iter().map(|(key, _)| key)
    }

    pub fn iter(&self) -> impl Iterator<Item = &(Reply, Reply)> {
        self.0.iter()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn sorted(&self) -> Vec<&(Reply, Reply)> {
        let mut entries: Vec<_> = self.0.iter().collect();
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        entries
    }
}

impl PartialEq for Properties {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.sorted() == other.sorted()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Score(pub f64);

impl PartialEq for Score {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HexFloat(u64);

impl HexFloat {
    pub fn new(value: f64) -> Self {
        if value.is_nan() {
            Self(f64::NAN.to_bits())
        } else {
            Self(value.to_bits())
        }
    }
}

pub trait Arg {
    fn to_arg(&self) -> Vec<u8>;
}

impl Arg for str {
    fn to_arg(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl Arg for [u8] {
    fn to_arg(&self) -> Vec<u8> {
        self.to_vec()
    }
}

impl<const N: usize> Arg for [u8; N] {
    fn to_arg(&self) -> Vec<u8> {
        self.to_vec()
    }
}

impl Arg for Vec<u8> {
    fn to_arg(&self) -> Vec<u8> {
        self.clone()
    }
}

impl Arg for String {
    fn to_arg(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl Arg for Bytes {
    fn to_arg(&self) -> Vec<u8> {
        self.to_vec()
    }
}

impl Arg for i64 {
    fn to_arg(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl Arg for u64 {
    fn to_arg(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl Arg for i32 {
    fn to_arg(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl Arg for usize {
    fn to_arg(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl Arg for f64 {
    fn to_arg(&self) -> Vec<u8> {
        float_repr(*self).into_bytes()
    }
}

impl<T: Arg + ?Sized> Arg for &T {
    fn to_arg(&self) -> Vec<u8> {
        (**self).to_arg()
    }
}

pub fn bytes_repr(data: &[u8]) -> String {
    let quote = if data.contains(&b'\'') && !data.contains(&b'"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(data.len() + 3);
    out.push('b');
    out.push(quote);
    for &byte in data {
        match byte {
            b'\\' => out.push_str("\\\\"),
            b'\t' => out.push_str("\\t"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            byte if byte == quote as u8 => {
                out.push('\\');
                out.push(quote);
            }
            0x20..0x7f => out.push(byte as char),
            byte => out.push_str(&format!("\\x{byte:02x}")),
        }
    }
    out.push(quote);
    out
}

pub fn reply_repr(reply: &Reply) -> String {
    match reply {
        Reply::Nil => "None".to_owned(),
        Reply::Int(number) => number.to_string(),
        Reply::Data(data) => bytes_repr(data),
        Reply::List(items) => {
            let parts: Vec<String> = items.iter().map(reply_repr).collect();
            format!("[{}]", parts.join(", "))
        }
    }
}

pub fn float_repr(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_owned();
    }
    if value.is_infinite() {
        return if value > 0.0 { "inf" } else { "-inf" }.to_owned();
    }
    let magnitude = value.abs();
    let shortest = format!("{magnitude:e}");
    let significant = shortest.split('e').next().map_or(1, |mantissa| {
        mantissa.chars().filter(char::is_ascii_digit).count()
    });
    let nearest = format!("{magnitude:.*e}", significant.saturating_sub(1));
    let scientific = if nearest.parse::<f64>() == Ok(magnitude) {
        nearest
    } else {
        shortest
    };
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i64 = exponent.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let point = exponent + 1;
    let sign = if value.is_sign_negative() { "-" } else { "" };
    let body = if !(-3..=16).contains(&point) {
        let (first, rest) = digits.split_at(1);
        let fraction = if rest.is_empty() {
            String::new()
        } else {
            format!(".{rest}")
        };
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        format!("{first}{fraction}e{exponent_sign}{:02}", exponent.abs())
    } else if point <= 0 {
        format!("0.{}{digits}", "0".repeat(point.unsigned_abs() as usize))
    } else {
        let point = point as usize;
        if point >= digits.len() {
            format!("{digits}{}.0", "0".repeat(point - digits.len()))
        } else {
            format!("{}.{}", &digits[..point], &digits[point..])
        }
    };
    format!("{sign}{body}")
}

fn without_digit_separators(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    for (position, &byte) in bytes.iter().enumerate() {
        if byte == b'_' {
            let before = position.checked_sub(1).and_then(|index| bytes.get(index));
            let after = bytes.get(position + 1);
            if !before.is_some_and(u8::is_ascii_digit) || !after.is_some_and(u8::is_ascii_digit) {
                return None;
            }
        }
    }
    Some(text.replace('_', ""))
}

pub fn python_float(data: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(data).ok()?.trim();
    let text = without_digit_separators(text)?;
    let lowered = text.to_ascii_lowercase();
    let unsigned = lowered.trim_start_matches(['+', '-']);
    if unsigned.len() + 1 < lowered.len() {
        return None;
    }
    if matches!(unsigned, "inf" | "infinity" | "nan") {
        return lowered.parse().ok();
    }
    if !unsigned
        .bytes()
        .all(|byte| byte.is_ascii_digit() || matches!(byte, b'.' | b'e' | b'+' | b'-'))
    {
        return None;
    }
    lowered.parse().ok()
}

pub fn python_int(data: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(data).ok()?.trim();
    let text = without_digit_separators(text)?;
    let (negative, digits) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text.as_str()),
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let magnitude: i128 = digits.parse().ok()?;
    i64::try_from(if negative { -magnitude } else { magnitude }).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_floats_like_python_repr() {
        let cases = [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (2.5, "2.5"),
            (3.5, "3.5"),
            (1e-10, "1e-10"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.5e16, "1.5e+16"),
            (123456789.125, "123456789.125"),
            (0.1, "0.1"),
            (1e100, "1e+100"),
            (-1.25e-7, "-1.25e-07"),
            (5e-324, "5e-324"),
            (1.7976931348623157e308, "1.7976931348623157e+308"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
            (f64::NAN, "nan"),
            (1125899906842624.5, "1125899906842624.5"),
            (12345678901234567.0, "1.2345678901234568e+16"),
            (f64::from_bits(0x430e_1c6d_958d_7b72), "1059438285926254.2"),
            (f64::from_bits(0x42d0_f984_3583_ede8), "74655404003255.62"),
            (f64::from_bits(3), "1.5e-323"),
            ((1u64 << 60) as f64, "1.152921504606847e+18"),
        ];
        for (value, expected) in cases {
            assert_eq!(float_repr(value), expected, "{value:?}");
        }
    }

    #[test]
    fn parses_numbers_like_python() {
        assert_eq!(python_float(b" 1.5 "), Some(1.5));
        assert_eq!(python_float(b"1_000.5"), Some(1000.5));
        assert_eq!(python_float(b"-inf"), Some(f64::NEG_INFINITY));
        assert!(python_float(b"nan").is_some_and(f64::is_nan));
        assert_eq!(python_float(b"1e-10"), Some(1e-10));
        assert_eq!(python_float(b"1__0"), None);
        assert_eq!(python_float(b"--1"), None);
        assert_eq!(python_float(b"0x10"), None);
        assert_eq!(python_int(b" 42\n"), Some(42));
        assert_eq!(python_int(b"-0"), Some(0));
        assert_eq!(python_int(b"+7"), Some(7));
        assert_eq!(python_int(b"1.0"), None);
        assert_eq!(python_int(b""), None);
    }

    #[test]
    fn represents_bytes_like_python() {
        assert_eq!(bytes_repr(b"cas"), "b'cas'");
        assert_eq!(bytes_repr(b"clock\xff"), "b'clock\\xff'");
        assert_eq!(bytes_repr(b"it's"), "b\"it's\"");
        assert_eq!(bytes_repr(b"'\""), "b'\\'\"'");
        assert_eq!(bytes_repr(b"\x00\t\\"), "b'\\x00\\t\\\\'");
    }

    #[test]
    fn compares_properties_as_dictionaries() {
        let data = |text: &'static str| Reply::Data(Bytes::from_static(text.as_bytes()));
        let left = Properties::from_list(&[
            data("a"),
            data("1"),
            data("b"),
            data("2"),
            data("a"),
            data("3"),
        ])
        .unwrap();
        let right = Properties::from_list(&[data("b"), data("2"), data("a"), data("3")]).unwrap();
        assert_eq!(left, right);
        assert_eq!(left.keys().next(), Some(&data("a")));
        assert!(Properties::from_list(&[data("a")]).is_err());
        assert_eq!(Score(-0.0), Score(0.0));
        assert_ne!(Score(f64::NAN), Score(f64::NAN));
        assert_eq!(HexFloat::new(f64::NAN), HexFloat::new(-f64::NAN));
        assert_ne!(HexFloat::new(-0.0), HexFloat::new(0.0));
    }
}
