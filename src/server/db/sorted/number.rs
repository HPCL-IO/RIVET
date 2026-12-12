use super::{Result, eq};

const INVALID: &str = "ERR value is not a valid float";

pub(in crate::server::db) fn score(raw: &[u8]) -> Result<f64> {
    let negative = raw.starts_with(b"-");
    let magnitude = raw
        .strip_prefix(b"-")
        .or_else(|| raw.strip_prefix(b"+"))
        .unwrap_or(raw);
    if magnitude.starts_with(b"0x") || magnitude.starts_with(b"0X") {
        return hexadecimal(&magnitude[2..]).map(|v| if negative { -v } else { v });
    }
    let number: f64 = std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(INVALID)?;
    if number.is_nan()
        || number.is_infinite() && !eq(magnitude, b"inf") && !eq(magnitude, b"infinity")
    {
        return Err(INVALID);
    }
    if number == 0.0
        && magnitude
            .iter()
            .take_while(|b| !matches!(b, b'e' | b'E'))
            .any(|b| matches!(b, b'1'..=b'9'))
    {
        return Err(INVALID);
    }
    Ok(if number == 0.0 { 0.0 } else { number })
}

fn hexadecimal(raw: &[u8]) -> Result<f64> {
    let mut parts = raw.splitn(2, |b| matches!(b, b'p' | b'P'));
    let mantissa = parts.next().unwrap();
    let mut exponent = 0i64;
    if let Some(raw_exp) = parts.next() {
        let digits = raw_exp
            .strip_prefix(b"-")
            .or_else(|| raw_exp.strip_prefix(b"+"))
            .unwrap_or(raw_exp);
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return Err(INVALID);
        }
        for digit in digits {
            exponent = exponent
                .saturating_mul(10)
                .saturating_add((digit - b'0') as i64);
        }
        if raw_exp.starts_with(b"-") {
            exponent = -exponent;
        }
    }
    let mut prefix = 0u64;
    let mut length = 0i64;
    let mut fraction = 0i64;
    let mut tail = false;
    let mut dot = false;
    let mut seen_digit = false;
    for &b in mantissa {
        if b == b'.' && !dot {
            dot = true;
            continue;
        }
        let digit = (b as char).to_digit(16).ok_or(INVALID)? as u64;
        seen_digit = true;
        fraction += i64::from(dot);
        if digit == 0 && length == 0 {
            continue;
        }
        length += 1;
        if length <= 16 {
            prefix = (prefix << 4) | digit;
        } else {
            tail |= digit != 0;
        }
    }
    if !seen_digit {
        return Err(INVALID);
    }
    if prefix == 0 {
        return Ok(0.0);
    }
    let shift = prefix.leading_zeros();
    let top = prefix << shift;
    exponent = exponent
        .saturating_add(63 - shift as i64 + 4 * (length.saturating_sub(16).max(0) - fraction));
    if !(-1075..=1023).contains(&exponent) {
        return Err(INVALID);
    }
    let bits = (exponent + 1075).min(53) as u32;
    let mut rounded = top.checked_shr(64 - bits).unwrap_or(0);
    let halfway = 1u64 << (63 - bits);
    if top & halfway != 0 && (rounded & 1 != 0 || top & (halfway - 1) != 0 || tail) {
        rounded += 1;
    }
    let encoded = if exponent < -1022 {
        rounded
    } else {
        (((exponent + 1022) as u64) << 52) + rounded
    };
    let value = f64::from_bits(encoded);
    if value == 0.0 || value.is_infinite() {
        Err(INVALID)
    } else {
        Ok(value)
    }
}
