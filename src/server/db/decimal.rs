use super::Result;
use bytes::Bytes;
use num_bigint::BigUint;
use rustc_apfloat::{Float, Round, Status, ieee::X87DoubleExtended};

fn parse(bytes: &[u8]) -> Result<X87DoubleExtended> {
    const INVALID: &str = "ERR value is not a valid float";
    if bytes.len() >= 5120 {
        return Err(INVALID);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| INVALID)?;
    let n = X87DoubleExtended::from_str_r(text, Round::NearestTiesToEven).map_err(|_| INVALID)?;
    if !n.value.is_finite() || n.value.is_zero() && n.status.contains(Status::UNDERFLOW) {
        return Err(INVALID);
    }
    Ok(n.value)
}

pub(super) fn add_float(old: Option<&Bytes>, delta: &Bytes) -> Result<Bytes> {
    let old = old
        .map(|v| parse(v))
        .transpose()?
        .unwrap_or(X87DoubleExtended::ZERO);
    if [
        b"inf".as_slice(),
        b"+inf",
        b"-inf",
        b"infinity",
        b"+infinity",
        b"-infinity",
    ]
    .iter()
    .any(|s| delta.eq_ignore_ascii_case(s))
    {
        return Err("ERR increment would produce NaN or Infinity");
    }
    let sum = (old + parse(delta)?).value;
    if !sum.is_finite() {
        return Err("ERR increment would produce NaN or Infinity");
    }
    let bits = sum.to_bits();
    let shift = (((bits >> 64) & 0x7fff) as i32).max(1) - 16383 - 63;
    let scaled = u128::from(bits as u64) * 100_000_000_000_000_000;
    let integer = if shift >= 0 {
        BigUint::from(scaled) << shift as usize
    } else if shift <= -128 {
        BigUint::default()
    } else {
        let divisor = 1u128 << -shift;
        let (q, r) = (scaled / divisor, scaled % divisor);
        BigUint::from(q + u128::from(r > divisor / 2 || r == divisor / 2 && q % 2 != 0))
    };
    if integer == BigUint::default() {
        return Ok(Bytes::from_static(b"0"));
    }
    let mut digits = integer.to_str_radix(10);
    if digits.len() <= 17 {
        digits = format!("{digits:0>18}");
    }
    digits.insert(digits.len() - 17, '.');
    let mut result = digits
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_owned();
    if sum.is_negative() {
        result.insert(0, '-');
    }
    Ok(result.into())
}
