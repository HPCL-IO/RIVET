pub const MAX_NUMBER: u64 = u64::MAX;
pub const MAX_FLAGS: u64 = u32::MAX as u64;

pub fn number(raw: &[u8], maximum: u64) -> Option<u64> {
    if raw.is_empty() || raw.len() > 20 || !raw.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = raw
        .iter()
        .fold(0u128, |total, digit| total * 10 + u128::from(digit - b'0'));
    u64::try_from(value).ok().filter(|value| *value <= maximum)
}

pub fn ttl(raw: &[u8]) -> Option<i64> {
    match raw.strip_prefix(b"-") {
        Some(magnitude) => number(magnitude, MAX_NUMBER).map(|_| -1),
        None => number(raw, MAX_FLAGS).map(|seconds| seconds as i64),
    }
}

pub fn python_int(raw: &[u8]) -> Option<i128> {
    let trimmed = raw.trim_ascii();
    let (negative, digits) = match trimmed.first() {
        Some(b'-') => (true, &trimmed[1..]),
        Some(b'+') => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    if digits.is_empty()
        || !digits.first().is_some_and(u8::is_ascii_digit)
        || !digits.last().is_some_and(u8::is_ascii_digit)
        || digits.windows(2).any(|pair| pair == b"__")
    {
        return None;
    }
    let mut value: i128 = 0;
    for &digit in digits {
        match digit {
            b'_' => {}
            b'0'..=b'9' => {
                value = value
                    .saturating_mul(10)
                    .saturating_add(i128::from(digit - b'0'))
            }
            _ => return None,
        }
    }
    Some(if negative { -value } else { value })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_follow_the_python_digit_rules() {
        assert_eq!(number(b"0", MAX_NUMBER), Some(0));
        assert_eq!(number(b"18446744073709551615", MAX_NUMBER), Some(u64::MAX));
        assert_eq!(number(b"18446744073709551616", MAX_NUMBER), None);
        assert_eq!(number(b"99999999999999999999", MAX_NUMBER), None);
        assert_eq!(number(b"000000000000000000001", MAX_NUMBER), None);
        assert_eq!(number(b"00000000000000000001", MAX_NUMBER), Some(1));
        assert_eq!(number(b"", MAX_NUMBER), None);
        assert_eq!(number(b"+1", MAX_NUMBER), None);
        assert_eq!(number(b"1 ", MAX_NUMBER), None);
        assert_eq!(number(b"4294967295", MAX_FLAGS), Some(4294967295));
        assert_eq!(number(b"4294967296", MAX_FLAGS), None);
        assert_eq!(number(b"1048577", 1 << 20), None);
    }

    #[test]
    fn ttl_maps_negative_values_to_immediate_expiry() {
        assert_eq!(ttl(b"0"), Some(0));
        assert_eq!(ttl(b"-1"), Some(-1));
        assert_eq!(ttl(b"-99999"), Some(-1));
        assert_eq!(ttl(b"-"), None);
        assert_eq!(ttl(b"--1"), None);
        assert_eq!(ttl(b"4294967295"), Some(4294967295));
        assert_eq!(ttl(b"4294967296"), None);
    }

    #[test]
    fn python_int_accepts_signs_spaces_and_underscores() {
        assert_eq!(python_int(b" 12 "), Some(12));
        assert_eq!(python_int(b"-7"), Some(-7));
        assert_eq!(python_int(b"+7"), Some(7));
        assert_eq!(python_int(b"1_000"), Some(1000));
        assert_eq!(python_int(b"1__0"), None);
        assert_eq!(python_int(b"_1"), None);
        assert_eq!(python_int(b"1_"), None);
        assert_eq!(python_int(b""), None);
        assert_eq!(python_int(b"0x10"), None);
        assert_eq!(python_int(b"1.5"), None);
    }
}
