mod catalogue;
mod keys;
mod node;
mod options;
mod peers;
mod service;
mod state;
mod storage;
mod transactions;
mod volume;

pub use catalogue::{Catalogue, Delivery};
pub use keys::{SLOTS, crc16, hash_tag, slot};
pub use node::{Cut, Member, Shards, load_members, member_id};
pub use options::Options;
pub use peers::{CUT_CHANGED, Peers, cut_changed, is_cut_changed};
pub use service::{Connection, Service};
pub use state::{State, Transfer};
pub use storage::Storage;
pub use volume::{Entry, Row, StorageFailure, Volume, is_storage_failure};

use crate::{Error, Result};
use aws_lc_rs::digest;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn hex(data: &[u8]) -> String {
    data.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, data).as_ref())
}

pub fn sha1_hex(data: &[u8]) -> String {
    hex(digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, data).as_ref())
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

pub fn bytes_repr(raw: &[u8]) -> String {
    let quote = if raw.contains(&b'\'') && !raw.contains(&b'"') {
        '"'
    } else {
        '\''
    };
    let mut out = format!("b{quote}");
    for &byte in raw {
        match byte {
            b'\\' => out.push_str("\\\\"),
            b'\t' => out.push_str("\\t"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            byte if char::from(byte) == quote => {
                out.push('\\');
                out.push(quote);
            }
            0x20..=0x7e => out.push(char::from(byte)),
            byte => out.push_str(&format!("\\x{byte:02x}")),
        }
    }
    out.push(quote);
    out
}

pub fn parse_int(raw: &[u8]) -> Result<i128> {
    let invalid = || {
        Error::invalid(format!(
            "invalid literal for int() with base 10: {}",
            bytes_repr(raw)
        ))
    };
    let blank = |byte: &u8| matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c);
    let start = raw.iter().position(|b| !blank(b)).unwrap_or(raw.len());
    let end = raw.iter().rposition(|b| !blank(b)).map_or(start, |n| n + 1);
    let text = &raw[start..end];
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, text),
    };
    if digits.is_empty()
        || !digits[0].is_ascii_digit()
        || !digits[digits.len() - 1].is_ascii_digit()
        || digits.windows(2).any(|pair| pair == b"__")
        || !digits.iter().all(|b| b.is_ascii_digit() || *b == b'_')
    {
        return Err(invalid());
    }
    let magnitude = digits
        .iter()
        .filter(|b| b.is_ascii_digit())
        .fold(0i128, |n, digit| {
            n.saturating_mul(10)
                .saturating_add(i128::from(digit - b'0'))
        });
    Ok(if negative { -magnitude } else { magnitude })
}

pub fn is_digits(raw: &[u8]) -> bool {
    !raw.is_empty() && raw.iter().all(u8::is_ascii_digit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_integers_like_python_int() {
        assert_eq!(parse_int(b"42").unwrap(), 42);
        assert_eq!(parse_int(b" -7\n").unwrap(), -7);
        assert_eq!(parse_int(b"+1_000").unwrap(), 1000);
        assert_eq!(parse_int(b"007").unwrap(), 7);
        assert_eq!(
            parse_int(b"99999999999999999999999999999999999999999999").unwrap(),
            i128::MAX
        );
        for bad in [
            &b""[..],
            b"x",
            b"1_",
            b"_1",
            b"1__0",
            b"--1",
            b"1.5",
            b" ",
            b"0x10",
        ] {
            assert!(parse_int(bad).is_err(), "{bad:?}");
        }
        assert_eq!(
            parse_int(b"a'b").unwrap_err().reply(),
            b"-ERR invalid literal for int() with base 10: b\"a'b\"\r\n"
        );
        assert_eq!(
            parse_int(b"\x00z\\").unwrap_err().reply(),
            b"-ERR invalid literal for int() with base 10: b'\\x00z\\\\'\r\n"
        );
    }

    #[test]
    fn recognises_ascii_digit_strings() {
        assert!(is_digits(b"0123"));
        assert!(!is_digits(b""));
        assert!(!is_digits(b"+1"));
        assert!(!is_digits(b"1 "));
    }

    #[test]
    fn hashes_identifiers_like_hashlib() {
        assert_eq!(sha1_hex(b"0"), "b6589fc6ab0dc82cf12099d1c2d40ab994e8410c");
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(hex(&[0, 15, 255]), "000fff");
        assert!(now_ms() > 1_700_000_000_000);
    }
}
