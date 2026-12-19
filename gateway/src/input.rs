use crate::failure::Failure;
use base64::Engine;
use rivet_wire::rvt1::{MAX_ARGS, MAX_FRAME};

pub const SESSION_COMMANDS: [&str; 17] = [
    "AUTH",
    "HELLO",
    "QUIT",
    "SELECT",
    "CLIENT",
    "MONITOR",
    "SUBSCRIBE",
    "PSUBSCRIBE",
    "SSUBSCRIBE",
    "UNSUBSCRIBE",
    "PUNSUBSCRIBE",
    "SUNSUBSCRIBE",
    "MULTI",
    "EXEC",
    "DISCARD",
    "WATCH",
    "UNWATCH",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credentials {
    pub user: Vec<u8>,
    pub password: Vec<u8>,
}

impl Credentials {
    pub fn pair(&self) -> (&[u8], &[u8]) {
        (&self.user, &self.password)
    }
}

pub fn encode_base64(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(data)
}

fn sextet(symbol: u8) -> Option<u32> {
    Some(match symbol {
        b'A'..=b'Z' => symbol - b'A',
        b'a'..=b'z' => symbol - b'a' + 26,
        b'0'..=b'9' => symbol - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    } as u32)
}

pub fn decode_base64(text: &[u8]) -> Result<Vec<u8>, String> {
    let mut output = Vec::with_capacity(text.len() / 4 * 3 + 2);
    if text.first() == Some(&b'=') {
        return Err("Leading padding not allowed".to_owned());
    }
    let mut position = 0;
    let mut leftover = 0u32;
    let mut pads = 0;
    let mut padding = false;
    for (index, &symbol) in text.iter().enumerate() {
        if symbol == b'=' {
            padding = true;
            if position >= 2 {
                pads += 1;
                if position + pads >= 4 {
                    if index + 1 < text.len() {
                        return Err("Excess data after padding".to_owned());
                    }
                    return Ok(output);
                }
            }
            continue;
        }
        let Some(value) = sextet(symbol) else {
            return Err("Only base64 data is allowed".to_owned());
        };
        if padding {
            return Err("Discontinuous padding not allowed".to_owned());
        }
        pads = 0;
        match position {
            0 => {
                leftover = value;
                position = 1;
            }
            1 => {
                output.push(((leftover << 2) | (value >> 4)) as u8);
                leftover = value & 0x0f;
                position = 2;
            }
            2 => {
                output.push(((leftover << 4) | (value >> 2)) as u8);
                leftover = value & 0x03;
                position = 3;
            }
            _ => {
                output.push(((leftover << 6) | value) as u8);
                position = 0;
            }
        }
    }
    match position {
        0 => Ok(output),
        1 => Err(format!(
            "Invalid base64-encoded string: number of data characters ({}) cannot be 1 more than a multiple of 4",
            output.len() / 3 * 4 + 1
        )),
        _ => Err("Incorrect padding".to_owned()),
    }
}

pub fn strict_base64(text: &[u8]) -> Option<Vec<u8>> {
    decode_base64(text).ok()
}

pub fn binary(text: &str) -> Result<Vec<u8>, Failure> {
    strict_base64(text.as_bytes()).ok_or_else(|| Failure::input("expected a base64 string"))
}

pub fn credentials(header: Option<&[u8]>) -> Result<Option<Credentials>, Failure> {
    let Some(header) = header else {
        return Ok(None);
    };
    let Some(space) = header.iter().position(|&byte| byte == b' ') else {
        return Err(Failure::input("expected HTTP Basic credentials"));
    };
    if !header[..space].eq_ignore_ascii_case(b"basic") {
        return Err(Failure::input("expected HTTP Basic credentials"));
    }
    let decoded = strict_base64(&header[space + 1..])
        .ok_or_else(|| Failure::input("expected a base64 string"))?;
    let colon = decoded
        .iter()
        .position(|&byte| byte == b':')
        .ok_or_else(|| Failure::input("invalid HTTP Basic credentials"))?;
    Ok(Some(Credentials {
        user: decoded[..colon].to_vec(),
        password: decoded[colon + 1..].to_vec(),
    }))
}

pub fn checked(name: &str) -> Result<(), Failure> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(Failure::input("invalid command name"));
    }
    if SESSION_COMMANDS.contains(&name.to_ascii_uppercase().as_str()) {
        return Err(Failure::input(
            "this command requires a persistent protocol session",
        ));
    }
    Ok(())
}

pub fn validate_frame(name: &str, args: &[impl AsRef<[u8]>]) -> Result<(), Failure> {
    let size = 7 + name.len() + args.iter().map(|arg| 4 + arg.as_ref().len()).sum::<usize>();
    if args.len() > MAX_ARGS || size > MAX_FRAME {
        return Err(Failure::input("command exceeds the native frame limit"));
    }
    Ok(())
}

fn accumulate(digits: &str) -> Option<i128> {
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
        || !digits
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'_')
    {
        return None;
    }
    Some(
        digits
            .bytes()
            .filter(u8::is_ascii_digit)
            .fold(0i128, |value, digit| {
                value
                    .saturating_mul(10)
                    .saturating_add(i128::from(digit - b'0'))
            }),
    )
}

fn signed(text: &str) -> (bool, &str) {
    match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    }
}

pub fn lax_integer(text: &str) -> Option<i128> {
    let (negative, unsigned) = signed(text.trim());
    let whole = match unsigned.split_once('.') {
        Some((whole, fraction)) => {
            if fraction.is_empty() || !fraction.bytes().all(|byte| byte == b'0') {
                return None;
            }
            whole
        }
        None => unsigned,
    };
    let value = accumulate(whole)?;
    Some(if negative { -value } else { value })
}

pub fn python_integer(text: &str) -> Option<i128> {
    let trimmed = text.trim_matches(|symbol: char| {
        matches!(
            symbol,
            ' ' | '\t' | '\n' | '\x0b' | '\x0c' | '\r' | '\x1c' | '\x1d' | '\x1e' | '\x1f'
        )
    });
    let (negative, unsigned) = signed(trimmed);
    let value = accumulate(unsigned)?;
    Some(if negative { -value } else { value })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(result: Result<impl std::fmt::Debug, Failure>) -> String {
        result.unwrap_err().message()
    }

    #[test]
    fn decodes_base64_like_python_strict_mode() {
        let accepted: [(&str, &[u8]); 15] = [
            ("", b""),
            ("AB==", b"\x00"),
            ("ABC=", b"\x00\x10"),
            ("ABCD", b"\x00\x10\x83"),
            ("ABCD=", b"\x00\x10\x83"),
            ("ABCD==", b"\x00\x10\x83"),
            ("ABCDEF==", b"\x00\x10\x83\x10"),
            ("ABCDEFG=", b"\x00\x10\x83\x10Q"),
            ("YR==", b"a"),
            ("YWE=", b"aa"),
            ("YWF=", b"aa"),
            ("QUJD", b"ABC"),
            ("Zm9vYg==", b"foob"),
            ("Zm9vYmE=", b"fooba"),
            ("AP8=", b"\x00\xff"),
        ];
        for (text, expected) in accepted {
            assert_eq!(
                strict_base64(text.as_bytes()).as_deref(),
                Some(expected),
                "{text}"
            );
        }
        let rejected = [
            "=",
            "==",
            "A",
            "A=",
            "A==",
            "AB",
            "AB=",
            "AB===",
            "ABC",
            "ABC==",
            "ABCDE",
            "ABCDE=",
            "ABCDEF",
            "ABCDEF=",
            "ABCDEFG==",
            "=A",
            "A=B",
            "ABCD=A",
            "YW Jj",
            "YQ!=",
            "é",
            "YQ==\n",
        ];
        for text in rejected {
            assert_eq!(strict_base64(text.as_bytes()), None, "{text}");
        }
    }

    #[test]
    fn reports_base64_errors_like_binascii() {
        let cases = [
            ("abc", "Incorrect padding"),
            ("ab=c", "Discontinuous padding not allowed"),
            ("=abc", "Leading padding not allowed"),
            (
                "abcde",
                "Invalid base64-encoded string: number of data characters (5) cannot be 1 more than a multiple of 4",
            ),
            (
                "a===",
                "Invalid base64-encoded string: number of data characters (1) cannot be 1 more than a multiple of 4",
            ),
            ("ab cd", "Only base64 data is allowed"),
            ("abc=d===", "Excess data after padding"),
            ("ab==cd==", "Excess data after padding"),
        ];
        for (text, message) in cases {
            assert_eq!(
                decode_base64(text.as_bytes()).unwrap_err(),
                message,
                "{text}"
            );
        }
        assert_eq!(decode_base64(b"abcd=").unwrap(), b"i\xb7\x1d");
        assert_eq!(decode_base64(b"abcd==").unwrap(), b"i\xb7\x1d");
        assert_eq!(decode_base64(b"ab==").unwrap(), b"i");
    }

    #[test]
    fn encodes_base64_with_padding() {
        assert_eq!(encode_base64(b"\x00\xff"), "AP8=");
        assert_eq!(encode_base64(b"new"), "bmV3");
        assert_eq!(encode_base64(b""), "");
    }

    #[test]
    fn parses_basic_credentials() {
        let token = format!("Basic {}", encode_base64(b"default:test:password"));
        let parsed = credentials(Some(token.as_bytes())).unwrap().unwrap();
        assert_eq!(parsed.pair(), (&b"default"[..], &b"test:password"[..]));
        let lower = format!("bAsIc {}", encode_base64(b":"));
        let empty = credentials(Some(lower.as_bytes())).unwrap().unwrap();
        assert_eq!(empty.pair(), (&b""[..], &b""[..]));
        assert_eq!(credentials(None).unwrap(), None);
    }

    #[test]
    fn rejects_malformed_credentials() {
        let cases: [(&[u8], &str); 7] = [
            (b"", "expected HTTP Basic credentials"),
            (b"Basic", "expected HTTP Basic credentials"),
            (b"Bearer token", "expected HTTP Basic credentials"),
            (b"Basic\tZGVmYXVsdDpw", "expected HTTP Basic credentials"),
            (b"Basic !!", "expected a base64 string"),
            (b"Basic  ZGVmYXVsdDpw", "expected a base64 string"),
            (b"Basic bm9jb2xvbg==", "invalid HTTP Basic credentials"),
        ];
        for (header, expected) in cases {
            assert_eq!(message(credentials(Some(header))), expected);
        }
    }

    #[test]
    fn validates_command_names() {
        for name in ["GET", "get", "JSON.SET", "x-y_z", "A1"] {
            assert!(checked(name).is_ok(), "{name}");
        }
        for name in ["", "GE T", "GÉT", "GET\n", "a/b"] {
            assert_eq!(message(checked(name)), "invalid command name", "{name}");
        }
        for name in SESSION_COMMANDS
            .iter()
            .map(|n| n.to_string())
            .chain(["multi".into(), "Select".into()])
        {
            assert_eq!(
                message(checked(&name)),
                "this command requires a persistent protocol session"
            );
        }
    }

    #[test]
    fn validates_frame_size() {
        let fits = vec![0u8; MAX_FRAME - 7 - 4 - 4];
        assert!(validate_frame("ECHO", &[&fits]).is_ok());
        let over = vec![0u8; MAX_FRAME - 7 - 4 - 3];
        assert_eq!(
            message(validate_frame("ECHO", &[&over])),
            "command exceeds the native frame limit"
        );
        let many = vec![b"x"; MAX_ARGS + 1];
        assert!(validate_frame("MGET", &many).is_err());
        assert!(validate_frame("MGET", &many[..MAX_ARGS]).is_ok());
    }

    #[test]
    fn parses_integers_like_pydantic() {
        let cases = [
            ("1", Some(1)),
            (" 1 ", Some(1)),
            ("+1", Some(1)),
            ("-1", Some(-1)),
            ("1_0", Some(10)),
            ("1.0", Some(1)),
            ("1.00", Some(1)),
            ("-1.0", Some(-1)),
            ("1_000.0", Some(1000)),
            ("\t3\n", Some(3)),
            ("\u{a0}5", Some(5)),
            ("007", Some(7)),
            ("-0", Some(0)),
            ("99999999999999999999", Some(99999999999999999999)),
            ("1__0", None),
            ("_1", None),
            ("1_", None),
            ("1.", None),
            ("1.5", None),
            ("1e0", None),
            ("0x10", None),
            ("", None),
            ("  ", None),
            ("1 0", None),
            ("+-1", None),
            (".0", None),
            ("1.0_0", None),
            ("5\x1c", None),
            ("abc", None),
        ];
        for (text, expected) in cases {
            assert_eq!(lax_integer(text), expected, "{text:?}");
        }
        assert_eq!(lax_integer(&"9".repeat(60)), Some(i128::MAX));
    }

    #[test]
    fn parses_integers_like_python_int() {
        assert_eq!(python_integer("123"), Some(123));
        assert_eq!(python_integer(" -4\x1c"), Some(-4));
        assert_eq!(python_integer("1_000"), Some(1000));
        assert_eq!(python_integer("1.0"), None);
        assert_eq!(python_integer("1.5M"), None);
        assert_eq!(python_integer(""), None);
    }
}
