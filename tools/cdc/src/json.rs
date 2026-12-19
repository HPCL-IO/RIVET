use sha2::{Digest, Sha256};
use std::fmt::Write;

pub fn quote(text: &str, out: &mut String) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            ' '..='~' => out.push(character),
            _ => {
                let mut units = [0u16; 2];
                for unit in character.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
        }
    }
    out.push('"');
}

pub fn integer(value: impl std::fmt::Display, out: &mut String) {
    let _ = write!(out, "{value}");
}

pub fn sha256_hex(data: &[u8]) -> String {
    let mut text = String::with_capacity(64);
    for byte in Sha256::digest(data) {
        let _ = write!(text, "{byte:02x}");
    }
    text
}

#[derive(Clone, Copy)]
pub enum Part<'a> {
    Text(&'a str),
    Integer(i64),
}

pub fn spaced_list(parts: &[Part<'_>]) -> String {
    let mut text = String::from("[");
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            text.push_str(", ");
        }
        match part {
            Part::Text(value) => quote(value, &mut text),
            Part::Integer(value) => integer(value, &mut text),
        }
    }
    text.push(']');
    text
}

pub fn digest(parts: &[Part<'_>]) -> String {
    sha256_hex(spaced_list(parts).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quoted(text: &str) -> String {
        let mut out = String::new();
        quote(text, &mut out);
        out
    }

    #[test]
    fn escapes_like_python_ensure_ascii() {
        assert_eq!(quoted("plain/text"), r#""plain/text""#);
        assert_eq!(quoted("q\"b\\n\n\r\t\u{8}\u{c}"), r#""q\"b\\n\n\r\t\b\f""#);
        assert_eq!(quoted("\u{0}\u{1f}\u{7f}"), r#""\u0000\u001f\u007f""#);
        assert_eq!(quoted("caf\u{e9} \u{2713}"), r#""caf\u00e9 \u2713""#);
        assert_eq!(quoted("\u{1f600}"), r#""\ud83d\ude00""#);
        assert_eq!(quoted("\u{fffd}"), r#""\ufffd""#);
    }

    #[test]
    fn spaced_list_matches_default_separators() {
        let text = spaced_list(&[Part::Text("a"), Part::Integer(-3), Part::Text("b")]);
        assert_eq!(text, r#"["a", -3, "b"]"#);
    }
}
