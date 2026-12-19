use crate::{
    error::{Result, invalid},
    reply::float_repr,
};
use std::collections::HashMap;

const DEPTH_LIMIT: usize = 1000;
const INTEGER_DIGIT_LIMIT: usize = 4300;
const BYTE_ORDER_MARK: &[u8] = b"\xef\xbb\xbf";

enum Node {
    Null,
    Bool(bool),
    Integer(String),
    Float(f64),
    Text(String),
    Array(Vec<Node>),
    Object(Vec<(String, Node)>),
}

struct Parser<'a> {
    text: &'a str,
    bytes: &'a [u8],
    position: usize,
}

fn failure(message: &str, position: usize) -> crate::error::Error {
    invalid(format!("{message}: char {position}"))
}

impl Parser<'_> {
    fn skip_whitespace(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.bytes.get(self.position) {
            self.position += 1;
        }
    }

    fn starts_with(&self, literal: &str) -> bool {
        self.text[self.position..].starts_with(literal)
    }

    fn value(&mut self, depth: usize) -> Result<Node> {
        if depth > DEPTH_LIMIT {
            return Err(invalid(
                "maximum recursion depth exceeded while decoding a JSON document",
            ));
        }
        let Some(&first) = self.bytes.get(self.position) else {
            return Err(failure("Expecting value", self.position));
        };
        match first {
            b'"' => Ok(Node::Text(self.string()?)),
            b'{' => self.object(depth),
            b'[' => self.array(depth),
            b'n' if self.starts_with("null") => {
                self.position += 4;
                Ok(Node::Null)
            }
            b't' if self.starts_with("true") => {
                self.position += 4;
                Ok(Node::Bool(true))
            }
            b'f' if self.starts_with("false") => {
                self.position += 5;
                Ok(Node::Bool(false))
            }
            b'N' if self.starts_with("NaN") => {
                self.position += 3;
                Ok(Node::Float(f64::NAN))
            }
            b'I' if self.starts_with("Infinity") => {
                self.position += 8;
                Ok(Node::Float(f64::INFINITY))
            }
            b'-' if self.starts_with("-Infinity") => {
                self.position += 9;
                Ok(Node::Float(f64::NEG_INFINITY))
            }
            b'-' | b'0'..=b'9' => self.number(),
            _ => Err(failure("Expecting value", self.position)),
        }
    }

    fn digits(&mut self) -> usize {
        let start = self.position;
        while self
            .bytes
            .get(self.position)
            .is_some_and(u8::is_ascii_digit)
        {
            self.position += 1;
        }
        self.position - start
    }

    fn number(&mut self) -> Result<Node> {
        let start = self.position;
        if self.bytes[self.position] == b'-' {
            self.position += 1;
        }
        match self.bytes.get(self.position) {
            Some(b'0') => self.position += 1,
            Some(b'1'..=b'9') => {
                self.digits();
            }
            _ => return Err(failure("Expecting value", start)),
        }
        let integer_end = self.position;
        let mut is_float = false;
        if self.bytes.get(self.position) == Some(&b'.')
            && self
                .bytes
                .get(self.position + 1)
                .is_some_and(u8::is_ascii_digit)
        {
            self.position += 1;
            self.digits();
            is_float = true;
        }
        if let Some(b'e' | b'E') = self.bytes.get(self.position) {
            let mark = self.position;
            self.position += 1;
            if let Some(b'+' | b'-') = self.bytes.get(self.position) {
                self.position += 1;
            }
            if self.digits() == 0 {
                self.position = mark;
            } else {
                is_float = true;
            }
        }
        let literal = &self.text[start..self.position];
        if is_float {
            let value: f64 = literal
                .parse()
                .map_err(|_| failure("Invalid number", start))?;
            return Ok(Node::Float(value));
        }
        let digits = literal.trim_start_matches('-');
        if digits.len() > INTEGER_DIGIT_LIMIT {
            return Err(invalid(format!(
                "Exceeds the limit ({INTEGER_DIGIT_LIMIT} digits) for integer string conversion"
            )));
        }
        let normalized = if digits == "0" {
            "0".to_owned()
        } else {
            self.text[start..integer_end].to_owned()
        };
        Ok(Node::Integer(normalized))
    }

    fn hex_unit(&mut self) -> Result<u32> {
        let start = self.position;
        let digits = self
            .bytes
            .get(start..start + 4)
            .filter(|digits| digits.iter().all(u8::is_ascii_hexdigit))
            .ok_or_else(|| failure("Invalid \\uXXXX escape", start.saturating_sub(1)))?;
        self.position += 4;
        let text =
            std::str::from_utf8(digits).map_err(|_| failure("Invalid \\uXXXX escape", start))?;
        u32::from_str_radix(text, 16).map_err(|_| failure("Invalid \\uXXXX escape", start))
    }

    fn string(&mut self) -> Result<String> {
        let begin = self.position;
        self.position += 1;
        let mut out = String::new();
        loop {
            let chunk_start = self.position;
            while let Some(&byte) = self.bytes.get(self.position) {
                if byte == b'"' || byte == b'\\' || byte < 0x20 {
                    break;
                }
                self.position += 1;
            }
            out.push_str(&self.text[chunk_start..self.position]);
            let Some(&byte) = self.bytes.get(self.position) else {
                return Err(failure("Unterminated string starting at", begin));
            };
            match byte {
                b'"' => {
                    self.position += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.position += 1;
                    let Some(&escape) = self.bytes.get(self.position) else {
                        return Err(failure("Unterminated string starting at", begin));
                    };
                    self.position += 1;
                    match escape {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let mut unit = self.hex_unit()?;
                            if (0xd800..0xdc00).contains(&unit)
                                && self.starts_with("\\u")
                                && let Some(low) =
                                    self.bytes.get(self.position + 2..self.position + 6)
                                && low.iter().all(u8::is_ascii_hexdigit)
                            {
                                let mark = self.position;
                                self.position += 2;
                                let second = self.hex_unit()?;
                                if (0xdc00..0xe000).contains(&second) {
                                    unit = 0x10000 + ((unit - 0xd800) << 10) + (second - 0xdc00);
                                } else {
                                    self.position = mark;
                                }
                            }
                            let character = char::from_u32(unit).ok_or_else(|| {
                                invalid(
                                    "'utf-8' codec can't encode a lone surrogate in a JSON string",
                                )
                            })?;
                            out.push(character);
                        }
                        _ => return Err(failure("Invalid \\escape", self.position - 2)),
                    }
                }
                _ => return Err(failure("Invalid control character at", self.position)),
            }
        }
    }

    fn array(&mut self, depth: usize) -> Result<Node> {
        self.position += 1;
        let mut items = Vec::new();
        self.skip_whitespace();
        if self.bytes.get(self.position) == Some(&b']') {
            self.position += 1;
            return Ok(Node::Array(items));
        }
        loop {
            self.skip_whitespace();
            items.push(self.value(depth + 1)?);
            self.skip_whitespace();
            match self.bytes.get(self.position) {
                Some(b',') => self.position += 1,
                Some(b']') => {
                    self.position += 1;
                    return Ok(Node::Array(items));
                }
                _ => return Err(failure("Expecting ',' delimiter", self.position)),
            }
        }
    }

    fn object(&mut self, depth: usize) -> Result<Node> {
        self.position += 1;
        let mut members: Vec<(String, Node)> = Vec::new();
        let mut positions: HashMap<String, usize> = HashMap::new();
        self.skip_whitespace();
        if self.bytes.get(self.position) == Some(&b'}') {
            self.position += 1;
            return Ok(Node::Object(members));
        }
        loop {
            self.skip_whitespace();
            if self.bytes.get(self.position) != Some(&b'"') {
                return Err(failure(
                    "Expecting property name enclosed in double quotes",
                    self.position,
                ));
            }
            let name = self.string()?;
            self.skip_whitespace();
            if self.bytes.get(self.position) != Some(&b':') {
                return Err(failure("Expecting ':' delimiter", self.position));
            }
            self.position += 1;
            self.skip_whitespace();
            let item = self.value(depth + 1)?;
            match positions.get(&name) {
                Some(&position) => members[position].1 = item,
                None => {
                    positions.insert(name.clone(), members.len());
                    members.push((name, item));
                }
            }
            self.skip_whitespace();
            match self.bytes.get(self.position) {
                Some(b',') => self.position += 1,
                Some(b'}') => {
                    self.position += 1;
                    return Ok(Node::Object(members));
                }
                _ => return Err(failure("Expecting ',' delimiter", self.position)),
            }
        }
    }
}

fn render_string(text: &str, out: &mut String) {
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
            control if (control as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", control as u32));
            }
            other => out.push(other),
        }
    }
    out.push('"');
}

fn render(node: &Node, out: &mut String) -> Result<()> {
    match node {
        Node::Null => out.push_str("null"),
        Node::Bool(true) => out.push_str("true"),
        Node::Bool(false) => out.push_str("false"),
        Node::Integer(digits) => out.push_str(digits),
        Node::Float(value) => {
            if !value.is_finite() {
                return Err(invalid(format!(
                    "Out of range float values are not JSON compliant: {}",
                    float_repr(*value)
                )));
            }
            out.push_str(&float_repr(*value));
        }
        Node::Text(text) => render_string(text, out),
        Node::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                render(item, out)?;
            }
            out.push(']');
        }
        Node::Object(members) => {
            out.push('{');
            for (index, (name, item)) in members.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                render_string(name, out);
                out.push(':');
                render(item, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

pub fn canonical(input: &[u8]) -> Result<Vec<u8>> {
    let input = input.strip_prefix(BYTE_ORDER_MARK).unwrap_or(input);
    let text = std::str::from_utf8(input).map_err(|error| {
        invalid(format!(
            "'utf-8' codec can't decode the JSON document: {error}"
        ))
    })?;
    let mut parser = Parser {
        text,
        bytes: text.as_bytes(),
        position: 0,
    };
    parser.skip_whitespace();
    let node = parser.value(0)?;
    parser.skip_whitespace();
    if parser.position != text.len() {
        return Err(failure("Extra data", parser.position));
    }
    let mut out = String::with_capacity(input.len());
    render(&node, &mut out)?;
    Ok(out.into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn normalized(input: &str) -> String {
        String::from_utf8(canonical(input.as_bytes()).unwrap()).unwrap()
    }

    #[test]
    fn matches_python_compact_dumps() {
        let cases = [
            (
                r#"{"a":[1,2.5,null],"s":"two"}"#,
                r#"{"a":[1,2.5,null],"s":"two"}"#,
            ),
            (" { \"a\" : [ 1 , 2 ] } ", r#"{"a":[1,2]}"#),
            ("[1.0, 1E2, -0, -0.0, 1e400e]", ""),
            ("[1.0,1E2,-0,-0.0,0.1]", "[1.0,100.0,0,-0.0,0.1]"),
            ("1e16", "1e+16"),
            ("1e-5", "1e-05"),
            (
                "123456789012345678901234567890",
                "123456789012345678901234567890",
            ),
            (
                r#""caf\u00e9 \ud83d\ude00 \u0001 \/ \b\f\n\r\t""#,
                "\"caf\u{e9} \u{1f600} \\u0001 / \\b\\f\\n\\r\\t\"",
            ),
            ("\"\u{7f}\u{e9}\"", "\"\u{7f}\u{e9}\""),
            (r#"{"a":1,"b":2,"a":3}"#, r#"{"a":3,"b":2}"#),
            (r#"{"\u0061":1,"a":2}"#, r#"{"a":2}"#),
            ("[]", "[]"),
            ("{}", "{}"),
            ("true", "true"),
            ("\u{feff}null", "null"),
        ];
        for (input, expected) in cases {
            if expected.is_empty() {
                assert!(canonical(input.as_bytes()).is_err(), "{input}");
            } else {
                assert_eq!(normalized(input), expected, "{input}");
            }
        }
        assert_eq!(canonical(b"\xef\xbb\xbf[1]").unwrap(), b"[1]");
    }

    #[test]
    fn rejects_documents_python_rejects() {
        for input in [
            "",
            "[1,]",
            "{\"a\" 1}",
            "[01]",
            "\"\\x\"",
            "\"a\nb\"",
            "NaN",
            "[Infinity]",
            "-Infinity",
            "1e400",
            "[1] 2",
            "\"\\ud800\"",
            "-",
            "1.",
            "{'a':1}",
            "\"abc",
        ] {
            assert!(canonical(input.as_bytes()).is_err(), "{input:?}");
        }
        assert!(canonical(b"\"\xff\"").is_err());
        assert!(canonical(&[b'['; 1200]).is_err());
        let digits = "9".repeat(INTEGER_DIGIT_LIMIT + 1);
        assert!(canonical(digits.as_bytes()).is_err());
    }
}
