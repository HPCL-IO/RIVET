pub struct Problem {
    pub message: &'static str,
    pub position: usize,
}

type Step = Result<usize, Problem>;

fn fail(message: &'static str, position: usize) -> Problem {
    Problem { message, position }
}

pub fn text(bytes: &[u8]) -> Option<String> {
    let units16 = |big: bool, body: &[u8]| -> Option<String> {
        let units = body.chunks(2).map(|pair| match (pair, big) {
            ([high, low], true) => Some(u16::from_be_bytes([*high, *low])),
            ([low, high], false) => Some(u16::from_le_bytes([*low, *high])),
            _ => None,
        });
        let units: Option<Vec<u16>> = units.collect();
        String::from_utf16(&units?).ok()
    };
    let units32 = |big: bool, body: &[u8]| -> Option<String> {
        if !body.len().is_multiple_of(4) {
            return None;
        }
        body.chunks(4)
            .map(|quad| {
                let bytes = [quad[0], quad[1], quad[2], quad[3]];
                let value = if big {
                    u32::from_be_bytes(bytes)
                } else {
                    u32::from_le_bytes(bytes)
                };
                char::from_u32(value)
            })
            .collect()
    };
    match bytes {
        [0, 0, 0xfe, 0xff, rest @ ..] => units32(true, rest),
        [0xff, 0xfe, 0, 0, rest @ ..] => units32(false, rest),
        [0xfe, 0xff, rest @ ..] => units16(true, rest),
        [0xff, 0xfe, rest @ ..] => units16(false, rest),
        [0xef, 0xbb, 0xbf, rest @ ..] => String::from_utf8(rest.to_vec()).ok(),
        [0, 0, _, _, ..] => units32(true, bytes),
        [0, _, _, _, ..] | [0, _] => units16(true, bytes),
        [_, 0, 0, 0, ..] => units32(false, bytes),
        [_, 0, _, _, ..] | [_, 0] => units16(false, bytes),
        _ => String::from_utf8(bytes.to_vec()).ok(),
    }
}

struct Scanner {
    chars: Vec<char>,
}

fn is_space(symbol: char) -> bool {
    matches!(symbol, ' ' | '\t' | '\n' | '\r')
}

impl Scanner {
    fn at(&self, index: usize) -> Option<char> {
        self.chars.get(index).copied()
    }

    fn skip_space(&self, mut index: usize) -> usize {
        while self.at(index).is_some_and(is_space) {
            index += 1;
        }
        index
    }

    fn literal(&self, index: usize, word: &str) -> bool {
        word.chars()
            .enumerate()
            .all(|(offset, symbol)| self.at(index + offset) == Some(symbol))
    }

    fn hex4(&self, start: usize) -> Option<u32> {
        (start..start + 4).try_fold(0, |value, index| {
            Some(value << 4 | self.at(index)?.to_digit(16)?)
        })
    }

    fn string(&self, start: usize) -> Step {
        let length = self.chars.len();
        let begin = start - 1;
        let mut end = start;
        loop {
            let mut next = end;
            let mut terminator = None;
            while next < length {
                let symbol = self.chars[next];
                if symbol == '"' || symbol == '\\' {
                    terminator = Some(symbol);
                    break;
                }
                if symbol <= '\u{1f}' {
                    return Err(fail("Invalid control character at", next));
                }
                next += 1;
            }
            match terminator {
                Some('"') => return Ok(next + 1),
                Some(_) => {}
                None => return Err(fail("Unterminated string starting at", begin)),
            }
            next += 1;
            if next == length {
                return Err(fail("Unterminated string starting at", begin));
            }
            if self.chars[next] != 'u' {
                end = next + 1;
                if !matches!(
                    self.chars[next],
                    '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't'
                ) {
                    return Err(fail("Invalid \\escape", end - 2));
                }
                continue;
            }
            next += 1;
            end = next + 4;
            if end >= length {
                return Err(fail("Invalid \\uXXXX escape", next - 1));
            }
            let unit = self
                .hex4(next)
                .ok_or_else(|| fail("Invalid \\uXXXX escape", end - 5))?;
            if (0xd800..=0xdbff).contains(&unit)
                && end + 6 < length
                && self.chars[end] == '\\'
                && self.chars[end + 1] == 'u'
            {
                let second = end + 2;
                end += 6;
                let low = self
                    .hex4(second)
                    .ok_or_else(|| fail("Invalid \\uXXXX escape", end - 5))?;
                if !(0xdc00..=0xdfff).contains(&low) {
                    end -= 6;
                }
            }
        }
    }

    fn number(&self, start: usize) -> Step {
        let digit = |index: usize| self.at(index).is_some_and(|symbol| symbol.is_ascii_digit());
        let mut index = start;
        if self.at(index) == Some('-') {
            index += 1;
        }
        match self.at(index) {
            Some('1'..='9') => {
                index += 1;
                while digit(index) {
                    index += 1;
                }
            }
            Some('0') => index += 1,
            _ => return Err(fail("Expecting value", start)),
        }
        if self.at(index) == Some('.') && digit(index + 1) {
            index += 2;
            while digit(index) {
                index += 1;
            }
        }
        if matches!(self.at(index), Some('e' | 'E')) && index + 1 < self.chars.len() {
            let exponent = index;
            index += 1;
            if matches!(self.at(index), Some('-' | '+')) && index + 1 < self.chars.len() {
                index += 1;
            }
            while digit(index) {
                index += 1;
            }
            if !digit(index - 1) {
                index = exponent;
            }
        }
        Ok(index)
    }

    fn value(&self, index: usize) -> Step {
        let Some(symbol) = self.at(index) else {
            return Err(fail("Expecting value", index));
        };
        let named = [
            ('n', "null"),
            ('t', "true"),
            ('f', "false"),
            ('N', "NaN"),
            ('I', "Infinity"),
            ('-', "-Infinity"),
        ];
        match symbol {
            '"' => return self.string(index + 1),
            '{' => return self.object(index + 1),
            '[' => return self.array(index + 1),
            _ => {}
        }
        for (first, word) in named {
            if symbol == first && self.literal(index, word) {
                return Ok(index + word.chars().count());
            }
        }
        self.number(index)
    }

    fn object(&self, start: usize) -> Step {
        let mut index = self.skip_space(start);
        if self.at(index) == Some('}') {
            return Ok(index + 1);
        }
        loop {
            if self.at(index) != Some('"') {
                return Err(fail(
                    "Expecting property name enclosed in double quotes",
                    index,
                ));
            }
            index = self.skip_space(self.string(index + 1)?);
            if self.at(index) != Some(':') {
                return Err(fail("Expecting ':' delimiter", index));
            }
            index = self.skip_space(index + 1);
            index = self.skip_space(self.value(index)?);
            match self.at(index) {
                Some('}') => return Ok(index + 1),
                Some(',') => index = self.skip_space(index + 1),
                _ => return Err(fail("Expecting ',' delimiter", index)),
            }
        }
    }

    fn array(&self, start: usize) -> Step {
        let mut index = self.skip_space(start);
        if self.at(index) == Some(']') {
            return Ok(index + 1);
        }
        loop {
            index = self.skip_space(self.value(index)?);
            match self.at(index) {
                Some(']') => return Ok(index + 1),
                Some(',') => index = self.skip_space(index + 1),
                _ => return Err(fail("Expecting ',' delimiter", index)),
            }
        }
    }
}

pub fn locate(text: &str) -> Option<Problem> {
    let scanner = Scanner {
        chars: text.chars().collect(),
    };
    let result = scanner
        .value(scanner.skip_space(0))
        .map(|end| scanner.skip_space(end));
    match result {
        Err(problem) => Some(problem),
        Ok(end) if end != scanner.chars.len() => Some(fail("Extra data", end)),
        Ok(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn located(text: &str) -> Option<(&'static str, usize)> {
        locate(text).map(|problem| (problem.message, problem.position))
    }

    #[test]
    fn locates_errors_like_the_python_decoder() {
        let cases: &[(&str, Option<(&str, usize)>)] = &[
            ("{\"name\": ", Some(("Expecting value", 9))),
            (
                "{\"name\": \"PING\",\n \"args\": [x]}",
                Some(("Expecting value", 27)),
            ),
            ("{\"a\": 1} x", Some(("Extra data", 9))),
            ("{\"a\" 1}", Some(("Expecting ':' delimiter", 5))),
            ("[1 2]", Some(("Expecting ',' delimiter", 3))),
            (
                "{1: 2}",
                Some(("Expecting property name enclosed in double quotes", 1)),
            ),
            ("[1", Some(("Expecting ',' delimiter", 2))),
            (
                "{",
                Some(("Expecting property name enclosed in double quotes", 1)),
            ),
            ("{\"é\": x}", Some(("Expecting value", 6))),
            ("[1,]", Some(("Expecting value", 3))),
            (
                "{\"a\":1,}",
                Some(("Expecting property name enclosed in double quotes", 7)),
            ),
            ("\"abc", Some(("Unterminated string starting at", 0))),
            ("{\"a\": \"b\\q\"}", Some(("Invalid \\escape", 8))),
            ("{\"a\": \"\\ud800\"}", None),
            (
                "{\"a\": \"\u{1}\"}",
                Some(("Invalid control character at", 7)),
            ),
            ("{\"a\":", Some(("Expecting value", 5))),
            ("{\"a\"", Some(("Expecting ':' delimiter", 4))),
            ("{\"a\":1", Some(("Expecting ',' delimiter", 6))),
            ("tru", Some(("Expecting value", 0))),
            ("  ", Some(("Expecting value", 2))),
            ("{\"a\": \"\\u12\"}", Some(("Invalid \\uXXXX escape", 8))),
            ("-", Some(("Expecting value", 0))),
            ("1.", Some(("Extra data", 1))),
            ("01", Some(("Extra data", 1))),
            ("[\"a\" \"b\"]", Some(("Expecting ',' delimiter", 5))),
            ("[1]]", Some(("Extra data", 3))),
            ("[NaN, Infinity, -Infinity, 1e999]", None),
            ("[", Some(("Expecting value", 1))),
            (
                "{ ",
                Some(("Expecting property name enclosed in double quotes", 2)),
            ),
            ("\"a\\", Some(("Unterminated string starting at", 0))),
            ("\"a\\u", Some(("Invalid \\uXXXX escape", 3))),
            ("\"\\u12345", Some(("Unterminated string starting at", 0))),
            ("\"\\u1234", Some(("Invalid \\uXXXX escape", 2))),
            ("\"\\ud800\\u12\"", Some(("Invalid \\uXXXX escape", 8))),
            ("\"\\ud800\\uzzzz\"", Some(("Invalid \\uXXXX escape", 8))),
            ("\"\\uzzzz\"", Some(("Invalid \\uXXXX escape", 2))),
            ("1.e5", Some(("Extra data", 1))),
            ("1e+", Some(("Extra data", 1))),
            ("[1e]", Some(("Expecting ',' delimiter", 2))),
            ("Infinit", Some(("Expecting value", 0))),
            ("{\"a\":1}\u{b}", Some(("Extra data", 7))),
            ("\u{c}{}", Some(("Expecting value", 0))),
            (
                "{\"a\" : 1 , }",
                Some(("Expecting property name enclosed in double quotes", 11)),
            ),
            ("[\"\u{7f}\"]", None),
            (
                "{\"a\":\"b\\\"}",
                Some(("Unterminated string starting at", 5)),
            ),
            (
                " {\"a\": [1.5e-3, true, false, null, \"\\u00e9\\n\"]} ",
                None,
            ),
        ];
        for (text, expected) in cases {
            assert_eq!(located(text), *expected, "{text:?}");
        }
    }

    #[test]
    fn detects_the_encoding_like_python() {
        assert_eq!(text(b"{}").as_deref(), Some("{}"));
        assert_eq!(text(b"\xef\xbb\xbf{}").as_deref(), Some("{}"));
        assert_eq!(text(b"{\x00}\x00").as_deref(), Some("{}"));
        assert_eq!(text(b"\x00{\x00}").as_deref(), Some("{}"));
        assert_eq!(text(b"\xff\xfe{\x00}\x00").as_deref(), Some("{}"));
        assert_eq!(text(b"{\x00\x00\x00").as_deref(), Some("{"));
        assert_eq!(text(b"\x00\x00\x00{").as_deref(), Some("{"));
        assert_eq!(text(b"\xff"), None);
    }
}
