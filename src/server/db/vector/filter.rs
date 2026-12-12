use super::*;
use serde_json::Value;
const INVALID: &str = "ERR invalid filter expression";
#[derive(Clone)]
enum Token {
    Value(Value),
    Field(String),
    Op(&'static str),
    Open,
    Close,
}
pub(super) enum Expression {
    Literal(Value),
    Field(String),
    Not(Box<Self>),
    Binary(&'static str, Box<Self>, Box<Self>),
}
fn precedence(op: &str) -> u8 {
    match op {
        "or" | "||" => 1,
        "and" | "&&" => 2,
        "==" | "!=" | ">" | ">=" | "<" | "<=" | "in" => 3,
        "+" | "-" => 4,
        "*" | "/" | "%" => 5,
        "**" => 6,
        _ => 0,
    }
}
fn value_number(x: f64) -> Value {
    serde_json::Number::from_f64(x).map_or(Value::Null, Value::Number)
}
fn truth(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64() != Some(0.),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(_) => true,
    }
}
fn tokens(raw: &str) -> Result<Vec<Token>> {
    let mut text = raw.trim_start();
    let mut out = vec![];
    while !text.is_empty() {
        if out.len() == 256 {
            return Err(INVALID);
        }
        let bytes = text.as_bytes();
        let (token, n) = match bytes[0] {
            b'(' => (Token::Open, 1),
            b')' => (Token::Close, 1),
            b'.' if bytes
                .get(1)
                .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_') =>
            {
                let n = bytes
                    .iter()
                    .position(|b| !b.is_ascii_alphanumeric() && !b"._-".contains(b))
                    .unwrap_or(bytes.len());
                (Token::Field(text[1..n].to_owned()), n)
            }
            b'"' | b'[' | b'0'..=b'9' | b't' | b'f' | b'n' if !text.starts_with("not") => {
                let mut iter = serde_json::Deserializer::from_str(text).into_iter::<Value>();
                let val = iter.next().ok_or(INVALID)?.map_err(|_| INVALID)?;
                (Token::Value(val), iter.byte_offset())
            }
            b'\'' => {
                let mut end = 1;
                let mut quote = String::new();
                let mut chars = text[1..].char_indices();
                loop {
                    let (idx, ch) = chars.next().ok_or(INVALID)?;
                    end += ch.len_utf8();
                    if ch == '\'' {
                        break;
                    }
                    if ch == '\\' {
                        let (_, next) = chars.next().ok_or(INVALID)?;
                        quote.push(next);
                        end += next.len_utf8()
                    } else {
                        quote.push(ch)
                    }
                    if idx >= text.len() {
                        return Err(INVALID);
                    }
                }
                (Token::Value(Value::String(quote)), end)
            }
            _ => {
                let op = [
                    "not", "and", "or", "in", "&&", "||", ">=", "<=", "==", "!=", "**", "+", "-",
                    "*", "/", "%", ">", "<", "!",
                ]
                .into_iter()
                .find(|op| text.starts_with(op))
                .ok_or(INVALID)?;
                (Token::Op(op), op.len())
            }
        };
        out.push(token);
        text = text[n..].trim_start()
    }
    Ok(out)
}
fn parse(tokens: &[Token], pos: &mut usize, minimum: u8, depth: usize) -> Result<Expression> {
    if depth > 40 {
        return Err(INVALID);
    }
    let current = tokens.get(*pos).ok_or(INVALID)?;
    *pos += 1;
    let mut left = match current {
        Token::Value(v) => Expression::Literal(v.clone()),
        Token::Field(f) => Expression::Field(f.clone()),
        Token::Open => {
            let sub = parse(tokens, pos, 1, depth + 1)?;
            if !matches!(tokens.get(*pos), Some(Token::Close)) {
                return Err(INVALID);
            }
            *pos += 1;
            sub
        }
        Token::Op("!" | "not") => Expression::Not(Box::new(parse(tokens, pos, 7, depth + 1)?)),
        Token::Op("-") => Expression::Binary(
            "-",
            Box::new(Expression::Literal(Value::from(0))),
            Box::new(parse(tokens, pos, 7, depth + 1)?),
        ),
        _ => return Err(INVALID),
    };
    while let Some(Token::Op(op)) = tokens.get(*pos) {
        let power = precedence(op);
        if power < minimum {
            break;
        }
        *pos += 1;
        left = Expression::Binary(
            op,
            Box::new(left),
            Box::new(parse(tokens, pos, power + 1, depth + 1)?),
        )
    }
    Ok(left)
}
impl Expression {
    pub(super) fn parse(raw: &[u8]) -> Result<Self> {
        let tokens = tokens(std::str::from_utf8(raw).map_err(|_| INVALID)?)?;
        let mut pos = 0;
        let expr = parse(&tokens, &mut pos, 1, 0)?;
        if pos != tokens.len() {
            return Err(INVALID);
        }
        Ok(expr)
    }
    fn eval(&self, attrs: &Value) -> Value {
        match self {
            Self::Literal(v) => v.clone(),
            Self::Field(path) => path
                .split('.')
                .try_fold(attrs, |v, p| v.get(p))
                .cloned()
                .unwrap_or(Value::Null),
            Self::Not(v) => Value::Bool(!truth(&v.eval(attrs))),
            Self::Binary(op, l, r) => {
                let a = l.eval(attrs);
                if matches!(*op, "and" | "&&") {
                    return Value::Bool(truth(&a) && truth(&r.eval(attrs)));
                }
                if matches!(*op, "or" | "||") {
                    return Value::Bool(truth(&a) || truth(&r.eval(attrs)));
                }
                let b = r.eval(attrs);
                let both = a.as_f64().zip(b.as_f64());
                let order = both
                    .and_then(|(x, y)| x.partial_cmp(&y))
                    .or_else(|| a.as_str().zip(b.as_str()).map(|(x, y)| x.cmp(y)));
                match *op {
                    "==" | "!=" => {
                        let eq = both.map_or_else(|| a == b, |(x, y)| x == y);
                        Value::Bool(if *op == "==" { eq } else { !eq })
                    }
                    "in" => Value::Bool(
                        b.as_array().is_some_and(|v| v.contains(&a))
                            || b.as_str()
                                .zip(a.as_str())
                                .is_some_and(|(s, p)| s.contains(p)),
                    ),
                    "<" => Value::Bool(order.is_some_and(|x| x.is_lt())),
                    ">" => Value::Bool(order.is_some_and(|x| x.is_gt())),
                    "<=" => Value::Bool(order.is_some_and(|x| x.is_le())),
                    ">=" => Value::Bool(order.is_some_and(|x| x.is_ge())),
                    _ => both.map_or(Value::Null, |(x, y)| {
                        value_number(match *op {
                            "+" => x + y,
                            "-" => x - y,
                            "*" => x * y,
                            "/" => x / y,
                            "%" => x % y,
                            "**" => x.powf(y),
                            _ => f64::NAN,
                        })
                    }),
                }
            }
        }
    }
    pub(super) fn matches(&self, raw: Option<&[u8]>) -> bool {
        let attrs = raw
            .and_then(|b| serde_json::from_slice(b).ok())
            .unwrap_or(Value::Null);
        truth(&self.eval(&attrs))
    }
}
