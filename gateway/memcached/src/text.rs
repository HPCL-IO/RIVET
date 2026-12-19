use crate::{
    meta::MetaOp,
    number::{MAX_FLAGS, MAX_NUMBER, number, ttl},
    store::{Fault, MAX_VALUE, Op},
};

pub const MAX_LINE: usize = 65536;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command<'a> {
    MetaNoop,
    Meta {
        op: MetaOp,
        key: &'a [u8],
        length: Option<usize>,
        words: &'a [&'a [u8]],
    },
    Store {
        op: Op,
        key: &'a [u8],
        flags: u32,
        seconds: i64,
        length: usize,
        cas: u64,
    },
    Retrieve {
        with_cas: bool,
        touch: Option<i64>,
        keys: Vec<&'a [u8]>,
    },
    Touch {
        key: &'a [u8],
        seconds: i64,
    },
    Arithmetic {
        op: Op,
        key: &'a [u8],
        delta: u64,
    },
    Delete {
        key: &'a [u8],
    },
    FlushAll {
        delay: u64,
    },
    Stats,
    Version,
    Quit,
    Unknown,
}

pub struct Line<'a> {
    pub op: &'a [u8],
    pub fields: Vec<&'a [u8]>,
    pub quiet: bool,
}

pub fn split(body: &[u8]) -> Vec<&[u8]> {
    body.split(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c))
        .filter(|field| !field.is_empty())
        .collect()
}

pub fn store_op(op: &[u8]) -> Option<Op> {
    Some(match op {
        b"set" => Op::Set,
        b"add" => Op::Add,
        b"replace" => Op::Replace,
        b"cas" => Op::Cas,
        b"append" => Op::Append,
        b"prepend" => Op::Prepend,
        _ => return None,
    })
}

fn accepts_noreply(op: &[u8]) -> bool {
    store_op(op).is_some() || matches!(op, b"delete" | b"touch" | b"incr" | b"decr" | b"flush_all")
}

pub fn keeps_connection_after_invalid(op: &[u8]) -> bool {
    store_op(op).is_none() && op != b"ms"
}

pub fn parse_line(body: &[u8]) -> Option<Line<'_>> {
    let mut fields = split(body);
    if fields.is_empty() {
        return None;
    }
    let op = fields.remove(0);
    let quiet = accepts_noreply(op) && fields.last() == Some(&&b"noreply"[..]);
    if quiet {
        fields.pop();
    }
    Some(Line { op, fields, quiet })
}

pub fn key_name(key: &[u8], binary: bool) -> Result<&[u8], Fault> {
    if !(1..=250).contains(&key.len()) || (!binary && key.iter().any(|b| *b <= 32 || *b == 127)) {
        return Err(Fault::Invalid);
    }
    Ok(key)
}

fn parsed<T>(value: Option<T>) -> Result<T, Fault> {
    value.ok_or(Fault::Invalid)
}

pub fn parse<'a>(op: &'a [u8], fields: &'a [&'a [u8]]) -> Result<Command<'a>, Fault> {
    if op == b"mn" && fields.is_empty() {
        return Ok(Command::MetaNoop);
    }
    if let Some(meta) = MetaOp::parse(op) {
        let setting = meta == MetaOp::Set;
        if fields.is_empty() || (setting && fields.len() < 2) {
            return Err(Fault::Invalid);
        }
        let length = if setting {
            Some(parsed(number(fields[1], MAX_VALUE as u64))? as usize)
        } else {
            None
        };
        return Ok(Command::Meta {
            op: meta,
            key: fields[0],
            length,
            words: &fields[if setting { 2 } else { 1 }..],
        });
    }
    if let Some(store) = store_op(op) {
        let expected = if store == Op::Cas { 5 } else { 4 };
        if fields.len() != expected {
            return Err(Fault::Invalid);
        }
        return Ok(Command::Store {
            op: store,
            key: key_name(fields[0], false)?,
            flags: parsed(number(fields[1], MAX_FLAGS))? as u32,
            seconds: parsed(ttl(fields[2]))?,
            length: parsed(number(fields[3], MAX_VALUE as u64))? as usize,
            cas: if store == Op::Cas {
                parsed(number(fields[4], MAX_NUMBER))?
            } else {
                0
            },
        });
    }
    Ok(match op {
        b"get" | b"gets" | b"gat" | b"gats" => {
            let touching = op.starts_with(b"gat");
            if fields.len() < 1 + usize::from(touching) {
                return Err(Fault::Invalid);
            }
            let (touch, keys) = if touching {
                (Some(parsed(ttl(fields[0]))?), &fields[1..])
            } else {
                (None, fields)
            };
            Command::Retrieve {
                with_cas: op.ends_with(b"s"),
                touch,
                keys: keys
                    .iter()
                    .map(|key| key_name(key, false))
                    .collect::<Result<_, _>>()?,
            }
        }
        b"touch" | b"incr" | b"decr" | b"delete" => {
            let expected = if op == b"delete" { 1 } else { 2 };
            if fields.len() != expected {
                return Err(Fault::Invalid);
            }
            let key = key_name(fields[0], false)?;
            match op {
                b"delete" => Command::Delete { key },
                b"touch" => Command::Touch {
                    key,
                    seconds: parsed(ttl(fields[1]))?,
                },
                _ => Command::Arithmetic {
                    op: if op == b"incr" { Op::Incr } else { Op::Decr },
                    key,
                    delta: parsed(number(fields[1], MAX_NUMBER))?,
                },
            }
        }
        b"flush_all" if fields.len() <= 1 => Command::FlushAll {
            delay: match fields.first() {
                Some(delay) => parsed(number(delay, MAX_FLAGS))?,
                None => 0,
            },
        },
        b"stats" if fields.is_empty() => Command::Stats,
        b"version" if fields.is_empty() => Command::Version,
        b"quit" if fields.is_empty() => Command::Quit,
        _ => Command::Unknown,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(line: &[u8]) -> Result<Command<'static>, Fault> {
        let line: &'static [u8] = Box::leak(line.to_vec().into_boxed_slice());
        let parsed = parse_line(line).unwrap();
        let fields: &'static [&'static [u8]] = Box::leak(parsed.fields.into_boxed_slice());
        parse(parsed.op, fields)
    }

    fn invalid(line: &[u8]) -> bool {
        matches!(command(line), Err(Fault::Invalid))
    }

    #[test]
    fn lines_split_on_python_whitespace_and_strip_noreply() {
        assert_eq!(
            split(b" set\tk\x0b0\x0c0  1 "),
            vec![&b"set"[..], b"k", b"0", b"0", b"1"]
        );
        assert!(parse_line(b"  ").is_none());
        let line = parse_line(b"set k 0 0 1 noreply").unwrap();
        assert!(line.quiet);
        assert_eq!(line.fields.len(), 4);
        let line = parse_line(b"get k noreply").unwrap();
        assert!(!line.quiet);
        assert_eq!(line.fields, vec![&b"k"[..], b"noreply"]);
        let line = parse_line(b"flush_all noreply").unwrap();
        assert!(line.quiet && line.fields.is_empty());
        assert!(keeps_connection_after_invalid(b"get"));
        assert!(keeps_connection_after_invalid(b"mg"));
        assert!(!keeps_connection_after_invalid(b"cas"));
        assert!(!keeps_connection_after_invalid(b"ms"));
    }

    #[test]
    fn keys_reject_control_characters_only_in_text_mode() {
        assert!(key_name(b"k", false).is_ok());
        assert!(key_name(&[b'k'; 250], false).is_ok());
        assert!(key_name(&[b'k'; 251], false).is_err());
        assert!(key_name(b"", true).is_err());
        assert!(key_name(b"a\x01", false).is_err());
        assert!(key_name(b"a\x7f", false).is_err());
        assert!(key_name(b"a b", false).is_err());
        assert!(key_name(b"a\x01 \x7f", true).is_ok());
        assert!(key_name("ключ".as_bytes(), false).is_ok());
    }

    #[test]
    fn storage_commands_parse_their_fixed_fields() {
        assert_eq!(
            command(b"set a 11 0 3").unwrap(),
            Command::Store {
                op: Op::Set,
                key: b"a",
                flags: 11,
                seconds: 0,
                length: 3,
                cas: 0
            }
        );
        assert_eq!(
            command(b"cas a 4294967295 -5 1048576 18446744073709551615").unwrap(),
            Command::Store {
                op: Op::Cas,
                key: b"a",
                flags: u32::MAX,
                seconds: -1,
                length: MAX_VALUE,
                cas: u64::MAX
            }
        );
        assert!(invalid(b"set a 0 0"));
        assert!(invalid(b"cas a 0 0 1"));
        assert!(invalid(b"set a 4294967296 0 1"));
        assert!(invalid(b"set a 0 0 1048577"));
        assert!(invalid(b"set a 0 x 1"));
        assert!(invalid(b"append a\x01 0 0 1"));
    }

    #[test]
    fn retrieval_and_single_key_commands_validate_arguments() {
        assert_eq!(
            command(b"gets a b").unwrap(),
            Command::Retrieve {
                with_cas: true,
                touch: None,
                keys: vec![b"a", b"b"]
            }
        );
        assert_eq!(
            command(b"gat 10 a").unwrap(),
            Command::Retrieve {
                with_cas: false,
                touch: Some(10),
                keys: vec![b"a"]
            }
        );
        assert!(invalid(b"get"));
        assert!(invalid(b"gat 10"));
        assert!(invalid(b"gats x a"));
        assert!(invalid(b"get ok \x01bad"));
        assert_eq!(
            command(b"touch a -1").unwrap(),
            Command::Touch {
                key: b"a",
                seconds: -1
            }
        );
        assert_eq!(
            command(b"decr a 18446744073709551615").unwrap(),
            Command::Arithmetic {
                op: Op::Decr,
                key: b"a",
                delta: u64::MAX
            }
        );
        assert_eq!(command(b"delete a").unwrap(), Command::Delete { key: b"a" });
        assert!(invalid(b"delete a 0"));
        assert!(invalid(b"incr a"));
        assert!(invalid(b"incr a -1"));
        assert!(invalid(b"delete noreply"));
    }

    #[test]
    fn administrative_and_meta_commands_parse() {
        assert_eq!(
            command(b"flush_all").unwrap(),
            Command::FlushAll { delay: 0 }
        );
        assert_eq!(
            command(b"flush_all 2").unwrap(),
            Command::FlushAll { delay: 2 }
        );
        assert!(invalid(b"flush_all -1"));
        assert_eq!(command(b"flush_all 1 2").unwrap(), Command::Unknown);
        assert_eq!(command(b"stats").unwrap(), Command::Stats);
        assert_eq!(command(b"stats items").unwrap(), Command::Unknown);
        assert_eq!(command(b"version").unwrap(), Command::Version);
        assert_eq!(command(b"quit").unwrap(), Command::Quit);
        assert_eq!(command(b"quit now").unwrap(), Command::Unknown);
        assert_eq!(command(b"bogus").unwrap(), Command::Unknown);
        assert_eq!(command(b"GET a").unwrap(), Command::Unknown);
        assert_eq!(command(b"mn").unwrap(), Command::MetaNoop);
        assert_eq!(command(b"mn x").unwrap(), Command::Unknown);
        assert_eq!(
            command(b"ms key 2 T0 c").unwrap(),
            Command::Meta {
                op: MetaOp::Set,
                key: b"key",
                length: Some(2),
                words: &[b"T0", b"c"]
            }
        );
        assert_eq!(
            command(b"mg key v").unwrap(),
            Command::Meta {
                op: MetaOp::Get,
                key: b"key",
                length: None,
                words: &[b"v"]
            }
        );
        assert!(invalid(b"ms key"));
        assert!(invalid(b"ms key x"));
        assert!(invalid(b"ms key 1048577"));
        assert!(invalid(b"md"));
    }
}
