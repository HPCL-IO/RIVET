use super::*;

pub(super) fn selected(doc: &Value, path: &Path, multiple: bool) -> Result<Value> {
    let loc = path.locations(doc)?;
    if multiple {
        return Ok(Value::Array(
            loc.iter().filter_map(|p| doc.pointer(p).cloned()).collect(),
        ));
    }
    loc.first()
        .and_then(|p| doc.pointer(p))
        .cloned()
        .ok_or(NO_PATH)
}
fn resp(value: &Value) -> Reply {
    match value {
        Value::Null => Reply::Null,
        Value::Bool(b) => Reply::text(if *b { "true" } else { "false" }),
        Value::String(s) => Reply::Bulk(s.clone().into()),
        Value::Number(n) => n
            .as_i64()
            .map(Reply::Int)
            .unwrap_or_else(|| Reply::Double(n.as_f64().unwrap())),
        Value::Array(v) => Reply::Array(
            std::iter::once(Reply::text("["))
                .chain(v.iter().map(resp))
                .collect(),
        ),
        Value::Object(o) => Reply::Array(
            std::iter::once(Reply::text("{"))
                .chain(
                    o.iter()
                        .flat_map(|(k, v)| [Reply::Bulk(k.clone().into()), resp(v)]),
                )
                .collect(),
        ),
    }
}
#[derive(Default)]
struct Format<'a> {
    indent: &'a [u8],
    newline: &'a [u8],
    space: &'a [u8],
}
impl Format<'_> {
    fn line(&self, depth: usize, out: &mut Vec<u8>) -> Result<()> {
        if out
            .len()
            .saturating_add(self.indent.len().saturating_mul(depth))
            .saturating_add(self.newline.len())
            > 64 * 1024 * 1024
        {
            return Err("ERR formatted JSON exceeds size limit");
        }
        out.extend_from_slice(self.newline);
        for _ in 0..depth {
            out.extend_from_slice(self.indent)
        }
        Ok(())
    }
    fn write(&self, value: &Value, depth: usize, out: &mut Vec<u8>) -> Result<()> {
        if out.len() > 64 * 1024 * 1024 {
            return Err("ERR formatted JSON exceeds size limit");
        }
        match value {
            Value::Array(v) => {
                out.push(b'[');
                for (i, item) in v.iter().enumerate() {
                    if i > 0 {
                        out.push(b',')
                    }
                    self.line(depth + 1, out)?;
                    self.write(item, depth + 1, out)?;
                }
                if !v.is_empty() {
                    self.line(depth, out)?
                }
                out.push(b']');
            }
            Value::Object(o) => {
                out.push(b'{');
                for (i, (name, item)) in o.iter().enumerate() {
                    if i > 0 {
                        out.push(b',')
                    }
                    self.line(depth + 1, out)?;
                    serde_json::to_writer(&mut *out, name).map_err(|_| BAD_VALUE)?;
                    out.push(b':');
                    out.extend_from_slice(self.space);
                    self.write(item, depth + 1, out)?;
                }
                if !o.is_empty() {
                    self.line(depth, out)?
                }
                out.push(b'}');
            }
            _ => serde_json::to_writer(out, value).map_err(|_| BAD_VALUE)?,
        }
        Ok(())
    }
}
fn get(doc: &Value, args: &[Bytes]) -> Result<Reply> {
    let mut paths = Vec::new();
    let mut args = args.iter();
    let mut fmt = Format::default();
    while let Some(raw) = args.next() {
        if eq(raw, b"INDENT") {
            fmt.indent = args.next().ok_or(SYNTAX)?
        } else if eq(raw, b"NEWLINE") {
            fmt.newline = args.next().ok_or(SYNTAX)?
        } else if eq(raw, b"SPACE") {
            fmt.space = args.next().ok_or(SYNTAX)?
        } else if !eq(raw, b"NOESCAPE") {
            paths.push((raw, Path::parse(raw)?));
        }
    }
    let v = match paths.as_slice() {
        [] => doc.clone(),
        [(_, p)] => selected(doc, p, p.modern)?,
        _ => {
            let any = paths.iter().any(|(_, p)| p.modern);
            let mut object = Map::new();
            for (raw, p) in paths {
                object.insert(
                    std::str::from_utf8(raw).map_err(|_| BAD_PATH)?.to_owned(),
                    selected(doc, &p, any)?,
                );
            }
            Value::Object(object)
        }
    };
    if fmt.indent.is_empty() && fmt.newline.is_empty() && fmt.space.is_empty() {
        return Ok(bulk(&v));
    }
    let mut out = Vec::new();
    fmt.write(&v, 0, &mut out)?;
    Ok(Reply::Bulk(out.into()))
}
pub(super) fn command(op: Op, doc: Option<&Value>, args: &[Bytes]) -> Result<Reply> {
    use Op::*;
    if op == Jsonget {
        return doc.map_or(Ok(Reply::Null), |d| get(d, args));
    }
    let path = Path::parse(args.first().map_or(b".".as_slice(), |b| b.as_ref()))?;
    let Some(doc) = doc else {
        return if op == Jsontype {
            Ok(Reply::Protocol(
                Box::new(Reply::Null),
                Box::new(Reply::Array(vec![Reply::Null])),
            ))
        } else if op == Jsonresp || !path.modern {
            Ok(Reply::Null)
        } else {
            Err(NO_PATH)
        };
    };
    let index = if op == Jsonarrindex {
        Some((
            parse(&args[1])?,
            args.get(2).map(|s| integer(s)).transpose()?.unwrap_or(0),
            args.get(3).map(|s| integer(s)).transpose()?.unwrap_or(0),
        ))
    } else {
        None
    };
    let mut result = Vec::new();
    for p in path.locations(doc)? {
        let v = doc.pointer(&p).unwrap();
        let val = match op {
            Jsontype => Some(Reply::text(kind(v))),
            Jsonstrlen => v.as_str().map(|s| Reply::Int(s.len() as i64)),
            Jsonarrlen => v.as_array().map(|a| Reply::Int(a.len() as i64)),
            Jsonobjlen => v.as_object().map(|o| Reply::Int(o.len() as i64)),
            Jsonobjkeys => v
                .as_object()
                .map(|o| collection(o.keys().cloned().map(Bytes::from))),
            Jsonresp => Some(resp(v)),
            Jsonarrindex => v.as_array().map(|arr| {
                let (needle, start, end) = index.as_ref().unwrap();
                let len = arr.len() as i64;
                let norm = |i: i64| if i < 0 { len.saturating_add(i) } else { i };
                let lo = norm(*start).clamp(0, len) as usize;
                let hi = if *end == 0 { len } else { norm(*end) }.clamp(lo as i64, len) as usize;
                Reply::Int(
                    arr[lo..hi]
                        .iter()
                        .position(|v| v == needle)
                        .map_or(-1, |i| (lo + i) as i64),
                )
            }),
            _ => return Err(ARITY),
        };
        if let Some(val) = val {
            result.push(val)
        } else if path.modern {
            result.push(Reply::Null)
        }
    }
    let reply = if path.modern {
        Reply::Array(result)
    } else if let Some(v) = result.into_iter().next() {
        v
    } else if matches!(op, Jsontype | Jsonobjkeys | Jsonobjlen) && path.locations(doc)?.is_empty() {
        Reply::Null
    } else {
        return Err(BAD_TYPE);
    };
    Ok(if op == Jsontype {
        Reply::Protocol(Box::new(reply.clone()), Box::new(Reply::Array(vec![reply])))
    } else {
        reply
    })
}

impl Db {
    pub(super) fn json_debug(&mut self, a: &[Bytes], now: i64) -> Result<Reply> {
        if eq(&a[0], b"HELP") && a.len() == 1 {
            return Ok(Reply::Array(vec![Reply::text("MEMORY key [path]")]));
        }
        if !eq(&a[0], b"MEMORY") || !(2..=3).contains(&a.len()) {
            return Err(SYNTAX);
        }
        self.expire_key(&a[1], now);
        let Some(doc) = self.document(&a[1])? else {
            return Ok(Reply::Null);
        };
        let path = Path::parse(a.get(2).map_or(b".".as_slice(), |b| b.as_ref()))?;
        let items: Vec<_> = path
            .locations(&doc.0)?
            .iter()
            .filter_map(|p| doc.0.pointer(p))
            .map(|v| Reply::Int(estimated_bytes(v) as i64))
            .collect();
        Ok(if path.modern {
            Reply::Array(items)
        } else {
            items.into_iter().next().ok_or(NO_PATH)?
        })
    }
}
pub(super) fn estimated_bytes(v: &Value) -> usize {
    let payload = match v {
        Value::String(s) => s.capacity(),
        Value::Array(a) => {
            a.iter().map(estimated_bytes).sum::<usize>()
                + (a.capacity() - a.len()) * std::mem::size_of::<Value>()
        }
        Value::Object(o) => o
            .iter()
            .map(|(k, v)| std::mem::size_of::<String>() + k.capacity() + estimated_bytes(v))
            .sum(),
        _ => 0,
    };
    std::mem::size_of::<Value>() + payload
}
