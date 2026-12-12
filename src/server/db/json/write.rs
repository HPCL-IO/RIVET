use super::*;

struct Update {
    op: Op,
    inputs: Vec<Value>,
    start: i64,
    stop: i64,
}

impl Update {
    fn parse(op: Op, args: &[Bytes]) -> Result<Self> {
        use Op::*;
        let (values, start, stop) = match op {
            Jsonarrpop => (
                &[][..],
                args.first().map(|v| integer(v)).transpose()?.unwrap_or(-1),
                0,
            ),
            Jsonarrtrim => (&[][..], integer(&args[0])?, integer(&args[1])?),
            Jsonarrinsert => (&args[1..], integer(&args[0])?, 0),
            _ => (args, 0, 0),
        };
        let inputs = values.iter().map(parse).collect::<Result<Vec<_>>>()?;
        if op == Jsonstrappend && !inputs.first().is_some_and(Value::is_string) {
            return Err(BAD_TYPE);
        }
        if matches!(op, Jsonnumincrby | Jsonnummultby | Jsonnumpowby)
            && !inputs.first().is_some_and(Value::is_number)
        {
            return Err(BAD_TYPE);
        }
        Ok(Self {
            op,
            inputs,
            start,
            stop,
        })
    }
    fn apply(&self, value: &mut Value) -> Result<Option<Reply>> {
        use Op::*;
        let result = match (self.op, value) {
            (Jsonstrappend, Value::String(s)) => {
                s.push_str(self.inputs[0].as_str().unwrap());
                Reply::Int(s.len() as i64)
            }
            (Jsontoggle, Value::Bool(b)) => {
                *b = !*b;
                Reply::Int(i64::from(*b))
            }
            (Jsonnumincrby | Jsonnummultby | Jsonnumpowby, Value::Number(n)) => {
                let m = self.inputs[0].as_number().unwrap();
                let integer = n.as_i64().zip(m.as_i64()).and_then(|(x, y)| match self.op {
                    Jsonnumincrby => x.checked_add(y),
                    Jsonnummultby => x.checked_mul(y),
                    _ => u32::try_from(y).ok().and_then(|exp| x.checked_pow(exp)),
                });
                *n = if let Some(i) = integer {
                    Number::from(i)
                } else {
                    let (x, y) = (n.as_f64().unwrap(), m.as_f64().unwrap());
                    Number::from_f64(match self.op {
                        Jsonnumincrby => x + y,
                        Jsonnummultby => x * y,
                        _ => x.powf(y),
                    })
                    .ok_or("ERR result is not a finite number")?
                };
                n.as_i64()
                    .map(Reply::Int)
                    .unwrap_or_else(|| Reply::Double(n.as_f64().unwrap()))
            }
            (Jsonarrappend, Value::Array(a)) => {
                a.extend_from_slice(&self.inputs);
                Reply::Int(a.len() as i64)
            }
            (Jsonarrinsert, Value::Array(a)) => {
                let len = a.len() as i64;
                let pos = if self.start < 0 {
                    len.saturating_add(self.start)
                } else {
                    self.start
                };
                if !(0..=len).contains(&pos) {
                    return Err("ERR array index out of range");
                }
                a.splice(pos as usize..pos as usize, self.inputs.iter().cloned());
                Reply::Int(a.len() as i64)
            }
            (Jsonarrpop, Value::Array(a)) => {
                if a.is_empty() {
                    Reply::Null
                } else {
                    let len = a.len() as i64;
                    let pos = if self.start < 0 {
                        len.saturating_add(self.start)
                    } else {
                        self.start
                    };
                    bulk(&a.remove(pos.clamp(0, len - 1) as usize))
                }
            }
            (Jsonarrtrim, Value::Array(a)) => {
                let len = a.len() as i64;
                let norm = |i: i64| if i < 0 { len.saturating_add(i) } else { i };
                let lo = norm(self.start).clamp(0, len) as usize;
                let hi = norm(self.stop).saturating_add(1).clamp(lo as i64, len) as usize;
                a.truncate(hi);
                a.drain(..lo);
                Reply::Int(a.len() as i64)
            }
            _ => return Ok(None),
        };
        Ok(Some(result))
    }
}

fn remove(root: &mut Value, pointers: Vec<String>) -> usize {
    let mut paths: Vec<_> = pointers
        .into_iter()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    paths.sort_unstable_by(|a, b| {
        let (ap, ak) = a.rsplit_once('/').unwrap();
        let (bp, bk) = b.rsplit_once('/').unwrap();
        b.matches('/')
            .count()
            .cmp(&a.matches('/').count())
            .then_with(|| ap.cmp(bp))
            .then_with(|| bk.parse::<usize>().ok().cmp(&ak.parse::<usize>().ok()))
    });
    let mut removed = 0;
    for p in paths {
        let (parent, key) = path::split(&p).unwrap();
        match root.pointer_mut(parent) {
            Some(Value::Object(o)) => removed += usize::from(o.shift_remove(&key).is_some()),
            Some(Value::Array(a)) => {
                if let Ok(i) = key.parse::<usize>()
                    && i < a.len()
                {
                    a.remove(i);
                    removed += 1
                }
            }
            _ => {}
        }
    }
    removed
}
impl Db {
    pub(super) fn json_write(
        &mut self,
        op: Op,
        key: &Bytes,
        doc: Option<Document>,
        args: &[Bytes],
    ) -> Result<Reply> {
        use Op::*;
        let erase = matches!(op, Jsondel | Jsonforget);
        let Some(mut doc) = doc else {
            return if erase {
                Ok(Reply::Int(0))
            } else {
                Err(NO_PATH)
            };
        };
        let implicit = args.is_empty() || (op == Jsonstrappend && args.len() == 1);
        let path = Path::parse(if implicit { b"." } else { &args[0] })?;
        let tail = if implicit { args } else { &args[1..] };
        let locations = path.locations(&doc.0)?;
        if erase {
            if locations.iter().any(String::is_empty) {
                self.delete(key);
                return Ok(Reply::Int(1));
            }
            let count = remove(Arc::make_mut(&mut doc.0), locations);
            if count > 0 {
                self.update(key, Object::Json(doc));
            }
            return Ok(Reply::Int(count as i64));
        }
        if op == Jsonclear {
            let mut n = 0;
            for pointer in locations {
                if let Some(v) = Arc::make_mut(&mut doc.0).pointer_mut(&pointer) {
                    match v {
                        Value::Object(o) if !o.is_empty() => o.clear(),
                        Value::Array(a) if !a.is_empty() => a.clear(),
                        Value::Number(v) if v.as_f64() != Some(0.0) => *v = 0.into(),
                        _ => continue,
                    }
                    n += 1;
                }
            }
            if n > 0 {
                self.update(key, Object::Json(doc));
            }
            return Ok(Reply::Int(n));
        }
        let update = Update::parse(op, tail)?;
        let mut out = Vec::new();
        let mut changed = false;
        for pointer in locations {
            let result = if let Some(v) = Arc::make_mut(&mut doc.0).pointer_mut(&pointer) {
                update.apply(v)?
            } else {
                None
            };
            if let Some(v) = result {
                out.push(v);
                changed = true
            } else if path.modern {
                out.push(Reply::Null)
            }
        }
        if !path.modern && out.is_empty() {
            return Err(BAD_TYPE);
        }
        if changed {
            self.update(key, Object::Json(doc));
        }
        if matches!(op, Jsonnumincrby | Jsonnummultby | Jsonnumpowby) {
            let numbers = out
                .iter()
                .map(|v| match v {
                    Reply::Int(i) => Value::from(*i),
                    Reply::Double(x) => Value::from(*x),
                    _ => Value::Null,
                })
                .collect::<Vec<_>>();
            let text = if path.modern {
                bulk(&Value::Array(numbers))
            } else {
                bulk(numbers.last().unwrap())
            };
            return Ok(Reply::Protocol(Box::new(text), Box::new(Reply::Array(out))));
        }
        if path.modern {
            return Ok(Reply::Array(out));
        }
        let last = out.pop().ok_or(BAD_TYPE)?;
        Ok(if op == Jsontoggle {
            Reply::text(if last == Reply::Int(1) {
                "true"
            } else {
                "false"
            })
        } else {
            last
        })
    }
}
