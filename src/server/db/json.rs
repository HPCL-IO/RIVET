use super::*;
use serde_json::{Map, Number, Value};
use std::collections::HashSet;
mod path;
use path::Path;
mod read;
mod write;

const BAD_PATH: &str = "ERR invalid JSON path";
const NO_PATH: &str = "ERR path does not exist";
const BAD_VALUE: &str = "ERR invalid JSON value";
const BAD_TYPE: &str = "ERR wrong JSON value type";

#[derive(Clone)]
pub(in crate::server) struct Document(pub(super) Arc<Value>);
impl Serialize for Document {
    fn serialize<S: serde::Serializer>(&self, out: S) -> std::result::Result<S::Ok, S::Error> {
        out.serialize_str(&self.0.to_string())
    }
}
impl<'de> Deserialize<'de> for Document {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(d)?;
        serde_json::from_str(&raw)
            .map(|v| Self(Arc::new(v)))
            .map_err(serde::de::Error::custom)
    }
}
impl Document {
    pub(in crate::server) fn size(&self) -> usize {
        read::estimated_bytes(&self.0)
    }
    pub(super) fn reply(&self) -> Reply {
        bulk(&self.0)
    }
    pub(super) fn element_names(&self, names: &mut BTreeSet<Bytes>) {
        match &*self.0 {
            Value::Array(a) => names.extend((0..a.len()).map(|i| Bytes::from(i.to_string()))),
            Value::Object(o) => names.extend(o.keys().cloned().map(Bytes::from)),
            _ => {}
        }
    }
    pub(super) fn element(&self, name: &Bytes) -> Option<Reply> {
        let name = std::str::from_utf8(name).ok()?;
        let v = match &*self.0 {
            Value::Object(o) => o.get(name)?,
            Value::Array(a) => a.get(name.parse::<usize>().ok()?)?,
            _ => return None,
        };
        Some(bulk(v))
    }
}
fn bulk(value: &Value) -> Reply {
    Reply::Bulk(value.to_string().into())
}
fn parse(raw: &Bytes) -> Result<Value> {
    serde_json::from_slice(raw).map_err(|_| BAD_VALUE)
}
fn kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
        Value::Number(n) if n.is_f64() => "number",
        Value::Number(_) => "integer",
    }
}
fn merge(value: &mut Value, patch: &Value) {
    if let Value::Object(fields) = patch {
        if !value.is_object() {
            *value = Value::Object(Map::new())
        }
        let object = value.as_object_mut().unwrap();
        for (name, v) in fields {
            if v.is_null() {
                object.shift_remove(name);
            } else {
                merge(object.entry(name.clone()).or_insert(Value::Null), v);
            }
        }
    } else {
        *value = patch.clone()
    }
}
fn set_value(
    current: Option<Document>,
    path: &Path,
    value: Value,
    flag: Option<&Bytes>,
    merging: bool,
) -> Result<Option<Document>> {
    let nx = flag.is_some_and(|f| eq(f, b"NX"));
    let xx = flag.is_some_and(|f| eq(f, b"XX"));
    if flag.is_some() && !nx && !xx {
        return Err(SYNTAX);
    }
    let Some(mut doc) = current else {
        if !path.root() {
            return Err("ERR a new document must be created at the root");
        }
        return Ok((!xx).then(|| Document(Arc::new(value))));
    };
    let matches = path.locations(&doc.0)?;
    if nx && !matches.is_empty() || xx && matches.is_empty() {
        return Ok(None);
    }
    if matches.is_empty() {
        let Some((parent, key)) = path.new_field(&doc.0)? else {
            return Ok(None);
        };
        if let Some(obj) = Arc::make_mut(&mut doc.0)
            .pointer_mut(&parent)
            .and_then(Value::as_object_mut)
        {
            obj.insert(key, value);
        } else {
            return Ok(None);
        }
    } else {
        let root = Arc::make_mut(&mut doc.0);
        for pointer in matches {
            if let Some(target) = root.pointer_mut(&pointer) {
                if merging {
                    merge(target, &value)
                } else {
                    *target = value.clone()
                }
            }
        }
    }
    Ok(Some(doc))
}
impl Db {
    fn document(&self, key: &Bytes) -> Result<Option<Document>> {
        match self.get(key) {
            Some(Object::Json(d)) => Ok(Some(d.clone())),
            None => Ok(None),
            _ => Err(WRONG),
        }
    }
    pub(super) fn json_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        if op == Jsonmset {
            if !a.len().is_multiple_of(3) {
                return Err(ARITY);
            }
            let mut docs = imbl::OrdMap::new();
            let mut matched = true;
            for triple in a.chunks_exact(3) {
                let key = &triple[0];
                self.expire_key(key, now);
                let original = self.document(key)?;
                let path = Path::parse(&triple[1])?;
                let value = parse(&triple[2])?;
                if path.root() {
                    docs.insert(key.clone(), Document(Arc::new(value)));
                    continue;
                }
                let original = original.ok_or("ERR a new document must be created at the root")?;
                let locations = path.locations(&original.0)?;
                let mut current = docs.get(key).cloned().unwrap_or_else(|| original.clone());
                if locations.is_empty() {
                    let target = path.new_field(&original.0)?;
                    if let Some((parent, name)) = target
                        && original.0.pointer(&parent).is_some_and(Value::is_object)
                        && let Some(object) = Arc::make_mut(&mut current.0)
                            .pointer_mut(&parent)
                            .and_then(Value::as_object_mut)
                    {
                        object.insert(name, value);
                    } else {
                        matched = false;
                        continue;
                    }
                } else {
                    for p in locations {
                        if let Some(node) = Arc::make_mut(&mut current.0).pointer_mut(&p) {
                            *node = value.clone()
                        } else {
                            matched = false;
                        }
                    }
                }
                docs.insert(key.clone(), current);
            }
            for (key, doc) in docs {
                self.update(&key, Object::Json(doc));
            }
            return Ok(if matched { Reply::ok() } else { Reply::Null });
        }
        if op == Jsonmget {
            let (path, keys) = a.split_last().ok_or(ARITY)?;
            let path = Path::parse(path)?;
            let mut out = Vec::new();
            for key in keys {
                self.expire_key(key, now);
                let value = self.document(key).ok().flatten();
                let reply = if let Some(doc) = value {
                    match read::selected(&doc.0, &path, path.modern) {
                        Ok(v) => bulk(&v),
                        Err(_) => Reply::Null,
                    }
                } else {
                    Reply::Null
                };
                out.push(reply);
            }
            return Ok(Reply::Array(out));
        }
        if op == Jsondebug {
            return self.json_debug(a, now);
        }
        let key = &a[0];
        let doc = self.document(key)?;
        if matches!(op, Jsonset | Jsonmerge) {
            let result = set_value(
                doc,
                &Path::parse(&a[1])?,
                parse(&a[2])?,
                a.get(3),
                op == Jsonmerge,
            )?;
            if let Some(doc) = result {
                self.update(key, Object::Json(doc));
                return Ok(Reply::ok());
            }
            return Ok(Reply::Null);
        }
        if matches!(
            op,
            Jsonget
                | Jsontype
                | Jsonstrlen
                | Jsonarrlen
                | Jsonarrindex
                | Jsonobjlen
                | Jsonobjkeys
                | Jsonresp
        ) {
            return read::command(op, doc.as_ref().map(|d| d.0.as_ref()), &a[1..]);
        }
        self.json_write(op, key, doc, &a[1..])
    }
}
