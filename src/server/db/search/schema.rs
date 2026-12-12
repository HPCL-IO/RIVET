use super::*;
use serde_json::Value;
use serde_json_path::JsonPath;
#[derive(Clone, Copy, PartialEq)]
pub(in crate::server) enum Source {
    Hash,
    Json,
}
#[derive(Clone, Copy, PartialEq)]
pub(in crate::server::db) enum Metric {
    L2,
    Cosine,
    Inner,
}
#[derive(Clone, Copy, PartialEq)]
pub(in crate::server::db) enum Scalar {
    F32,
    F64,
}
#[derive(Clone)]
pub(in crate::server::db) enum Kind {
    Text {
        weight: f64,
        stem: bool,
    },
    Tag {
        separator: Option<char>,
        sensitive: bool,
    },
    Numeric,
    Vector {
        scalar: Scalar,
        dim: usize,
        metric: Metric,
    },
}
#[derive(Clone)]
pub(in crate::server::db) struct Field {
    pub attribute: Bytes,
    pub name: Bytes,
    pub kind: Kind,
    pub sortable: bool,
    pub unf: bool,
    pub indexed: bool,
    path: Option<JsonPath>,
}
#[derive(Clone)]
pub(in crate::server) struct Schema {
    pub(in crate::server::db) source: Source,
    pub(in crate::server) prefixes: Vec<Bytes>,
    pub(in crate::server::db) fields: Vec<Field>,
    pub(in crate::server::db) custom_stops: bool,
    pub(in crate::server::db) stops: std::collections::HashSet<String>,
}
fn take<'a>(args: &mut std::slice::Iter<'a, Bytes>) -> Result<&'a Bytes> {
    args.next().ok_or(SYNTAX)
}
pub(super) fn utf(b: &[u8]) -> Result<&str> {
    std::str::from_utf8(b).map_err(|_| SYNTAX)
}
pub(super) fn argn(b: &Bytes) -> Result<usize> {
    usize::try_from(integer(b)?).map_err(|_| SYNTAX)
}
pub(super) fn number(b: &[u8]) -> Result<f64> {
    utf(b)?
        .parse::<f64>()
        .ok()
        .filter(|x| !x.is_nan())
        .ok_or(SYNTAX)
}
fn vector(args: &mut std::slice::Iter<'_, Bytes>) -> Result<Kind> {
    let method = take(args)?;
    if !eq(method, b"FLAT") {
        return Err("ERR unsupported vector index algorithm");
    }
    let params = argn(take(args)?)?;
    if !params.is_multiple_of(2) || params > args.len() {
        return Err(SYNTAX);
    }
    let (mut scalar, mut dim, mut metric) = (None, None, None);
    for _ in 0..params / 2 {
        let k = take(args)?;
        let v = take(args)?;
        if eq(k, b"TYPE") {
            scalar = Some(if eq(v, b"FLOAT32") {
                Scalar::F32
            } else if eq(v, b"FLOAT64") {
                Scalar::F64
            } else {
                return Err(SYNTAX);
            })
        } else if eq(k, b"DIM") {
            let d = argn(v)?;
            if !(1..=65536).contains(&d) {
                return Err(SYNTAX);
            }
            dim = Some(d)
        } else if eq(k, b"DISTANCE_METRIC") {
            metric = Some(if eq(v, b"L2") {
                Metric::L2
            } else if eq(v, b"COSINE") {
                Metric::Cosine
            } else if eq(v, b"IP") {
                Metric::Inner
            } else {
                return Err(SYNTAX);
            })
        } else if eq(k, b"INITIAL_CAP") || eq(k, b"BLOCK_SIZE") {
            argn(v)?;
        } else {
            return Err(SYNTAX);
        }
    }
    Ok(Kind::Vector {
        scalar: scalar.ok_or(SYNTAX)?,
        dim: dim.ok_or(SYNTAX)?,
        metric: metric.ok_or(SYNTAX)?,
    })
}
impl Schema {
    pub(in crate::server) fn parse(a: &[Bytes]) -> Result<Self> {
        let mut custom_stops = false;
        let mut source = Source::Hash;
        let mut prefixes = vec![Bytes::new()];
        let mut stops:std::collections::HashSet<_>="a is the an and are as at be but by for if in into it no not of on or such that their then there these they this to was will with".split_whitespace().map(String::from).collect();
        let mut args = a.iter();
        loop {
            let key = take(&mut args)?;
            if eq(key, b"SCHEMA") {
                break;
            }
            if eq(key, b"ON") {
                let s = take(&mut args)?;
                source = if eq(s, b"HASH") {
                    Source::Hash
                } else if eq(s, b"JSON") {
                    Source::Json
                } else {
                    return Err(SYNTAX);
                }
            } else if eq(key, b"PREFIX") {
                let n = argn(take(&mut args)?)?;
                if n == 0 || n > 256 || n > args.len() {
                    return Err(SYNTAX);
                }
                prefixes = args.by_ref().take(n).cloned().collect()
            } else if eq(key, b"STOPWORDS") {
                custom_stops = true;
                let n = argn(take(&mut args)?)?;
                if n > 4096 || n > args.len() {
                    return Err(SYNTAX);
                }
                stops = args
                    .by_ref()
                    .take(n)
                    .map(|b| utf(b).map(|s| s.to_lowercase()))
                    .collect::<Result<_>>()?
            } else if eq(key, b"LANGUAGE") {
                if !eq(take(&mut args)?, b"english") {
                    return Err("ERR unsupported index language");
                }
            } else {
                return Err("ERR unsupported index option");
            }
        }
        let mut fields = vec![];
        let mut seen = std::collections::HashSet::new();
        while let Some(attribute) = args.next() {
            if fields.len() >= 256 {
                return Err("ERR too many index fields");
            }
            let name = if args.as_slice().first().is_some_and(|b| eq(b, b"AS")) {
                args.next();
                take(&mut args)?
            } else {
                attribute
            };
            if !seen.insert(name.clone()) {
                return Err("ERR duplicate field name");
            }
            let t = take(&mut args)?;
            let mut kind = if eq(t, b"TEXT") {
                Kind::Text {
                    weight: 1.,
                    stem: true,
                }
            } else if eq(t, b"TAG") {
                Kind::Tag {
                    separator: (source == Source::Hash).then_some(','),
                    sensitive: false,
                }
            } else if eq(t, b"NUMERIC") {
                Kind::Numeric
            } else if eq(t, b"VECTOR") {
                vector(&mut args)?
            } else {
                return Err("ERR unknown field type");
            };
            let (mut sortable, mut indexed) = (false, true);
            let mut unf = source == Source::Json || matches!(kind, Kind::Numeric);
            while let Some(opt) = args.as_slice().first() {
                if eq(opt, b"SORTABLE") {
                    args.next();
                    sortable = true;
                    if args.as_slice().first().is_some_and(|v| eq(v, b"UNF")) {
                        args.next();
                        unf = true;
                    }
                } else if eq(opt, b"NOINDEX") {
                    args.next();
                    indexed = false
                } else if eq(opt, b"NOSTEM") {
                    args.next();
                    let Kind::Text { stem, .. } = &mut kind else {
                        return Err(SYNTAX);
                    };
                    *stem = false
                } else if eq(opt, b"WEIGHT") {
                    args.next();
                    let Kind::Text { weight, .. } = &mut kind else {
                        return Err(SYNTAX);
                    };
                    *weight = number(take(&mut args)?)?;
                    if !weight.is_finite() || *weight <= 0. {
                        return Err(SYNTAX);
                    }
                } else if eq(opt, b"CASESENSITIVE") {
                    args.next();
                    let Kind::Tag { sensitive, .. } = &mut kind else {
                        return Err(SYNTAX);
                    };
                    *sensitive = true
                } else if eq(opt, b"SEPARATOR") {
                    args.next();
                    let Kind::Tag { separator, .. } = &mut kind else {
                        return Err(SYNTAX);
                    };
                    let mut ch = utf(take(&mut args)?)?.chars();
                    *separator = Some(ch.next().ok_or(SYNTAX)?);
                    if ch.next().is_some() {
                        return Err(SYNTAX);
                    }
                } else {
                    break;
                }
            }
            let path = if source == Source::Json {
                Some(JsonPath::parse(utf(attribute)?).map_err(|_| SYNTAX)?)
            } else {
                None
            };
            fields.push(Field {
                attribute: attribute.clone(),
                name: name.clone(),
                kind,
                sortable,
                unf,
                indexed,
                path,
            })
        }
        if fields.is_empty() {
            return Err(SYNTAX);
        }
        Ok(Self {
            source,
            prefixes,
            fields,
            custom_stops,
            stops,
        })
    }
    pub(super) fn field(&self, name: &[u8]) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }
}
impl Field {
    pub(super) fn values(&self, obj: &Object) -> Vec<Bytes> {
        match obj {
            Object::Hash(h) => h.get(&self.attribute).into_iter().cloned().collect(),
            Object::HashWithExpiry(h) => {
                h.values.get(&self.attribute).into_iter().cloned().collect()
            }
            Object::Json(d) => self
                .path
                .as_ref()
                .map(|path| {
                    path.query(&d.0)
                        .all()
                        .iter()
                        .flat_map(|v| {
                            let arr = match (v, &self.kind) {
                                (Value::Array(a), Kind::Vector { .. }) => {
                                    vec![Value::Array(a.clone())]
                                }
                                (Value::Array(a), _) => a.clone(),
                                (v, _) => vec![(*v).clone()],
                            };
                            arr.into_iter()
                                .filter(|v| !v.is_null())
                                .map(|v| {
                                    v.as_str().map_or_else(
                                        || Bytes::from(v.to_string()),
                                        |s| Bytes::copy_from_slice(s.as_bytes()),
                                    )
                                })
                                .collect::<Vec<_>>()
                        })
                        .collect()
                })
                .unwrap_or_default(),
            _ => vec![],
        }
    }
}
