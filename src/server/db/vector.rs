use super::*;
mod filter;
pub(in crate::server::db) mod graph;
pub(in crate::server) use graph::VectorSet;
use graph::{Node, Quant};
use std::sync::atomic::{AtomicU64, Ordering};

const EMPTY: &str = "ERR key does not exist";
static NEXT_ID: AtomicU64 = AtomicU64::new(0);
fn number(value: &Bytes, min: usize, max: usize) -> Result<usize> {
    usize::try_from(integer(value)?)
        .ok()
        .filter(|n| (min..=max).contains(n))
        .ok_or(SYNTAX)
}
fn scalar(x: &Bytes) -> Result<f32> {
    std::str::from_utf8(x)
        .ok()
        .and_then(|s| s.parse::<f32>().ok())
        .filter(|v| v.is_finite())
        .ok_or(SYNTAX)
}
fn input(a: &[Bytes]) -> Result<(Vec<f32>, usize)> {
    let kind = a.first().ok_or(SYNTAX)?;
    let arg = a.get(1).ok_or(SYNTAX)?;
    let (v, end) = if eq(kind, b"VALUES") {
        let n = number(arg, 1, 65536)?;
        (
            a.get(2..2 + n)
                .ok_or(SYNTAX)?
                .iter()
                .map(scalar)
                .collect::<Result<Vec<_>>>()?,
            2 + n,
        )
    } else if eq(kind, b"FP32") {
        if arg.is_empty() || !arg.len().is_multiple_of(4) || arg.len() > 65536 * 4 {
            return Err(SYNTAX);
        }
        (
            arg.chunks_exact(4)
                .map(|x| f32::from_le_bytes(x.try_into().unwrap()))
                .collect(),
            2,
        )
    } else {
        return Err(SYNTAX);
    };
    if v.iter().any(|x| !x.is_finite()) {
        return Err(SYNTAX);
    }
    Ok((v, end))
}
fn raw(node: &Node, mode: Quant) -> Reply {
    let mut parts = vec![
        Reply::text(mode.name()),
        Reply::Bulk(node.embedding.raw.clone()),
        Reply::Double(node.embedding.norm.into()),
    ];
    if mode == Quant::Byte {
        parts.push(Reply::Double(node.embedding.range.into()))
    }
    Reply::Array(parts)
}
pub(in crate::server::db) fn allocate_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}
impl VectorSet {
    pub(super) fn element(&self, name: &Bytes) -> Option<Reply> {
        let node = self.nodes.get(self.names.get(name)?)?;
        Some(Reply::Array(vec![
            raw(node, self.quant),
            node.attributes.clone().map_or(Reply::Null, Reply::Bulk),
        ]))
    }
    pub(super) fn info(&self) -> Reply {
        let max = self.entry.map_or(0, |n| self.nodes[&n].layers.len() - 1);
        let mut pairs = vec![(Reply::text("quant-type"), Reply::text(self.quant.name()))];
        pairs.extend(
            [
                ("hnsw-m", self.m as u64),
                ("vector-dim", self.dim as u64),
                (
                    "projection-input-dim",
                    if self.projection.is_some() {
                        self.input as u64
                    } else {
                        0
                    },
                ),
                ("size", self.names.len() as u64),
                ("max-level", max as u64),
                (
                    "attributes-count",
                    self.nodes
                        .values()
                        .filter(|n| n.attributes.is_some())
                        .count() as u64,
                ),
                ("vset-uid", self.uid),
                ("hnsw-max-node-uid", self.last),
            ]
            .into_iter()
            .map(|(k, v)| (Reply::text(k), Reply::Int(v as i64))),
        );
        Reply::Map(pairs)
    }
    fn sim(&self, a: &[Bytes]) -> Result<Reply> {
        let (query, offset) = if eq(&a[0], b"ELE") {
            let id = self
                .names
                .get(a.get(1).ok_or(SYNTAX)?)
                .ok_or("ERR element not found")?;
            (self.prepare_member(&self.nodes[id])?, 2)
        } else {
            let (v, n) = input(a)?;
            (self.prepare(v)?, n)
        };
        let mut args = a[offset..].iter();
        let mut scores = false;
        let mut attrs = false;
        let mut count = 10;
        let mut ef = 200;
        let mut filter = None;
        let mut filter_ef = 0;
        let mut truth = false;
        let mut epsilon = 1.;
        while let Some(flag) = args.next() {
            if eq(flag, b"WITHSCORES") {
                scores = true
            } else if eq(flag, b"WITHATTRIBS") {
                attrs = true
            } else if eq(flag, b"TRUTH") {
                truth = true
            } else if eq(flag, b"NOTHREAD") {
            } else if eq(flag, b"COUNT") {
                count = number(args.next().ok_or(SYNTAX)?, 1, usize::MAX)?
            } else if eq(flag, b"EF") {
                ef = number(args.next().ok_or(SYNTAX)?, 1, 1_000_000)?
            } else if eq(flag, b"FILTER-EF") {
                filter_ef = number(args.next().ok_or(SYNTAX)?, 0, usize::MAX)?
            } else if eq(flag, b"FILTER") {
                filter = Some(filter::Expression::parse(args.next().ok_or(SYNTAX)?)?)
            } else if eq(flag, b"EPSILON") {
                epsilon = scalar(args.next().ok_or(SYNTAX)?)?;
                if epsilon <= 0. {
                    return Err(SYNTAX);
                }
            } else {
                return Err(SYNTAX);
            }
        }
        let effort = if filter.is_some() {
            if filter_ef > 0 {
                filter_ef.max(ef).max(count)
            } else {
                self.nodes.len()
            }
        } else {
            ef.max(count)
        };
        let mut arr = Vec::new();
        let mut map = Vec::new();
        let result = self
            .nearest(&query, effort, truth)
            .into_iter()
            .take_while(|(d, _)| *d <= epsilon * 2.)
            .filter(|(_, id)| {
                filter
                    .as_ref()
                    .is_none_or(|f| f.matches(self.nodes[id].attributes.as_deref()))
            })
            .take(count);
        for (dist, id) in result {
            let n = &self.nodes[&id];
            let name = Reply::Bulk(n.name.clone());
            arr.push(name.clone());
            if scores || attrs {
                let mut values = Vec::new();
                if scores {
                    values.push(Reply::Double(1. - f64::from(dist) / 2.))
                }
                if attrs {
                    values.push(n.attributes.clone().map_or(Reply::Null, Reply::Bulk))
                }
                arr.extend(values.iter().cloned());
                map.push((
                    name,
                    if values.len() == 1 {
                        values.pop().unwrap()
                    } else {
                        Reply::Array(values)
                    },
                ))
            }
        }
        Ok(if scores || attrs {
            Reply::Protocol(Box::new(Reply::Array(arr)), Box::new(Reply::Map(map)))
        } else {
            Reply::Array(arr)
        })
    }
}
impl Db {
    pub(super) fn vector_command(&mut self, op: Op, a: &[Bytes]) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let key = &a[0];
        let old = match self.get(key) {
            Some(Object::Vector(s)) => Some(s.as_ref()),
            None => None,
            _ => return Err(WRONG),
        };
        if op == Vadd {
            let mut start = 1;
            let mut reduce = None;
            if eq(&a[start], b"REDUCE") {
                reduce = Some(number(a.get(start + 1).ok_or(SYNTAX)?, 1, 65536)?);
                start += 2
            }
            let (v, n) = input(&a[start..])?;
            let name = a.get(start + n).ok_or(ARITY)?;
            let mut args = a[start + n + 1..].iter();
            let mut mode = Quant::Byte;
            let mut m = 16;
            let mut ef = 200;
            let mut attrs = None;
            while let Some(flag) = args.next() {
                if eq(flag, b"CAS") {
                } else if eq(flag, b"NOQUANT") {
                    mode = Quant::Float
                } else if eq(flag, b"BIN") {
                    mode = Quant::Binary
                } else if eq(flag, b"Q8") {
                    mode = Quant::Byte
                } else if eq(flag, b"M") {
                    m = number(args.next().ok_or(SYNTAX)?, 4, 4096)?
                } else if eq(flag, b"EF") {
                    ef = number(args.next().ok_or(SYNTAX)?, 1, 1_000_000)?
                } else if eq(flag, b"SETATTR") {
                    attrs = Some(args.next().ok_or(SYNTAX)?.clone())
                } else {
                    return Err(SYNTAX);
                }
            }
            let mut set = if let Some(old) = old {
                if reduce.is_none() && v.len() != old.dim {
                    return Err("ERR vector dimension mismatch");
                }
                if old.m != m
                    || old.quant != mode
                    || reduce.is_some_and(|d| old.projection.is_none() || d != old.dim)
                {
                    return Err(SYNTAX);
                }
                old.clone()
            } else {
                VectorSet::new(v.len(), reduce, mode, m, allocate_id())?
            };
            let v = set.prepare(v)?;
            let added = set.insert(name.clone(), v, attrs, ef)?;
            self.store_elements(
                key,
                Object::Vector(Box::new(set)),
                self.deadlines.get(key).copied(),
                Some(std::slice::from_ref(name)),
            );
            return Ok(Reply::Bool(added));
        }
        let node = a
            .get(1)
            .and_then(|n| old.and_then(|s| s.names.get(n).and_then(|id| s.nodes.get(id))));
        match op {
            Vcard => Ok(Reply::Int(old.map_or(0, |s| s.names.len()) as i64)),
            Vdim => Ok(Reply::Int(old.ok_or(EMPTY)?.dim as i64)),
            Vinfo => Ok(old.map_or(Reply::Null, VectorSet::info)),
            Vismember => Ok(Reply::Bool(node.is_some())),
            Vgetattr => Ok(node
                .and_then(|n| n.attributes.clone())
                .map_or(Reply::Null, Reply::Bulk)),
            Vsetattr | Vrem => {
                if node.is_none() {
                    return Ok(Reply::Bool(false));
                }
                let mut set = old.unwrap().clone();
                if op == Vrem {
                    set.remove_node(&a[1]);
                } else {
                    let id = set.names[&a[1]];
                    set.nodes.get_mut(&id).unwrap().attributes =
                        (!a[2].is_empty()).then(|| a[2].clone())
                }
                if set.names.is_empty() {
                    self.delete(key);
                } else {
                    self.store_elements(
                        key,
                        Object::Vector(Box::new(set)),
                        self.deadlines.get(key).copied(),
                        Some(std::slice::from_ref(&a[1])),
                    )
                }
                Ok(Reply::Bool(true))
            }
            Vemb => {
                let raw_output = a.len() > 2;
                if raw_output && !eq(&a[2], b"RAW") {
                    return Err(SYNTAX);
                }
                let (Some(s), Some(n)) = (old, node) else {
                    return Ok(Reply::Null);
                };
                Ok(if raw_output {
                    raw(n, s.quant)
                } else {
                    Reply::Array(
                        n.embedding
                            .unpack(s.quant, s.dim)
                            .into_iter()
                            .map(|v| Reply::Double(v.into()))
                            .collect(),
                    )
                })
            }
            Vlinks => {
                let scores = a.len() > 2;
                if scores && !eq(&a[2], b"WITHSCORES") {
                    return Err(SYNTAX);
                }
                let (Some(s), Some(n)) = (old, node) else {
                    return Ok(Reply::Null);
                };
                Ok(Reply::Array(
                    n.layers
                        .iter()
                        .rev()
                        .map(|layer| {
                            if scores {
                                Reply::Map(
                                    layer
                                        .iter()
                                        .map(|id| {
                                            (
                                                Reply::Bulk(s.nodes[id].name.clone()),
                                                Reply::Double(
                                                    1. - f64::from(s.distance(&n.embedding, *id))
                                                        / 2.,
                                                ),
                                            )
                                        })
                                        .collect(),
                                )
                            } else {
                                collection(layer.iter().map(|id| s.nodes[id].name.clone()))
                            }
                        })
                        .collect(),
                ))
            }
            Vsim => old.map_or_else(|| Ok(Reply::Array(vec![])), |s| s.sim(&a[1..])),
            Vrange => {
                use std::ops::Bound;
                let bound = |b: &Bytes, lo: bool| -> Result<Bound<Bytes>> {
                    match b.first() {
                        Some(b'-') if lo && b.len() == 1 => Ok(Bound::Unbounded),
                        Some(b'+') if !lo && b.len() == 1 => Ok(Bound::Unbounded),
                        Some(b'[') => Ok(Bound::Included(b.slice(1..))),
                        Some(b'(') => Ok(Bound::Excluded(b.slice(1..))),
                        _ => Err(SYNTAX),
                    }
                };
                let start = bound(&a[1], true)?;
                let end = bound(&a[2], false)?;
                let count = a.get(3).map(|v| integer(v)).transpose()?.unwrap_or(-1);
                let count = usize::try_from(count).unwrap_or(usize::MAX);
                Ok(old.map_or_else(
                    || Reply::Array(vec![]),
                    |s| {
                        collection(
                            s.names
                                .range((start, end))
                                .take(count)
                                .map(|(k, _)| k.clone()),
                        )
                    },
                ))
            }
            Vrandmember => {
                let requested = a.get(1).map(|v| integer(v)).transpose()?;
                let Some(s) = old else {
                    return Ok(if requested.is_some() {
                        Reply::Array(vec![])
                    } else {
                        Reply::Null
                    });
                };
                let count = requested.unwrap_or(1);
                let mut names: Vec<_> = s.names.keys().cloned().collect();
                let n = if count < 0 {
                    count.unsigned_abs()
                } else {
                    (count as u64).min(names.len() as u64)
                };
                if n > 2_000_000 {
                    return Err("ERR response exceeds size limit");
                }
                let mut out = Vec::new();
                for _ in 0..n {
                    let idx = super::sorted::random::index(names.len())?;
                    out.push(Reply::Bulk(if count < 0 {
                        names[idx].clone()
                    } else {
                        names.swap_remove(idx)
                    }))
                }
                Ok(if requested.is_some() {
                    Reply::Array(out)
                } else {
                    out.pop().unwrap_or(Reply::Null)
                })
            }
            _ => Err(ARITY),
        }
    }
}
