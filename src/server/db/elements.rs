use super::*;
use imbl::{HashMap as Index, Vector};

#[derive(Clone, Default)]
pub(super) struct ElementLog {
    live: Index<Bytes, Index<Bytes, u64>>,
    changes: Vector<ElementChange>,
}

#[derive(Clone)]
struct ElementChange {
    revision: u64,
    key: Bytes,
    kind: &'static str,
    names: Arc<Vec<Bytes>>,
}

impl Object {
    fn element_names(&self, names: &mut BTreeSet<Bytes>) {
        match self {
            Self::String(_) | Self::Custom(_) => {}
            Self::Hash(h) => names.extend(h.keys().cloned()),
            Self::HashWithExpiry(h) => names.extend(h.values.keys().cloned()),
            Self::Set(s) => names.extend(s.iter().cloned()),
            Self::Sorted(z) => names.extend(z.scores.keys().cloned()),
            Self::List(l) => names.extend((0..l.len()).map(|i| Bytes::from(i.to_string()))),
            Self::Stream(s) => s.element_names(None, names),
            Self::Json(d) => d.element_names(names),
            Self::Series(s) => names.extend(s.samples.keys().map(|n| Bytes::from(n.to_string()))),
            Self::Vector(v) => names.extend(v.names.keys().cloned()),
            Self::Sketch(_) | Self::Crdt(_) => {}
        }
    }
    fn element(&self, name: &Bytes) -> Option<(Reply, i64)> {
        let value = match self {
            Self::String(_) | Self::Custom(_) => return None,
            Self::Hash(h) => Reply::Bulk(h.get(name)?.clone()),
            Self::HashWithExpiry(h) => {
                return Some((
                    Reply::Bulk(h.values.get(name)?.clone()),
                    h.deadlines.get(name).copied().unwrap_or(-1),
                ));
            }
            Self::Set(s) if s.contains(name) => Reply::Int(1),
            Self::Set(_) => return None,
            Self::Sorted(z) => Reply::Double(*z.scores.get(name)?),
            Self::List(l) => l.get(usize::try_from(integer(name).ok()?).ok()?)?.reply(),
            Self::Stream(s) => s.element(name)?,
            Self::Json(d) => d.element(name)?,
            Self::Series(s) => Reply::Double(*s.samples.get(&integer(name).ok()?)?),
            Self::Vector(v) => v.element(name)?,
            Self::Sketch(_) | Self::Crdt(_) => return None,
        };
        Some((value, -1))
    }
    fn same_elements(&self, other: &Object) -> bool {
        match (self, other) {
            (Self::String(_), Self::String(_)) => true,
            (Self::Vector(a), Self::Vector(b)) => a.nodes.ptr_eq(&b.nodes),
            (Self::Json(a), Self::Json(b)) => Arc::ptr_eq(&a.0, &b.0),
            (Self::Series(a), Self::Series(b)) => a.samples.ptr_eq(&b.samples),
            (Self::Hash(a), Self::Hash(b)) => a.ptr_eq(b),
            (Self::HashWithExpiry(a), Self::HashWithExpiry(b)) => {
                a.values.ptr_eq(&b.values) && a.deadlines.ptr_eq(&b.deadlines)
            }
            (Self::Set(a), Self::Set(b)) => a.ptr_eq(b),
            (Self::List(a), Self::List(b)) => a.ptr_eq(b),
            (Self::Sorted(a), Self::Sorted(b)) => a.scores.ptr_eq(&b.scores),
            _ => false,
        }
    }
}

impl Db {
    pub(super) fn record_elements(
        &mut self,
        key: &Bytes,
        after: Option<&Object>,
        fields: Option<&[Bytes]>,
    ) {
        let revision = self.data.revision + 1;
        let floor = revision.saturating_sub(self.data.capacity as u64);
        while self
            .element_log
            .changes
            .front()
            .is_some_and(|e| e.revision <= floor)
        {
            self.element_log.changes.pop_front();
        }
        let before = self.get(key);
        if before.zip(after).is_some_and(|(a, b)| a.same_elements(b)) {
            return;
        }
        let a_kind = before.map(Object::name);
        let b_kind = after.map(Object::name);
        if ![a_kind, b_kind]
            .into_iter()
            .flatten()
            .any(|kind| kind != "string")
        {
            return;
        }
        let mut candidates = BTreeSet::new();
        if a_kind == b_kind
            && let Some(fields) = fields
        {
            candidates.extend(fields.iter().cloned());
        } else if let (Some(Object::Stream(a)), Some(Object::Stream(b))) = (before, after) {
            b.element_names(Some(a), &mut candidates);
        } else if let (Some(Object::Series(a)), Some(Object::Series(b))) = (before, after) {
            use imbl::ordmap::DiffItem;
            candidates.extend(a.samples.diff(&b.samples).map(|d| match d {
                DiffItem::Add(k, _)
                | DiffItem::Remove(k, _)
                | DiffItem::Update { new: (k, _), .. } => Bytes::from(k.to_string()),
            }));
        } else if let (Some(Object::List(a)), Some(Object::List(b))) = (before, after) {
            candidates.extend(
                a.iter()
                    .zip(b)
                    .enumerate()
                    .filter(|(_, (a, b))| !a.same(b))
                    .map(|(i, _)| Bytes::from(i.to_string())),
            );
            candidates.extend(
                (a.len().min(b.len())..a.len().max(b.len())).map(|i| Bytes::from(i.to_string())),
            );
        } else {
            if let Some(old) = before {
                old.element_names(&mut candidates);
            }
            if let Some(new) = after {
                new.element_names(&mut candidates);
            }
        }
        let mut names = Vec::new();
        let mut live = self.element_log.live.get(key).cloned().unwrap_or_default();
        for name in candidates {
            let present = if let Some(Object::List(list)) = after {
                let index = usize::try_from(integer(&name).unwrap_or(-1)).unwrap_or(usize::MAX);
                let next = list.get(index);
                if let Some(Object::List(old)) = before
                    && old.get(index).zip(next).is_some_and(|(a, b)| a.same(b))
                {
                    continue;
                }
                next.is_some()
            } else {
                let next = after.and_then(|o| o.element(&name));
                if a_kind == b_kind && next == before.and_then(|o| o.element(&name)) {
                    continue;
                }
                next.is_some()
            };
            if present {
                live.insert(name.clone(), revision);
            } else {
                live.remove(&name);
            }
            names.push(name);
        }
        if names.is_empty() && a_kind == b_kind {
            return;
        }
        if live.is_empty() {
            self.element_log.live.remove(key);
        } else {
            self.element_log.live.insert(key.clone(), live);
        }
        self.element_log.changes.push_back(ElementChange {
            key: key.clone(),
            revision,
            kind: b_kind.unwrap_or("none"),
            names: Arc::new(names),
        });
    }
    pub(super) fn element_command(&self, op: Op, args: &[Bytes]) -> Result<Reply> {
        if !super::super::arity(op, args.len()) {
            return Err(ARITY);
        }
        let key = &args[0];
        let live = self.element_log.live.get(key);
        let value = self.get(key);
        if op == Op::Rvelemchanges {
            if args[1] != self.epoch {
                return Err("LAGGED table epoch changed");
            }
            let seen = u64::try_from(integer(&args[2])?).map_err(|_| INTEGER)?;
            let limit = usize::try_from(integer(&args[3])?)
                .ok()
                .filter(|n| (1..=4096).contains(n))
                .ok_or(INTEGER)?;
            let floor = self.data.revision - self.data.events.len() as u64;
            if seen < floor || seen > self.data.revision {
                return Err("LAGGED element history unavailable");
            }
            let mut changes = self
                .element_log
                .changes
                .iter()
                .filter(|e| e.revision > seen && e.key == key);
            let mut batches = Vec::new();
            let mut last = seen;
            for batch in changes.by_ref().take(limit) {
                let event = &self.data.events[(batch.revision - floor - 1) as usize];
                let rows = batch
                    .names
                    .iter()
                    .map(|name| {
                        let (value, expiry) = event
                            .value
                            .as_ref()
                            .and_then(|o| o.element(name))
                            .unwrap_or((Reply::Null, -2));
                        Reply::Array(vec![Reply::Bulk(name.clone()), value, Reply::Int(expiry)])
                    })
                    .collect();
                last = batch.revision;
                batches.push(Reply::Array(vec![
                    Reply::Int(last as i64),
                    Reply::text(batch.kind),
                    Reply::Array(rows),
                ]));
            }
            if changes.next().is_none() {
                last = self.data.revision;
            }
            return Ok(Reply::Array(vec![
                Reply::Int(last as i64),
                Reply::Array(batches),
            ]));
        }
        if matches!(value, Some(Object::String(_) | Object::Custom(_))) {
            return Err(WRONG);
        }
        if op == Op::Rvelemrev {
            return Ok(live
                .and_then(|m| m.get(&args[1]))
                .map_or(Reply::Null, |r| Reply::Int(*r as i64)));
        }
        let mut rows = Vec::new();
        if let (Some(live), Some(value)) = (live, value) {
            let mut fields: Vec<_> = live.iter().collect();
            fields.sort_unstable_by_key(|(name, _)| *name);
            for (name, rev) in fields {
                if let Some((val, expiry)) = value.element(name) {
                    rows.push(Reply::Array(vec![
                        Reply::Bulk(name.clone()),
                        Reply::Int(*rev as i64),
                        val,
                        Reply::Int(expiry),
                    ]));
                }
            }
        }
        Ok(Reply::Array(vec![
            Reply::Bulk(self.epoch.clone()),
            Reply::Int(self.data.revision as i64),
            Reply::text(value.map_or("none", Object::name)),
            Reply::Array(rows),
        ]))
    }
}
