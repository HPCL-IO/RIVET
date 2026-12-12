mod list;
use super::*;
use imbl::{HashMap as Index, Vector};

#[derive(Clone, Default)]
pub(super) struct ElementLog {
    live: Index<Bytes, Index<Bytes, u64>>,
    lists: Index<Bytes, list::Revisions>,
    changes: Vector<ElementChange>,
}

#[derive(Clone)]
struct ElementChange {
    revision: u64,
    key: Bytes,
    kind: &'static str,
    names: Names,
}

#[derive(Clone)]
enum Names {
    Field(Bytes),
    Fields(Arc<Vec<Bytes>>),
    List(Arc<Vec<std::ops::Range<usize>>>),
}

impl Names {
    fn ordered(&self) -> std::borrow::Cow<'_, [Bytes]> {
        match self {
            Self::Field(name) => std::borrow::Cow::Borrowed(std::slice::from_ref(name)),
            Self::Fields(names) => std::borrow::Cow::Borrowed(names),
            Self::List(ranges) => {
                let mut names: Vec<Bytes> = ranges
                    .iter()
                    .cloned()
                    .flatten()
                    .map(|i| i.to_string().into())
                    .collect();
                names.sort_unstable();
                std::borrow::Cow::Owned(names)
            }
        }
    }
}

impl Object {
    fn element_names(&self, names: &mut BTreeSet<Bytes>) {
        match self {
            Self::String(_) | Self::Custom(_) => {}
            Self::Hash(h) => names.extend(h.keys()),
            Self::HashWithExpiry(h) => names.extend(h.values.keys()),
            Self::Set(s) => names.extend(s.iter()),
            Self::Sorted(z) => names.extend(z.members()),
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
            Self::Hash(h) => Reply::Bulk(h.get(name)?),
            Self::HashWithExpiry(h) => {
                return Some((
                    Reply::Bulk(h.values.get(name)?),
                    h.deadlines.get(name).copied().unwrap_or(-1),
                ));
            }
            Self::Set(s) if s.contains(name) => Reply::Int(1),
            Self::Set(_) => return None,
            Self::Sorted(z) => Reply::Double(z.score(name)?),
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
            (Self::Sorted(a), Self::Sorted(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
}

impl Db {
    pub(super) fn trim_element_history(&mut self) {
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
    }
    pub(super) fn record_elements(
        &mut self,
        key: &Bytes,
        after: Option<&Object>,
        fields: Option<&[Bytes]>,
    ) {
        let revision = self.data.revision + 1;
        let before = self.data.entries.get(key).map(|entry| &entry.value);
        if before.zip(after).is_some_and(|(a, b)| a.same_elements(b)) {
            return;
        }
        let a_kind = before.map(Object::name);
        let b_kind = after.map(Object::name);
        if matches!(before, None | Some(Object::List(_)))
            && matches!(after, None | Some(Object::List(_)))
        {
            fn stored(value: Option<&Object>) -> Option<&super::list::Stored> {
                if let Some(Object::List(items)) = value {
                    Some(items.as_ref())
                } else {
                    None
                }
            }
            self.element_log
                .record_list(key, stored(before), stored(after), revision);
            return;
        }
        if matches!(before, None | Some(Object::Set(_)))
            && let Some(Object::Set(set)) = after
            && let Some([field]) = fields
        {
            let present = set.contains(field);
            let live = self.element_log.live.entry(key.clone()).or_default();
            if present {
                live.insert(field.clone(), revision);
            } else {
                live.remove(field);
            }
            self.element_log.changes.push_back(ElementChange {
                key: key.clone(),
                revision,
                kind: "set",
                names: Names::Field(field.clone()),
            });
            return;
        }
        if after.is_none()
            && let Some(Object::Set(set)) = before
        {
            let mut names: Vec<_> = set.iter().collect();
            names.sort_unstable();
            self.element_log.live.remove(key);
            self.element_log.changes.push_back(ElementChange {
                key: key.clone(),
                revision,
                kind: "none",
                names: Names::Fields(Arc::new(names)),
            });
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
            let next = after.and_then(|o| o.element(&name));
            if a_kind == b_kind && next == before.and_then(|o| o.element(&name)) {
                continue;
            }
            let present = next.is_some();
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
        } else if let Some(Object::List(l)) = after {
            self.element_log.live.remove(key);
            self.element_log
                .lists
                .insert(key.clone(), list::Revisions::uniform(l.len(), revision));
        } else {
            self.element_log.live.insert(key.clone(), live);
        }
        if matches!(before, Some(Object::List(_))) {
            self.element_log.lists.remove(key);
        }
        self.element_log.changes.push_back(ElementChange {
            key: key.clone(),
            revision,
            kind: b_kind.unwrap_or("none"),
            names: Names::Fields(Arc::new(names)),
        });
    }
    pub(super) fn element_command(&self, op: Op, args: &[Bytes]) -> Result<Reply> {
        if !super::super::arity(op, args.len()) {
            return Err(ARITY);
        }
        let key = &args[0];
        let live = self.element_log.live.get(key);
        let value = self.get(key);
        let list = self.element_log.lists.get(key);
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
                    .ordered()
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
            let revision = if let Some(list) = list {
                integer(&args[1])
                    .ok()
                    .and_then(|n| usize::try_from(n).ok())
                    .and_then(|index| list.get(index))
            } else {
                live.and_then(|map| map.get(&args[1]).copied())
            };
            return Ok(revision.map_or(Reply::Null, |r| Reply::Int(r as i64)));
        }
        let mut rows = Vec::new();
        if let Some(value) = value {
            let mut fields: Vec<_> = if let Some(list) = list {
                list.entries().collect()
            } else {
                live.into_iter()
                    .flat_map(|m| m.iter().map(|(name, rev)| (name.clone(), *rev)))
                    .collect()
            };
            fields.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            for (name, rev) in fields {
                if let Some((val, expiry)) = value.element(&name) {
                    rows.push(Reply::Array(vec![
                        Reply::Bulk(name.clone()),
                        Reply::Int(rev as i64),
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
