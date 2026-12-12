use super::*;
use std::collections::BTreeMap;

pub(in crate::server::db) type LabelIndex = imbl::HashMap<(Bytes, Bytes), OrdSet<Bytes>>;

struct Matcher {
    label: Bytes,
    values: Vec<Bytes>,
    negative: bool,
}

impl Matcher {
    fn parse(input: &Bytes) -> Result<Self> {
        let split = input.iter().position(|&c| c == b'=').ok_or(SYNTAX)?;
        let negative = split > 0 && input[split - 1] == b'!';
        let label = input.slice(..split - usize::from(negative));
        if label.is_empty() {
            return Err(SYNTAX);
        }
        let raw = input.slice(split + 1..);
        let values = if raw.is_empty() {
            vec![]
        } else if raw.starts_with(b"(") && raw.ends_with(b")") {
            if raw.len() == 2 {
                return Err(SYNTAX);
            }
            raw[1..raw.len() - 1]
                .split(|&c| c == b',')
                .map(Bytes::copy_from_slice)
                .collect()
        } else {
            vec![raw]
        };
        Ok(Self {
            label,
            values,
            negative,
        })
    }
    fn matches(&self, labels: &Labels) -> bool {
        let current = labels
            .iter()
            .find(|(k, _)| k == &self.label)
            .map(|(_, v)| v);
        let hit = if self.values.is_empty() {
            current.is_none()
        } else {
            current.is_some_and(|v| self.values.contains(v))
        };
        hit != self.negative
    }
}
pub(super) fn labels_reply(labels: &Labels, selected: Option<&[Bytes]>) -> Reply {
    let pairs: Vec<_> = match selected {
        Some(fields) => fields
            .iter()
            .map(|f| {
                (
                    Reply::Bulk(f.clone()),
                    labels
                        .iter()
                        .find(|(k, _)| k == f)
                        .map_or(Reply::Null, |(_, v)| Reply::Bulk(v.clone())),
                )
            })
            .collect(),
        None => labels
            .iter()
            .map(|(k, v)| (Reply::Bulk(k.clone()), Reply::Bulk(v.clone())))
            .collect(),
    };
    dual(
        Reply::Array(
            pairs
                .iter()
                .map(|(k, v)| Reply::Array(vec![k.clone(), v.clone()]))
                .collect(),
        ),
        Reply::Map(pairs),
    )
}

struct Multi {
    selected: Option<Vec<Bytes>>,
    range: Option<range::Range>,
    latest: bool,
}
impl Multi {
    fn parse(op: Op, a: &[Bytes]) -> Result<Self> {
        let mut out = Self {
            selected: Some(vec![]),
            range: None,
            latest: false,
        };
        let mut labels = false;
        let mut query = Vec::new();
        let mut i = 0;
        while i < a.len() {
            if eq(&a[i], b"WITHLABELS") {
                if labels {
                    return Err(SYNTAX);
                }
                labels = true;
                out.selected = None;
                i += 1;
            } else if eq(&a[i], b"SELECTED_LABELS") {
                if labels {
                    return Err(SYNTAX);
                }
                labels = true;
                i += 1;
                let start = i;
                while i < a.len()
                    && ![
                        b"LATEST".as_slice(),
                        b"COUNT",
                        b"FILTER_BY_TS",
                        b"FILTER_BY_VALUE",
                        b"ALIGN",
                        b"AGGREGATION",
                        b"EMPTY",
                        b"BUCKETTIMESTAMP",
                        b"WITHLABELS",
                    ]
                    .iter()
                    .any(|f| eq(&a[i], f))
                {
                    i += 1
                }
                if i == start {
                    return Err(SYNTAX);
                }
                out.selected = Some(a[start..i].to_vec());
            } else if eq(&a[i], b"LATEST") && op == Op::Tsmget {
                out.latest = true;
                i += 1
            } else {
                query.push(a[i].clone());
                i += 1
            }
        }
        if op == Op::Tsmget {
            if !query.is_empty() {
                return Err(SYNTAX);
            }
        } else {
            if query.len() < 2 {
                return Err(SYNTAX);
            }
            out.range = Some(range::Range::parse(&query, 0)?)
        }
        Ok(out)
    }
}

impl Db {
    pub(in crate::server::db) fn index_series(&mut self, key: &Bytes, next: Option<&Object>) {
        let old = self
            .series(key)
            .ok()
            .flatten()
            .map(|s| s.labels.clone())
            .unwrap_or_default();
        let new = match next {
            Some(Object::Series(s)) => s.labels.clone(),
            _ => Labels::new(),
        };
        if old.ptr_eq(&new) || old == new {
            return;
        }
        for label in &old {
            if let Some(members) = self.series_index.get_mut(label) {
                members.remove(key);
                if members.is_empty() {
                    self.series_index.remove(label);
                }
            }
        }
        for label in new {
            self.series_index
                .entry(label)
                .or_default()
                .insert(key.clone());
        }
    }
    fn matching_series(&mut self, filters: &[Bytes], now: i64) -> Result<Vec<Bytes>> {
        let predicates = filters
            .iter()
            .map(Matcher::parse)
            .collect::<Result<Vec<_>>>()?;
        let candidates = predicates
            .iter()
            .filter(|p| !p.negative && !p.values.is_empty())
            .map(|p| {
                let mut keys = OrdSet::new();
                for value in &p.values {
                    if let Some(found) = self.series_index.get(&(p.label.clone(), value.clone())) {
                        keys = keys.union(found.clone());
                    }
                }
                keys
            })
            .min_by_key(OrdSet::len)
            .ok_or("ERR TSDB: please provide at least one matcher")?;
        Ok(candidates
            .into_iter()
            .filter(|key| {
                self.expire_key(key, now);
                self.series(key)
                    .ok()
                    .flatten()
                    .is_some_and(|s| predicates.iter().all(|p| p.matches(&s.labels)))
            })
            .collect())
    }
    pub(super) fn series_query(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        if op == Op::Tsqueryindex {
            return Ok(Reply::Array(
                self.matching_series(a, now)?
                    .into_iter()
                    .map(Reply::Bulk)
                    .collect(),
            ));
        }
        let split = a.iter().position(|f| eq(f, b"FILTER")).ok_or(SYNTAX)?;
        let query = Multi::parse(op, &a[..split])?;
        let tail = &a[split + 1..];
        let group = tail.iter().position(|v| eq(v, b"GROUPBY"));
        let keys = self.matching_series(&tail[..group.unwrap_or(tail.len())], now)?;
        let rev = op == Op::Tsmrevrange;
        let mut two = Vec::new();
        let mut three = Vec::new();
        if let Some(i) = group {
            let [label, reduce, method] = &tail[i + 1..] else {
                return Err(SYNTAX);
            };
            if !eq(reduce, b"REDUCE") {
                return Err(SYNTAX);
            }
            let agg = Aggregation::parse(method)?;
            if matches!(
                agg,
                Aggregation::First | Aggregation::Last | Aggregation::Twa
            ) {
                return Err(SYNTAX);
            }
            let q = query.range.as_ref().ok_or(SYNTAX)?;
            let mut groups = BTreeMap::<Bytes, Vec<Bytes>>::new();
            for key in keys {
                let s = self.series(&key)?.unwrap();
                if let Some((_, v)) = s.labels.iter().find(|(k, _)| k == label) {
                    groups.entry(v.clone()).or_default().push(key);
                }
            }
            for (value, keys) in groups {
                let mut rows = BTreeMap::<i64, Vec<(i64, f64)>>::new();
                for key in &keys {
                    for row in q.rows(self, key, self.series(key)?.unwrap(), rev)? {
                        rows.entry(row.0).or_default().push(row);
                    }
                }
                let key = Reply::Bulk([label.as_ref(), b"=", value.as_ref()].concat().into());
                let mut merged: Vec<_> = rows
                    .into_iter()
                    .filter_map(|(t, vs)| agg.calc(&vs).map(|v| sample(t, v)))
                    .collect();
                if rev {
                    merged.reverse()
                }
                if let Some(n) = q.count {
                    merged.truncate(n)
                }
                let samples = Reply::Array(merged);
                let mut labels = Labels::new();
                labels.push_back((label.clone(), value));
                let labels3 = labels_reply(&labels, query.selected.as_deref());
                labels.push_back((
                    Bytes::from_static(b"__reducer__"),
                    Bytes::from_static(agg.name().as_bytes()),
                ));
                labels.push_back((
                    Bytes::from_static(b"__source__"),
                    keys.iter()
                        .map(|k| k.as_ref())
                        .collect::<Vec<_>>()
                        .join(&b',')
                        .into(),
                ));
                two.push(Reply::Array(vec![
                    key.clone(),
                    labels_reply(&labels, query.selected.as_deref()),
                    samples.clone(),
                ]));
                let reducers = Reply::Map(vec![(
                    Reply::text("reducers"),
                    Reply::Array(vec![Reply::text(agg.name())]),
                )]);
                let sources = Reply::Map(vec![(
                    Reply::text("sources"),
                    Reply::Array(keys.into_iter().map(Reply::Bulk).collect()),
                )]);
                three.push((key, Reply::Array(vec![labels3, reducers, sources, samples])));
            }
        } else {
            for key in keys {
                let s = self.series(&key)?.unwrap();
                let labels = labels_reply(&s.labels, query.selected.as_deref());
                let mut props = vec![labels.clone()];
                let rows = if let Some(q) = &query.range {
                    props.push(Reply::Map(vec![(
                        Reply::text("aggregators"),
                        Reply::Array(q.agg_name().into_iter().map(Reply::text).collect()),
                    )]));
                    q.reply(self, &key, s, rev)?
                } else {
                    let last = query
                        .latest
                        .then(|| self.latest(&key, s))
                        .flatten()
                        .or_else(|| s.samples.get_max().copied());
                    last.map_or(Reply::Array(vec![]), |(t, v)| sample(t, v))
                };
                let key = Reply::Bulk(key);
                props.push(rows.clone());
                two.push(Reply::Array(vec![key.clone(), labels, rows]));
                three.push((key, Reply::Array(props)));
            }
        }
        Ok(dual(Reply::Array(two), Reply::Map(three)))
    }
}
