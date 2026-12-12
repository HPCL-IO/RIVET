use super::query::Query;
use super::*;
#[derive(Default)]
struct Options {
    scores: bool,
    no_content: bool,
    verbatim: bool,
    offset: usize,
    limit: usize,
    sort: Option<(Bytes, bool)>,
    fields: Option<Vec<(Bytes, Bytes)>>,
    params: BTreeMap<String, Bytes>,
    keys: Option<BTreeSet<Bytes>>,
    numeric: Vec<(String, String, String)>,
}
impl Options {
    fn parse(a: &[Bytes]) -> Result<Self> {
        let mut opt = Self {
            limit: 10,
            ..Self::default()
        };
        let mut iter = a.iter();
        while let Some(flag) = iter.next() {
            if eq(flag, b"NOCONTENT") {
                opt.no_content = true
            } else if eq(flag, b"WITHSCORES") {
                opt.scores = true
            } else if eq(flag, b"VERBATIM") {
                opt.verbatim = true
            } else if eq(flag, b"LIMIT") {
                opt.offset = schema::argn(iter.next().ok_or(SYNTAX)?)?;
                opt.limit = schema::argn(iter.next().ok_or(SYNTAX)?)?;
            } else if eq(flag, b"SORTBY") {
                let field = iter.next().ok_or(SYNTAX)?.clone();
                let mut desc = false;
                if let Some(v) = iter.as_slice().first()
                    && (eq(v, b"ASC") || eq(v, b"DESC"))
                {
                    desc = eq(v, b"DESC");
                    iter.next();
                }
                opt.sort = Some((field, desc));
            } else if eq(flag, b"PARAMS") {
                let n = schema::argn(iter.next().ok_or(SYNTAX)?)?;
                if n > iter.len() || !n.is_multiple_of(2) {
                    return Err(SYNTAX);
                }
                for _ in 0..n / 2 {
                    let name = schema::utf(iter.next().unwrap())?.to_owned();
                    let v = iter.next().unwrap();
                    opt.params.insert(name, v.clone());
                }
            } else if eq(flag, b"RETURN") {
                let n = schema::argn(iter.next().ok_or(SYNTAX)?)?;
                if n > iter.len() {
                    return Err(SYNTAX);
                }
                let fields: Vec<_> = iter.by_ref().take(n).collect();
                let mut src = fields.into_iter().peekable();
                let mut selected = vec![];
                while let Some(field) = src.next() {
                    let name = if src.peek().is_some_and(|v| eq(v, b"AS")) {
                        src.next();
                        src.next().ok_or(SYNTAX)?
                    } else {
                        field
                    };
                    selected.push((field.clone(), name.clone()))
                }
                opt.no_content = selected.is_empty();
                opt.fields = Some(selected);
            } else if eq(flag, b"INKEYS") {
                let n = schema::argn(iter.next().ok_or(SYNTAX)?)?;
                if n > iter.len() {
                    return Err(SYNTAX);
                }
                opt.keys = Some(iter.by_ref().take(n).cloned().collect())
            } else if eq(flag, b"FILTER") {
                let field = schema::utf(iter.next().ok_or(SYNTAX)?)?.to_owned();
                let lo = schema::utf(iter.next().ok_or(SYNTAX)?)?.to_owned();
                let hi = schema::utf(iter.next().ok_or(SYNTAX)?)?.to_owned();
                opt.numeric.push((field, lo, hi))
            } else if eq(flag, b"DIALECT") {
                let n = schema::argn(iter.next().ok_or(SYNTAX)?)?;
                if !(1..=4).contains(&n) {
                    return Err(SYNTAX);
                }
            } else if eq(flag, b"SCORER") {
                if !eq(iter.next().ok_or(SYNTAX)?, b"BM25STD") {
                    return Err("ERR unsupported scorer");
                }
            } else {
                return Err("ERR unsupported search option");
            }
        }
        Ok(opt)
    }
}
struct Knn {
    field: usize,
    k: usize,
    vector: Vec<f64>,
    metric: Metric,
    alias: Bytes,
}
impl Index {
    fn knn(&self, text: &str, opt: &Options) -> Result<Knn> {
        let body = text
            .trim()
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .ok_or(SYNTAX)?;
        let a: Vec<_> = body.split_whitespace().collect();
        if !matches!(a.len(), 4 | 6) || !a[0].eq_ignore_ascii_case("KNN") {
            return Err(SYNTAX);
        }
        let value = |p: &str| -> Result<Bytes> {
            Ok(if let Some(n) = p.strip_prefix('$') {
                opt.params.get(n).ok_or(SYNTAX)?.clone()
            } else {
                Bytes::copy_from_slice(p.as_bytes())
            })
        };
        let k = schema::argn(&value(a[1])?)?;
        let field = a[2].strip_prefix('@').ok_or(SYNTAX)?;
        let i = self.schema.field(field.as_bytes()).ok_or(SYNTAX)?;
        let Kind::Vector {
            scalar,
            dim,
            metric,
        } = self.schema.fields[i].kind
        else {
            return Err(SYNTAX);
        };
        let vector = numbers(&value(a[3])?, dim, scalar, false).ok_or(SYNTAX)?;
        let alias = if a.len() == 6 {
            if !a[4].eq_ignore_ascii_case("AS") {
                return Err(SYNTAX);
            }
            Bytes::copy_from_slice(a[5].as_bytes())
        } else {
            Bytes::from(format!("__{field}_score"))
        };
        Ok(Knn {
            field: i,
            k,
            vector,
            metric,
            alias,
        })
    }
    pub(in crate::server) fn search(
        &self,
        db: &Db,
        a: &[Bytes],
        allowed: &impl Fn(&Bytes) -> bool,
    ) -> Result<Reply> {
        let raw = schema::utf(a.first().ok_or(ARITY)?)?;
        let opt = Options::parse(&a[1..])?;
        let (text, knn) = if let Some((prefix, suffix)) = raw.rsplit_once("=>") {
            (prefix, Some(self.knn(suffix, &opt)?))
        } else {
            (raw, None)
        };
        let q = Query::parse(text, 0)?;
        let mut hits = self.evaluate(&q, None, &opt.params, opt.verbatim)?;
        hits.retain(|key, _| {
            allowed(key) && opt.keys.as_ref().is_none_or(|keys| keys.contains(key))
        });
        for (f, lo, hi) in &opt.numeric {
            let filter = Query::Field(
                vec![f.clone()],
                Box::new(Query::Numeric(lo.clone(), hi.clone())),
            );
            let keys = self.evaluate(&filter, None, &opt.params, false)?;
            hits.retain(|k, _| keys.contains_key(k));
        }
        let mut rows: Vec<_> = hits
            .into_iter()
            .filter_map(|(key, score)| {
                let d = &self.documents[&key];
                let dist = if let Some(k) = &knn {
                    distance(&k.vector, d.vectors[k.field].as_ref()?, k.metric)
                } else {
                    0.
                };
                Some((key, score, dist, d.id))
            })
            .collect();
        if let Some(k) = &knn {
            rows.sort_unstable_by(|a, b| a.2.total_cmp(&b.2).then(a.3.cmp(&b.3)));
            rows.truncate(k.k)
        }
        if let Some((field, desc)) = &opt.sort {
            let virtual_score = knn.as_ref().is_some_and(|k| k.alias == field);
            let i = self.schema.field(field);
            if !virtual_score && i.is_none() {
                return Err("ERR unknown sort field");
            }
            rows.sort_unstable_by(|a, b| {
                let c = if virtual_score {
                    a.2.total_cmp(&b.2)
                } else {
                    let i = i.unwrap();
                    let x = &self.documents[&a.0];
                    let y = &self.documents[&b.0];
                    if matches!(self.schema.fields[i].kind, Kind::Numeric) {
                        x.numbers[i].first().cmp(&y.numbers[i].first())
                    } else {
                        x.sort_values[i].cmp(&y.sort_values[i])
                    }
                };
                (if *desc { c.reverse() } else { c }).then(a.3.cmp(&b.3))
            });
        } else if knn.is_none() {
            rows.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.3.cmp(&b.3)))
        }
        let n = rows.len();
        let mut r2 = vec![Reply::Int(n as i64)];
        let mut r3 = vec![];
        for (key, score, dist, _) in rows.into_iter().skip(opt.offset).take(opt.limit) {
            let id = Reply::Bulk(key.clone());
            r2.push(id.clone());
            let mut result = vec![
                (Reply::text("id"), id),
                (Reply::text("values"), Reply::Array(vec![])),
            ];
            if opt.scores {
                r2.push(Reply::Double(score));
                result.push((Reply::text("score"), Reply::Double(score)))
            }
            if !opt.no_content {
                let object = db.visible_value(&db.data.entries[&key].value);
                let doc = &self.documents[&key];
                let vscore = knn.as_ref().map(|k| {
                    (
                        &k.alias,
                        Bytes::from(
                            format!("{dist:.12}")
                                .trim_end_matches('0')
                                .trim_end_matches('.')
                                .to_owned(),
                        ),
                    )
                });
                let values = project(&object, doc, &self.schema, opt.fields.as_deref(), vscore);
                let attrs = Reply::Map(
                    values
                        .into_iter()
                        .map(|(k, v)| (Reply::Bulk(k), Reply::Bulk(v)))
                        .collect(),
                );
                r2.push(attrs.clone());
                result.push((Reply::text("extra_attributes"), attrs))
            }
            r3.push(Reply::Map(result));
        }
        let map = Reply::Map(vec![
            (Reply::text("attributes"), Reply::Array(vec![])),
            (Reply::text("format"), Reply::text("STRING")),
            (Reply::text("results"), Reply::Array(r3)),
            (Reply::text("total_results"), Reply::Int(n as i64)),
            (Reply::text("warning"), Reply::Array(vec![])),
        ]);
        Ok(Reply::Protocol(Box::new(Reply::Array(r2)), Box::new(map)))
    }
}
fn project(
    object: &Object,
    doc: &Document,
    schema: &Schema,
    fields: Option<&[(Bytes, Bytes)]>,
    score: Option<(&Bytes, Bytes)>,
) -> Vec<(Bytes, Bytes)> {
    let val = |key: &Bytes| {
        if let Some((k, v)) = &score
            && *k == key
        {
            return Some(v.clone());
        }
        if let Some(i) = schema.field(key) {
            return doc.fields[i].first().cloned();
        }
        match object {
            Object::Hash(h) => h.get(key),
            Object::HashWithExpiry(h) => h.values.get(key),
            Object::Json(d) if key.as_ref() == b"$" => Some(Bytes::from(d.0.to_string())),
            _ => None,
        }
    };
    if let Some(fields) = fields {
        return fields
            .iter()
            .filter_map(|(k, f)| Some((f.clone(), val(k)?)))
            .collect();
    }
    let mut all = match object {
        Object::Hash(h) => h
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>(),
        Object::HashWithExpiry(h) => h
            .values
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        Object::Json(d) => vec![(Bytes::from_static(b"$"), Bytes::from(d.0.to_string()))],
        _ => vec![],
    };
    if let Some((k, v)) = score {
        all.insert(0, (k.clone(), v))
    }
    all
}
