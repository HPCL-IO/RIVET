use super::*;
use imbl::{OrdMap, OrdSet};
use rust_stemmers::{Algorithm, Stemmer};
use std::collections::{BTreeMap, BTreeSet};
pub(in crate::server::db) mod schema;
pub(in crate::server) use schema::Schema;
use schema::{Kind, Metric, Scalar, Source};
mod output;
mod query;
pub(in crate::server) type Indexes = OrdMap<Bytes, Index>;
#[derive(Clone)]
pub(in crate::server) struct Index {
    pub(in crate::server) schema: Arc<Schema>,
    postings: OrdMap<(usize, String), OrdSet<Bytes>>,
    numbers: OrdMap<(usize, u64), OrdSet<Bytes>>,
    documents: OrdMap<Bytes, Document>,
    next: u64,
    total_words: u64,
    pub(in crate::server) bytes: u64,
}
#[derive(Clone)]
struct Document {
    id: u64,
    words: u64,
    bytes: u64,
    fields: Vec<Vec<Bytes>>,
    sort_values: Vec<Option<Bytes>>,
    tokens: Vec<Vec<String>>,
    numbers: Vec<Vec<u64>>,
    vectors: Vec<Option<Vec<f64>>>,
}
fn ordered(v: f64) -> u64 {
    let n = (if v == 0. { 0. } else { v }).to_bits();
    if n >> 63 == 0 { n ^ (1 << 63) } else { !n }
}
fn terms(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|s| !s.is_empty())
        .map(str::to_lowercase)
}
fn stem(term: &str) -> String {
    Stemmer::create(Algorithm::English).stem(term).into_owned()
}
fn numbers(raw: &[u8], dim: usize, scalar: Scalar, json: bool) -> Option<Vec<f64>> {
    let result = if json {
        serde_json::from_slice::<Vec<f64>>(raw).ok()?
    } else {
        match scalar {
            Scalar::F32 if raw.len() == dim * 4 => raw
                .chunks_exact(4)
                .map(|b| f64::from(f32::from_le_bytes(b.try_into().unwrap())))
                .collect(),
            Scalar::F64 if raw.len() == dim * 8 => raw
                .chunks_exact(8)
                .map(|b| f64::from_le_bytes(b.try_into().unwrap()))
                .collect(),
            _ => return None,
        }
    };
    (result.len() == dim && result.iter().all(|v| v.is_finite())).then_some(result)
}
fn distance(a: &[f64], b: &[f64], metric: Metric) -> f64 {
    let dot = || a.iter().zip(b).map(|(x, y)| x * y).sum::<f64>();
    match metric {
        Metric::L2 => a.iter().zip(b).map(|(x, y)| (x - y).powi(2)).sum(),
        Metric::Inner => 1. - dot(),
        Metric::Cosine => {
            let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
            let scale = norm(a) * norm(b);
            if scale == 0. {
                1.
            } else {
                (1. - dot() / scale).clamp(0., 2.)
            }
        }
    }
}
impl Index {
    pub(in crate::server) fn info(&self, name: &Bytes, allowed: &impl Fn(&Bytes) -> bool) -> Reply {
        let attrs = self
            .schema
            .fields
            .iter()
            .map(|f| {
                let kind = match &f.kind {
                    Kind::Text { .. } => "TEXT",
                    Kind::Tag { .. } => "TAG",
                    Kind::Numeric => "NUMERIC",
                    Kind::Vector { .. } => "VECTOR",
                };
                let mut pairs = vec![
                    (Reply::text("identifier"), Reply::Bulk(f.attribute.clone())),
                    (Reply::text("attribute"), Reply::Bulk(f.name.clone())),
                    (Reply::text("type"), Reply::text(kind)),
                ];
                let mut flags = vec![];
                if f.sortable {
                    flags.push(Reply::text("SORTABLE"))
                }
                if !f.indexed {
                    flags.push(Reply::text("NOINDEX"))
                }
                if let Kind::Text { weight, .. } = f.kind {
                    pairs.push((Reply::text("WEIGHT"), Reply::Double(weight)))
                }
                match &f.kind {
                    Kind::Text { stem: false, .. } => flags.push(Reply::text("NOSTEM")),
                    Kind::Tag {
                        separator,
                        sensitive,
                    } => {
                        pairs.push((
                            Reply::text("SEPARATOR"),
                            Reply::Bulk(
                                separator.map(|v| v.to_string()).unwrap_or_default().into(),
                            ),
                        ));
                        if *sensitive {
                            flags.push(Reply::text("CASESENSITIVE"))
                        }
                    }
                    Kind::Vector {
                        scalar,
                        dim,
                        metric,
                    } => pairs.extend([
                        (Reply::text("algorithm"), Reply::text("FLAT")),
                        (
                            Reply::text("data_type"),
                            Reply::text(if *scalar == Scalar::F32 {
                                "FLOAT32"
                            } else {
                                "FLOAT64"
                            }),
                        ),
                        (Reply::text("dim"), Reply::Int(*dim as i64)),
                        (
                            Reply::text("distance_metric"),
                            Reply::text(match metric {
                                Metric::L2 => "L2",
                                Metric::Inner => "IP",
                                Metric::Cosine => "COSINE",
                            }),
                        ),
                    ]),
                    _ => {}
                }
                if f.sortable && f.unf {
                    flags.push(Reply::text("UNF"))
                }
                let mut flat: Vec<_> = pairs
                    .iter()
                    .flat_map(|(k, v)| [k.clone(), v.clone()])
                    .collect();
                flat.extend(flags.iter().cloned());
                pairs.push((Reply::text("flags"), Reply::Array(flags)));
                Reply::Protocol(Box::new(Reply::Array(flat)), Box::new(Reply::Map(pairs)))
            })
            .collect();
        let def = Reply::Map(vec![
            (
                Reply::text("key_type"),
                Reply::text(if self.schema.source == Source::Hash {
                    "HASH"
                } else {
                    "JSON"
                }),
            ),
            (
                Reply::text("prefixes"),
                collection(self.schema.prefixes.iter().cloned()),
            ),
            (Reply::text("default_score"), Reply::Double(1.)),
        ]);
        let mut fields = vec![
            (Reply::text("index_name"), Reply::Bulk(name.clone())),
            (Reply::text("index_options"), Reply::Array(vec![])),
            (Reply::text("index_definition"), def),
            (Reply::text("attributes"), Reply::Array(attrs)),
            (
                Reply::text("num_docs"),
                Reply::Int(self.keys().filter(|k| allowed(k)).count() as i64),
            ),
            (Reply::text("indexing"), Reply::Int(0)),
            (Reply::text("percent_indexed"), Reply::Double(1.)),
        ];
        if self.schema.custom_stops {
            let mut words: Vec<_> = self.schema.stops.iter().cloned().collect();
            words.sort();
            fields.push((
                Reply::text("stopwords_list"),
                collection(words.into_iter().map(Bytes::from)),
            ))
        }
        Reply::Map(fields)
    }
    pub(in crate::server) fn new(schema: Schema) -> Self {
        Self {
            schema: Arc::new(schema),
            postings: OrdMap::new(),
            numbers: OrdMap::new(),
            documents: OrdMap::new(),
            next: 0,
            total_words: 0,
            bytes: 0,
        }
    }
    pub(in crate::server) fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.documents.keys()
    }
    fn document(&self, key: &Bytes, obj: &Object, id: u64) -> Option<Document> {
        if !self.schema.prefixes.iter().any(|p| key.starts_with(p))
            || !matches!(
                (self.schema.source, obj),
                (Source::Json, Object::Json(_))
                    | (Source::Hash, Object::Hash(_) | Object::HashWithExpiry(_))
            )
        {
            return None;
        }
        let mut doc = Document {
            id,
            words: 0,
            bytes: 96 + key.len() as u64,
            fields: vec![],
            tokens: vec![],
            sort_values: vec![],
            numbers: vec![],
            vectors: vec![],
        };
        let mut populated = false;
        for field in &self.schema.fields {
            let vals = field.values(obj);
            let mut toks = vec![];
            let mut nums = vec![];
            let mut vec = None;
            if field.indexed || (field.sortable && matches!(field.kind, Kind::Numeric)) {
                match &field.kind {
                    Kind::Text { stem: stemming, .. } => {
                        for v in &vals {
                            for term in terms(&String::from_utf8_lossy(v)) {
                                if !self.schema.stops.contains(&term) {
                                    doc.words += 1;
                                    if *stemming {
                                        toks.push(format!("~{}", stem(&term)))
                                    }
                                    toks.push(term)
                                }
                            }
                        }
                    }
                    Kind::Numeric => {
                        for v in &vals {
                            nums.push(ordered(schema::number(v).ok()?))
                        }
                    }
                    Kind::Tag {
                        separator,
                        sensitive,
                    } => {
                        for v in &vals {
                            let val = String::from_utf8_lossy(v);
                            let parts: Vec<_> = separator
                                .map_or_else(|| vec![val.as_ref()], |sep| val.split(sep).collect());
                            toks.extend(
                                parts
                                    .into_iter()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(|s| {
                                        if *sensitive {
                                            s.to_owned()
                                        } else {
                                            s.to_lowercase()
                                        }
                                    }),
                            )
                        }
                    }
                    Kind::Vector { scalar, dim, .. } => {
                        if let Some(first) = vals.first() {
                            vec = Some(numbers(
                                first,
                                *dim,
                                *scalar,
                                self.schema.source == Source::Json,
                            )?)
                        }
                    }
                }
            }
            let sort_value = vals.first().map(|v| {
                if field.sortable && !field.unf {
                    Bytes::from(String::from_utf8_lossy(v).to_lowercase())
                } else {
                    v.clone()
                }
            });
            doc.bytes += sort_value.as_ref().map_or(0, |v| v.len() as u64);
            doc.sort_values.push(sort_value);
            doc.bytes += 96
                + (vals.iter().map(|v| v.len() + 24).sum::<usize>()
                    + toks.iter().map(|t| 2 * t.len() + 96).sum::<usize>()
                    + nums.len() * 80
                    + vec.as_ref().map_or(0, |v| v.len() * 8)) as u64;
            populated |= !vals.is_empty();
            doc.fields.push(vals);
            doc.tokens.push(toks);
            doc.numbers.push(nums);
            doc.vectors.push(vec);
        }
        populated.then_some(doc)
    }
    fn record(&mut self, key: &Bytes, doc: &Document, add: bool) {
        fn rows<T: Ord + Clone>(
            table: &mut OrdMap<(usize, T), OrdSet<Bytes>>,
            doc: &[Vec<T>],
            key: &Bytes,
            add: bool,
        ) {
            for (i, items) in doc.iter().enumerate() {
                for term in items {
                    let pos = (i, term.clone());
                    if add {
                        table.entry(pos).or_default().insert(key.clone());
                    } else if let Some(keys) = table.get_mut(&pos) {
                        keys.remove(key);
                        if keys.is_empty() {
                            table.remove(&pos);
                        }
                    }
                }
            }
        }
        rows(&mut self.postings, &doc.tokens, key, add);
        rows(&mut self.numbers, &doc.numbers, key, add);
    }
    pub(in crate::server) fn update(&mut self, key: &Bytes, value: Option<&Object>) {
        if !self.schema.prefixes.iter().any(|p| key.starts_with(p)) {
            return;
        }
        if let Some(old) = self.documents.remove(key) {
            self.total_words -= old.words;
            self.bytes -= old.bytes;
            self.record(key, &old, false)
        }
        if let Some(doc) = value.and_then(|obj| self.document(key, obj, self.next)) {
            self.next += 1;
            self.total_words += doc.words;
            self.bytes += doc.bytes;
            self.record(key, &doc, true);
            self.documents.insert(key.clone(), doc);
        }
    }
    pub(in crate::server) fn visible<'a>(&'a self, db: &Db) -> std::borrow::Cow<'a, Self> {
        let mut view = std::borrow::Cow::Borrowed(self);
        if let Some((_, now)) = db.expiry_pause {
            for (_, key) in db.due.iter().take_while(|(at, _)| *at <= now) {
                if self.documents.contains_key(key) {
                    view.to_mut().update(key, None);
                }
            }
            for (_, key) in db.field_due.iter().take_while(|(at, _)| *at <= now) {
                if self.documents.contains_key(key) {
                    let value = db.visible_entry(key).map(|e| db.visible_value(&e.value));
                    view.to_mut().update(key, value.as_deref());
                }
            }
        }
        view
    }
    pub(in crate::server) fn rebuild(schema: Schema, db: &Db) -> Self {
        let mut index = Self::new(schema);
        let mut ordered: Vec<_> = db.data.entries.iter().collect();
        ordered.sort_unstable_by_key(|(_, e)| e.revision);
        for (k, e) in ordered {
            index.update(k, Some(&e.value))
        }
        index
    }
    pub(in crate::server) fn tagvals(
        &self,
        name: &[u8],
        allowed: &impl Fn(&Bytes) -> bool,
    ) -> Result<Reply> {
        let i = self.schema.field(name).ok_or(SYNTAX)?;
        if !matches!(self.schema.fields[i].kind, Kind::Tag { .. }) {
            return Err(SYNTAX);
        }
        Ok(collection(
            self.postings
                .iter()
                .filter(|((idx, _), ids)| *idx == i && ids.iter().any(allowed))
                .map(|((_, tag), _)| Bytes::from(tag.clone())),
        ))
    }
}
