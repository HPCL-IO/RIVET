use super::*;
use std::ops::Bound;
pub(super) enum Query {
    All,
    Word(String),
    Phrase(Vec<String>),
    Field(Vec<String>, Box<Self>),
    And(Vec<Self>),
    Or(Vec<Self>),
    Not(Box<Self>),
    Tags(Vec<String>),
    Numeric(String, String),
}
fn split(raw: &str, delimiter: Option<char>) -> Result<Vec<&str>> {
    let mut parts = vec![];
    let mut stack = vec![];
    let mut quote = false;
    let mut escape = false;
    let mut start = 0;
    let mut field_list = false;
    for (i, c) in raw.char_indices() {
        if escape {
            escape = false;
            continue;
        }
        if c == '\\' {
            escape = true;
            continue;
        }
        if c == '"' {
            quote = !quote;
            continue;
        }
        if quote {
            continue;
        }
        if c == '[' || c == '{' || c == '(' && stack.last() != Some(&']') {
            stack.push(match c {
                '[' => ']',
                '{' => '}',
                _ => ')',
            });
            continue;
        }
        if matches!(c, ']' | '}' | ')') {
            if stack.pop() != Some(c) {
                return Err(SYNTAX);
            }
            continue;
        }
        if stack.is_empty() {
            if c == '@' {
                field_list = true;
            }
            if c == ':' || c.is_whitespace() {
                field_list = false;
            }
            if c == '|' && field_list {
                continue;
            }
        }
        if stack.is_empty() && delimiter.map_or_else(|| c.is_whitespace(), |d| c == d) {
            let part = &raw[start..i];
            if !part.trim().is_empty() {
                parts.push(part.trim())
            }
            start = i + c.len_utf8()
        }
    }
    if quote || escape || !stack.is_empty() {
        return Err(SYNTAX);
    }
    if !raw[start..].trim().is_empty() {
        parts.push(raw[start..].trim())
    }
    Ok(parts)
}
fn unescape(s: &str) -> String {
    let mut out = String::new();
    let mut escape = false;
    for c in s.chars() {
        if c == '\\' && !escape {
            escape = true
        } else {
            out.push(c);
            escape = false
        }
    }
    out
}
impl Query {
    pub(super) fn parse(s: &str, depth: usize) -> Result<Self> {
        let s = s.trim();
        if depth > 32 || s.len() > 65536 || s.is_empty() {
            return Err(SYNTAX);
        }
        let or = split(s, Some('|'))?;
        if or.len() > 1 {
            return Ok(Self::Or(
                or.into_iter()
                    .map(|s| Self::parse(s, depth + 1))
                    .collect::<Result<_>>()?,
            ));
        }
        let and = split(s, None)?;
        if and.len() > 1 {
            return Ok(Self::And(
                and.into_iter()
                    .map(|s| Self::parse(s, depth + 1))
                    .collect::<Result<_>>()?,
            ));
        }
        if s == "*" {
            return Ok(Self::All);
        }
        if let Some(rest) = s.strip_prefix('-') {
            return Ok(Self::Not(Box::new(Self::parse(rest, depth + 1)?)));
        }
        if let Some(rest) = s.strip_prefix('@') {
            let (field, expr) = rest.split_once(':').ok_or(SYNTAX)?;
            return Ok(Self::Field(
                field.split('|').map(str::to_owned).collect(),
                Box::new(Self::parse(expr, depth + 1)?),
            ));
        }
        if let Some(inner) = s.strip_prefix('(').and_then(|p| p.strip_suffix(')')) {
            return Self::parse(inner, depth + 1);
        }
        if let Some(inner) = s.strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
            return Ok(Self::Phrase(terms(inner).collect()));
        }
        if let Some(inner) = s.strip_prefix('{').and_then(|p| p.strip_suffix('}')) {
            return Ok(Self::Tags(
                split(inner, Some('|'))?.into_iter().map(unescape).collect(),
            ));
        }
        if let Some(inner) = s.strip_prefix('[').and_then(|p| p.strip_suffix(']')) {
            let mut bounds = inner.split_whitespace();
            let lo = bounds.next().ok_or(SYNTAX)?;
            let hi = bounds.next().ok_or(SYNTAX)?;
            if bounds.next().is_some() {
                return Err(SYNTAX);
            }
            return Ok(Self::Numeric(lo.to_owned(), hi.to_owned()));
        }
        if s.contains(['[', ']', '{', '}', '(', ')', '@', '"']) {
            return Err(SYNTAX);
        }
        Ok(Self::Word(unescape(s).to_lowercase()))
    }
}
pub(super) type Hits = BTreeMap<Bytes, f64>;
impl Index {
    fn word(&self, word: &str, field: Option<usize>, verbatim: bool) -> Hits {
        let mut counts: BTreeMap<Bytes, f64> = BTreeMap::new();
        for (i, f) in self.schema.fields.iter().enumerate() {
            let Kind::Text {
                weight,
                stem: stemming,
            } = &f.kind
            else {
                continue;
            };
            if field.is_some_and(|v| v != i) || !f.indexed {
                continue;
            }
            let prefix = word.strip_suffix('*');
            let mut matched: BTreeSet<String> = BTreeSet::new();
            if let Some(p) = prefix {
                for ((n, t), _) in self.postings.range((i, p.to_owned())..) {
                    if *n != i || !t.starts_with(p) {
                        break;
                    }
                    matched.insert(t.clone());
                }
            } else if *stemming && !verbatim {
                matched.insert(format!("~{}", stem(word)));
            } else {
                matched.insert(word.to_owned());
            }
            for token in matched {
                if let Some(keys) = self.postings.get(&(i, token.clone())) {
                    for k in keys {
                        let n = self.documents[k].tokens[i]
                            .iter()
                            .filter(|s| s.as_str() == token)
                            .count() as f64;
                        *counts.entry(k.clone()).or_default() += weight * n;
                    }
                }
            }
        }
        let df = counts.len();
        for (key, score) in &mut counts {
            *score = self.bm25(key, *score, df);
        }
        counts
    }
    fn bm25(&self, key: &Bytes, frequency: f64, matches: usize) -> f64 {
        let n = self.documents.len() as f64;
        let df = matches as f64;
        let idf = ((n - df + 0.5) / (df + 0.5) + 1.).ln();
        let average = (self.total_words as f64 / n.max(1.)).max(1.);
        let length = self.documents[key].words as f64;
        idf * (frequency * 2.2) / (frequency + 1.2 * (0.25 + 0.75 * length / average))
    }
    pub(super) fn evaluate(
        &self,
        q: &Query,
        field: Option<usize>,
        params: &BTreeMap<String, Bytes>,
        verbatim: bool,
    ) -> Result<Hits> {
        let all = || {
            self.documents
                .keys()
                .map(|k| (k.clone(), 1.))
                .collect::<Hits>()
        };
        match q {
            Query::All => Ok(all()),
            Query::Word(w) => Ok(self.word(w, field, verbatim)),
            Query::Phrase(p) => {
                if p.is_empty() {
                    return Ok(Hits::new());
                }
                let mut candidates = self.word(&p[0], field, true);
                for word in &p[1..] {
                    let scores = self.word(word, field, true);
                    candidates.retain(|k, score| {
                        scores.get(k).is_some_and(|part| {
                            *score += part;
                            true
                        })
                    });
                }
                candidates.retain(|k, _| {
                    self.documents[k].fields.iter().enumerate().any(|(i, v)| {
                        field.is_none_or(|n| n == i)
                            && matches!(self.schema.fields[i].kind, Kind::Text { .. })
                            && v.iter().any(|raw| {
                                terms(&String::from_utf8_lossy(raw))
                                    .collect::<Vec<_>>()
                                    .windows(p.len())
                                    .any(|a| a == p)
                            })
                    })
                });
                Ok(candidates)
            }
            Query::Not(q) => {
                let excluded = self.evaluate(q, field, params, verbatim)?;
                let mut result = all();
                result.retain(|k, score| {
                    *score = 0.;
                    !excluded.contains_key(k)
                });
                Ok(result)
            }
            Query::Field(fields, q) => {
                let mut hits = Hits::new();
                for f in fields {
                    let i = self.schema.field(f.as_bytes()).ok_or("ERR unknown field")?;
                    if !self.schema.fields[i].indexed {
                        continue;
                    }
                    for (k, v) in self.evaluate(q, Some(i), params, verbatim)? {
                        *hits.entry(k).or_default() += v
                    }
                }
                Ok(hits)
            }
            Query::And(parts) | Query::Or(parts) => {
                let mut input = parts.iter();
                let mut hits =
                    self.evaluate(input.next().ok_or(SYNTAX)?, field, params, verbatim)?;
                for part in input {
                    let row = self.evaluate(part, field, params, verbatim)?;
                    if matches!(q, Query::And(_)) {
                        hits.retain(|k, score| {
                            row.get(k).is_some_and(|v| {
                                *score += v;
                                true
                            })
                        })
                    } else {
                        for (k, v) in row {
                            *hits.entry(k).or_default() += v
                        }
                    }
                }
                Ok(hits)
            }
            Query::Tags(tags) => {
                let i = field.ok_or(SYNTAX)?;
                let Kind::Tag { sensitive, .. } = self.schema.fields[i].kind else {
                    return Err(SYNTAX);
                };
                let mut hits = Hits::new();
                for tag in tags {
                    let tag = match tag.strip_prefix('$') {
                        Some(p) => schema::utf(params.get(p).ok_or(SYNTAX)?)?,
                        None => tag,
                    };
                    let tag = if sensitive {
                        tag.to_owned()
                    } else {
                        tag.to_lowercase()
                    };
                    if let Some(keys) = self.postings.get(&(i, tag)) {
                        for key in keys {
                            *hits.entry(key.clone()).or_default() += self.bm25(key, 1., keys.len());
                        }
                    }
                }
                Ok(hits)
            }
            Query::Numeric(lo, hi) => {
                let i = field.ok_or(SYNTAX)?;
                if !matches!(self.schema.fields[i].kind, Kind::Numeric) {
                    return Err(SYNTAX);
                }
                let bound = |s: &str| -> Result<_> {
                    let (v, open) = s.strip_prefix('(').map_or((s, false), |v| (v, true));
                    let raw = match v.strip_prefix('$') {
                        Some(name) => params.get(name).ok_or(SYNTAX)?.as_ref(),
                        None => v.as_bytes(),
                    };
                    Ok(((i, ordered(schema::number(raw)?)), open))
                };
                let (min, min_open) = bound(lo)?;
                let (max, max_open) = bound(hi)?;
                if min > max {
                    return Err("ERR invalid numeric range");
                }
                let mut hits = Hits::new();
                if min == max && (min_open || max_open) {
                    return Ok(hits);
                }
                let limit = |v, open| {
                    if open {
                        Bound::Excluded(v)
                    } else {
                        Bound::Included(v)
                    }
                };
                let (lo, hi) = (limit(min, min_open), limit(max, max_open));
                for (_, keys) in self.numbers.range((lo, hi)) {
                    hits.extend(keys.iter().cloned().map(|k| (k, 0.)))
                }
                Ok(hits)
            }
        }
    }
}
