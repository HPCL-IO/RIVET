use super::*;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Rule {
    aggregation: Aggregation,
    width: i64,
    align: i64,
    open: Option<i64>,
    pending: OrdMap<i64, f64>,
}

impl Rule {
    fn start(&self, t: i64) -> i64 {
        aggregate::bucket(t, self.width, self.align)
    }
    fn value(&self, start: i64, source: &OrdMap<i64, f64>, pending: bool) -> Option<f64> {
        let end = start.saturating_add(self.width);
        let data = if pending { &self.pending } else { source };
        let rows: Vec<_> = data
            .range(start..=start.saturating_add(self.width - 1))
            .map(|(&t, &v)| (t, v))
            .collect();
        if rows.is_empty() {
            return None;
        }
        if self.aggregation == Aggregation::Twa {
            aggregate::weighted(source, start, end, &rows)
        } else {
            self.aggregation.calc(&rows)
        }
    }
}

impl Db {
    pub(super) fn rule_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        let (key, dest) = (&a[0], &a[1]);
        if key == dest {
            return Err(SYNTAX);
        }
        self.expire_key(dest, now);
        let mut s = self.series(key)?.ok_or(MISSING)?.clone();
        let mut d = self.series(dest)?.ok_or(MISSING)?.clone();
        if op == Op::Tscreaterule {
            if !eq(&a[2], b"AGGREGATION")
                || s.source.is_some()
                || d.source.is_some()
                || !d.rules.is_empty()
            {
                return Err(SYNTAX);
            }
            let width = natural(&a[4])?;
            if width == 0 {
                return Err(SYNTAX);
            }
            let rule = Rule {
                aggregation: Aggregation::parse(&a[3])?,
                width,
                align: a.get(5).map(natural).transpose()?.unwrap_or(0),
                open: None,
                pending: OrdMap::new(),
            };
            s.rules.insert(dest.clone(), rule);
            d.source = Some(key.clone());
        } else {
            if s.rules.remove(dest).is_none() || d.source.as_ref() != Some(key) {
                return Err("ERR TSDB: compaction rule does not exist");
            }
            d.source = None;
        }
        self.put_series(dest, d);
        self.put_series(key, s);
        Ok(Reply::ok())
    }
    pub(super) fn compact_sample(&mut self, key: &Bytes, s: &mut Series, t: i64) {
        let Some(&value) = s.samples.get(&t) else {
            return;
        };
        for (dest, mut rule) in s.rules.clone() {
            let Ok(Some(d)) = self.series(&dest) else {
                s.rules.remove(&dest);
                continue;
            };
            if d.source.as_ref() != Some(key) {
                s.rules.remove(&dest);
                continue;
            }
            let start = rule.start(t);
            let mut flush = None;
            if let Some(open) = rule.open {
                if start > open {
                    flush = Some((open, rule.value(open, &s.samples, true)));
                    rule.pending.clear();
                    rule.open = Some(start);
                } else if start < open {
                    flush = Some((start, rule.value(start, &s.samples, false)));
                }
            } else {
                rule.open = Some(start)
            }
            if rule.open == Some(start) {
                rule.pending.insert(t, value);
            }
            if let Some((stamp, value)) = flush {
                let mut d = d.clone();
                if let Some(v) = value {
                    let _ = d.add(stamp, v, Some(Policy::Last));
                    d.trim();
                } else {
                    d.samples.remove(&stamp);
                }
                self.put_series(&dest, d);
            }
            s.rules.insert(dest, rule);
        }
    }
    pub(super) fn compact_delete(&mut self, key: &Bytes, s: &mut Series, lo: i64, hi: i64) {
        for (dest, mut rule) in s.rules.clone() {
            let Some(open) = rule.open else { continue };
            let Ok(Some(d)) = self.series(&dest) else {
                continue;
            };
            if d.source.as_ref() != Some(key) {
                continue;
            }
            let mut d = d.clone();
            let first = rule.start(lo);
            let last = rule.start(hi);
            let ids: Vec<_> = d
                .samples
                .range(first..=last)
                .map(|(&t, _)| t)
                .filter(|t| *t < open)
                .collect();
            for t in ids {
                if let Some(v) = rule.value(t, &s.samples, false) {
                    d.samples.insert(t, v);
                } else {
                    d.samples.remove(&t);
                }
            }
            let ids: Vec<_> = rule.pending.range(lo..=hi).map(|(&t, _)| t).collect();
            for t in ids {
                rule.pending.remove(&t);
            }
            s.rules.insert(dest.clone(), rule);
            self.put_series(&dest, d);
        }
    }
    pub(super) fn latest(&self, key: &Bytes, s: &Series) -> Option<(i64, f64)> {
        let source = self.series(s.source.as_ref()?).ok()??;
        let rule = source.rules.get(key)?;
        let start = rule.open?;
        Some((start, rule.value(start, &source.samples, true)?))
    }
    pub(in crate::server::db) fn detach_series(&mut self, key: &Bytes, new: Option<&Bytes>) {
        let Ok(Some(s)) = self.series(key) else {
            return;
        };
        let s = s.clone();
        if let Some(source) = s.source
            && let Ok(Some(parent)) = self.series(&source)
        {
            let mut parent = parent.clone();
            if let Some(rule) = parent.rules.remove(key) {
                if let Some(new) = new {
                    parent.rules.insert(new.clone(), rule);
                }
                self.put_series(&source, parent);
            }
        }
        for dest in s.rules.keys() {
            if let Ok(Some(d)) = self.series(dest)
                && d.source.as_ref() == Some(key)
            {
                let mut d = d.clone();
                d.source = new.cloned();
                self.put_series(dest, d);
            }
        }
    }
    pub(super) fn series_info(
        &self,
        key: &Bytes,
        s: &Series,
        arg: Option<&Bytes>,
    ) -> Result<Reply> {
        let debug = arg.is_some();
        if arg.is_some_and(|a| !eq(a, b"DEBUG")) {
            return Err(SYNTAX);
        }
        let mut rules2 = Vec::new();
        let mut rules3 = Vec::new();
        for (dest, r) in &s.rules {
            let values = vec![
                Reply::Int(r.width),
                Reply::Bulk(r.aggregation.name().to_ascii_uppercase().into()),
                Reply::Int(r.align),
            ];
            let mut row = vec![Reply::Bulk(dest.clone())];
            row.extend(values.clone());
            rules2.push(Reply::Array(row));
            rules3.push((Reply::Bulk(dest.clone()), Reply::Array(values)));
        }
        let n = s.samples.len();
        let chunk = s.chunk / 16;
        let mut info = vec![
            ("totalSamples", Reply::Int(n as i64)),
            (
                "memoryUsage",
                Reply::Int(bincode::serialized_size(s).unwrap_or(0) as i64),
            ),
            (
                "firstTimestamp",
                Reply::Int(s.samples.get_min().map_or(0, |&(t, _)| t)),
            ),
            (
                "lastTimestamp",
                Reply::Int(s.samples.get_max().map_or(0, |&(t, _)| t)),
            ),
            ("retentionTime", Reply::Int(s.retention)),
            ("chunkCount", Reply::Int(n.div_ceil(chunk).max(1) as i64)),
            ("chunkSize", Reply::Int(s.chunk as i64)),
            (
                "chunkType",
                Reply::text(if s.compressed {
                    "compressed"
                } else {
                    "uncompressed"
                }),
            ),
            ("duplicatePolicy", Reply::text(s.policy.name())),
            ("labels", indexed::labels_reply(&s.labels, None)),
            (
                "sourceKey",
                s.source.clone().map_or(Reply::Null, Reply::Bulk),
            ),
            ("rules", dual(Reply::Array(rules2), Reply::Map(rules3))),
            ("ignoreMaxTimeDiff", Reply::Int(s.ignore.0)),
            ("ignoreMaxValDiff", Reply::Double(s.ignore.1)),
        ];
        if debug {
            let stamps: Vec<_> = s.samples.keys().copied().collect();
            let describe = |part: &[i64]| {
                Reply::Map(vec![
                    (
                        Reply::text("startTimestamp"),
                        Reply::Int(part.first().copied().unwrap_or(-1)),
                    ),
                    (
                        Reply::text("endTimestamp"),
                        Reply::Int(part.last().copied().unwrap_or(-1)),
                    ),
                    (Reply::text("samples"), Reply::Int(part.len() as i64)),
                    (Reply::text("size"), Reply::Int(s.chunk as i64)),
                    (
                        Reply::text("bytesPerSample"),
                        Reply::Double(if part.is_empty() {
                            0.0
                        } else {
                            s.chunk as f64 / part.len() as f64
                        }),
                    ),
                ])
            };
            let chunks = if n == 0 {
                vec![describe(&[])]
            } else {
                stamps.chunks(chunk).map(describe).collect()
            };
            info.push(("keySelfName", Reply::Bulk(key.clone())));
            info.push(("Chunks", Reply::Array(chunks)));
        }
        Ok(Reply::Map(
            info.into_iter().map(|(k, v)| (Reply::text(k), v)).collect(),
        ))
    }
}
