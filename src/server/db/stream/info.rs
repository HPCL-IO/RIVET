use super::*;

fn property(name: &'static str, value: Reply) -> (Reply, Reply) {
    (Reply::text(name), value)
}

fn group_info(name: &Bytes, g: &Group, s: &Stream) -> Vec<(Reply, Reply)> {
    let read = g.read.or_else(|| s.inferred_read(g.last));
    vec![
        property("name", Reply::Bulk(name.clone())),
        property("last-delivered-id", g.last.reply()),
        property(
            "entries-read",
            g.read.map(Reply::Int).unwrap_or(Reply::Null),
        ),
        property(
            "lag",
            read.map(|n| Reply::Int((s.added - n).max(0)))
                .unwrap_or(Reply::Null),
        ),
    ]
}

fn full_group(name: &Bytes, g: &Group, s: &Stream, count: usize) -> Reply {
    let mut info = group_info(name, g, s);
    info.push(property("pel-count", Reply::Int(g.pending.len() as i64)));
    info.push(property(
        "pending",
        Reply::Array(
            g.pending
                .iter()
                .take(count)
                .map(|(id, p)| {
                    Reply::Array(vec![
                        id.reply(),
                        Reply::Bulk(p.consumer.clone()),
                        Reply::Int(p.time),
                        Reply::Int(p.count),
                    ])
                })
                .collect(),
        ),
    ));
    info.push(property(
        "consumers",
        Reply::Array(
            g.consumers
                .iter()
                .map(|(owner, c)| {
                    let pending = c
                        .pending
                        .iter()
                        .take(count)
                        .map(|id| {
                            let p = &g.pending[id];
                            Reply::Array(vec![id.reply(), Reply::Int(p.time), Reply::Int(p.count)])
                        })
                        .collect();
                    Reply::Map(vec![
                        property("name", Reply::Bulk(owner.clone())),
                        property("seen-time", Reply::Int(c.seen)),
                        property("active-time", Reply::Int(c.active.unwrap_or(-1))),
                        property("pel-count", Reply::Int(c.pending.len() as i64)),
                        property("pending", Reply::Array(pending)),
                    ])
                })
                .collect(),
        ),
    ));
    Reply::Map(info)
}

impl Db {
    pub(super) fn stream_info(&self, a: &[Bytes], now: i64) -> Result<Reply> {
        let s = self.stream(&a[1])?.ok_or("ERR no such key")?;
        let tail = &a[2..];
        if eq(&a[0], b"GROUPS") && tail.is_empty() {
            return Ok(Reply::Array(
                s.groups
                    .iter()
                    .map(|(name, g)| {
                        let mut info = group_info(name, g, s);
                        info.push(property("consumers", Reply::Int(g.consumers.len() as i64)));
                        info.push(property("pending", Reply::Int(g.pending.len() as i64)));
                        Reply::Map(info)
                    })
                    .collect(),
            ));
        }
        if eq(&a[0], b"CONSUMERS") && tail.len() == 1 {
            let g = s.groups.get(&tail[0]).ok_or(NO_GROUP)?;
            return Ok(Reply::Array(
                g.consumers
                    .iter()
                    .map(|(name, c)| {
                        Reply::Map(vec![
                            property("name", Reply::Bulk(name.clone())),
                            property("pending", Reply::Int(c.pending.len() as i64)),
                            property("idle", Reply::Int((now - c.seen).max(0))),
                            property(
                                "inactive",
                                Reply::Int(c.active.map_or(-1, |last| (now - last).max(0))),
                            ),
                        ])
                    })
                    .collect(),
            ));
        }
        if !eq(&a[0], b"STREAM") {
            return Err(SYNTAX);
        }
        let count = match tail {
            [] => None,
            [opt] if eq(opt, b"FULL") => Some(10),
            [opt, word, n] if eq(opt, b"FULL") && eq(word, b"COUNT") => {
                let n = integer(n)?;
                Some(if n <= 0 { usize::MAX } else { n as usize })
            }
            _ => return Err(SYNTAX),
        };
        let first = s.entries.get_min();
        let mut info = vec![
            property("length", Reply::Int(s.entries.len() as i64)),
            property("radix-tree-keys", Reply::Int(s.nodes.len() as i64)),
            property("last-generated-id", s.last.reply()),
            property("max-deleted-entry-id", s.max_deleted.reply()),
            property("entries-added", Reply::Int(s.added)),
            property(
                "recorded-first-entry-id",
                first.map_or(ZERO, |(id, _)| *id).reply(),
            ),
        ];
        if let Some(count) = count {
            info.push(property(
                "entries",
                Reply::Array(
                    s.entries
                        .iter()
                        .take(count)
                        .map(|(&id, f)| entry(id, Some(f)))
                        .collect(),
                ),
            ));
            info.push(property(
                "groups",
                Reply::Array(
                    s.groups
                        .iter()
                        .map(|(name, g)| full_group(name, g, s, count))
                        .collect(),
                ),
            ));
        } else {
            info.push(property("groups", Reply::Int(s.groups.len() as i64)));
            info.push(property(
                "first-entry",
                first
                    .map(|(id, f)| entry(*id, Some(f)))
                    .unwrap_or(Reply::Null),
            ));
            info.push(property(
                "last-entry",
                s.entries
                    .get_max()
                    .map(|(id, f)| entry(*id, Some(f)))
                    .unwrap_or(Reply::Null),
            ));
        }
        Ok(Reply::Map(info))
    }
}
