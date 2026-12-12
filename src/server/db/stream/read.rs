use super::*;
use std::time::{Duration, Instant};

enum Position {
    After(Id),
    New,
    Latest,
}
pub(in crate::server) struct ReadRequest {
    targets: Vec<(Bytes, Position)>,
    group: Option<(Bytes, Bytes)>,
    count: usize,
    max_count: usize,
    no_ack: bool,
    pub block: Option<Option<Instant>>,
}
impl ReadRequest {
    pub(in crate::server) fn waits_on_deletion(&self) -> bool {
        self.group.is_some()
    }
    pub(in crate::server) fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.targets.iter().map(|(k, _)| k)
    }
}

impl Db {
    pub(in crate::server) fn read_request(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
    ) -> Result<ReadRequest> {
        let (group, mut args) = if op == Op::Xreadgroup {
            match a {
                [prefix, name, consumer, rest @ ..] if eq(prefix, b"GROUP") => {
                    (Some((name.clone(), consumer.clone())), rest)
                }
                _ => return Err(SYNTAX),
            }
        } else {
            (None, a)
        };
        let mut count = usize::MAX;
        let mut max_count = usize::MAX;
        let mut no_ack = false;
        let mut block = None;
        loop {
            let (flag, tail) = args.split_first().ok_or(SYNTAX)?;
            if eq(flag, b"STREAMS") {
                args = tail;
                break;
            }
            if eq(flag, b"NOACK") && group.is_some() {
                no_ack = true;
                args = tail;
                continue;
            }
            let (raw, tail) = tail.split_first().ok_or(SYNTAX)?;
            if eq(flag, b"COUNT") || eq(flag, b"MAXCOUNT") {
                let n = integer(raw)?;
                let n = if n <= 0 { usize::MAX } else { n as usize };
                if eq(flag, b"COUNT") {
                    count = n;
                } else {
                    max_count = n;
                }
            } else if eq(flag, b"BLOCK") {
                let ms = u64::try_from(integer(raw)?).map_err(|_| "ERR timeout is negative")?;
                block = Some(if ms == 0 {
                    None
                } else {
                    Some(
                        Instant::now()
                            .checked_add(Duration::from_millis(ms))
                            .ok_or("ERR timeout is out of range")?,
                    )
                });
            } else {
                return Err(SYNTAX);
            }
            args = tail;
        }
        if args.is_empty() || !args.len().is_multiple_of(2) {
            return Err(if group.is_some() {
                "ERR Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must be specified."
            } else {
                "ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified."
            });
        }
        let (keys, ids) = args.split_at(args.len() / 2);
        let mut targets = Vec::with_capacity(keys.len());
        for (key, raw) in keys.iter().zip(ids) {
            self.expire_key(key, now);
            let stream = self.stream(key)?;
            let pos = match raw.as_ref() {
                b">" if group.is_some() => Position::New,
                b"$" if group.is_none() => Position::After(stream.map_or(ZERO, |s| s.last)),
                b"+" if group.is_none() => Position::Latest,
                _ => Position::After(Id::parse(raw, 0)?),
            };
            if let Some((name, _)) = &group
                && !stream.is_some_and(|s| s.groups.contains_key(name))
            {
                return Err(NO_GROUP);
            }
            targets.push((key.clone(), pos));
        }
        Ok(ReadRequest {
            targets,
            group,
            count,
            max_count,
            no_ack,
            block,
        })
    }
    pub(in crate::server) fn read_streams(
        &mut self,
        r: &ReadRequest,
        now: i64,
        touch: bool,
    ) -> Result<Option<Reply>> {
        for (key, _) in &r.targets {
            self.expire_key(key, now);
            // A blocked plain reader is waiting for stream entries. An
            // intermediate change to another type does not satisfy that wait.
            if !touch && r.group.is_none() {
                continue;
            }
            let s = self.stream(key)?;
            if let Some((name, _)) = &r.group
                && !s.is_some_and(|v| v.groups.contains_key(name))
            {
                return Err(NO_GROUP);
            }
        }
        let mut result = Vec::new();
        let mut remaining = r.max_count;
        for (key, pos) in &r.targets {
            if remaining == 0 {
                break;
            }
            let s = match self.stream(key) {
                Ok(Some(s)) => s,
                Ok(None) => continue,
                Err(_) if !touch && r.group.is_none() => continue,
                Err(err) => return Err(err),
            };
            let count = remaining.min(r.count);
            let mut include_empty = false;
            let rows = if let Some((name, owner)) = &r.group {
                let source = s;
                let mut s = source.clone();
                let group = s.groups.get_mut(name).unwrap();
                let mut rows = Vec::new();
                let mut changed = false;
                let consumer = group.consumers.get(owner);
                let new_consumer = consumer.is_none();
                if touch && consumer.is_none_or(|c| c.seen != now) {
                    group
                        .consumers
                        .entry(owner.clone())
                        .or_insert_with(|| Consumer::new(now))
                        .seen = now;
                    changed = true;
                }
                match pos {
                    Position::New => {
                        for (&id, fields) in s
                            .entries
                            .range((Excluded(group.last), Unbounded))
                            .take(count)
                        {
                            source.advance_group(group, id);
                            if !r.no_ack {
                                group.assign(id, owner, now, 1, now);
                            }
                            rows.push(entry(id, Some(fields)));
                        }
                    }
                    Position::After(start) => {
                        include_empty = true;
                        let ids: Vec<_> = group
                            .consumers
                            .get(owner)
                            .map(|c| {
                                c.pending
                                    .range((Excluded(*start), Unbounded))
                                    .take(count)
                                    .copied()
                                    .collect()
                            })
                            .unwrap_or_default();
                        for id in ids {
                            let fields = s.entries.get(&id);
                            if fields.is_some() {
                                let p = group.pending.get_mut(&id).unwrap();
                                p.time = now;
                                p.count = p.count.saturating_add(1);
                            }
                            rows.push(entry(id, fields));
                        }
                    }
                    Position::Latest => unreachable!(),
                }
                if !rows.is_empty() {
                    group
                        .consumers
                        .entry(owner.clone())
                        .or_insert_with(|| Consumer::new(now))
                        .active = Some(now);
                    changed = true;
                }
                if changed {
                    if new_consumer || matches!(pos, Position::New) && !rows.is_empty() {
                        self.write_group(key, s, new_consumer.then_some("xgroup-createconsumer"));
                    } else {
                        self.capture_value(key);
                        if let Some(entry) = self.data.entries.get_mut(key) {
                            entry.value = Object::Stream(Box::new(s));
                        }
                    }
                }
                rows
            } else {
                match pos {
                    Position::After(id) => s
                        .entries
                        .range((Excluded(*id), Unbounded))
                        .take(count)
                        .map(|(&id, f)| entry(id, Some(f)))
                        .collect(),
                    Position::Latest => s
                        .entries
                        .get_max()
                        .map(|(id, f)| vec![entry(*id, Some(f))])
                        .unwrap_or_default(),
                    Position::New => unreachable!(),
                }
            };
            if !rows.is_empty() || include_empty {
                remaining -= rows.len();
                result.push((Reply::Bulk(key.clone()), Reply::Array(rows)));
            }
        }
        Ok((!result.is_empty()).then_some(Reply::Streams(result)))
    }
}
