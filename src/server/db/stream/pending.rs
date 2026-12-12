use super::*;

fn pending(g: &Group, a: &[Bytes], now: i64) -> Result<Reply> {
    if a.is_empty() {
        let by_consumer: Vec<_> = g
            .consumers
            .iter()
            .filter(|(_, c)| !c.pending.is_empty())
            .map(|(name, c)| {
                Reply::Array(vec![
                    Reply::Bulk(name.clone()),
                    Reply::Bulk(c.pending.len().to_string().into()),
                ])
            })
            .collect();
        return Ok(Reply::Array(vec![
            Reply::Int(g.pending.len() as i64),
            g.pending
                .get_min()
                .map(|(id, _)| id.reply())
                .unwrap_or(Reply::Null),
            g.pending
                .get_max()
                .map(|(id, _)| id.reply())
                .unwrap_or(Reply::Null),
            if by_consumer.is_empty() {
                Reply::NullArray
            } else {
                Reply::Array(by_consumer)
            },
        ]));
    }
    let (idle, a) = match a {
        [flag, ms, tail @ ..] if eq(flag, b"IDLE") => (integer(ms)?.max(0), tail),
        _ => (0, a),
    };
    if !(3..=4).contains(&a.len()) {
        return Err(ARITY);
    }
    let lo = Id::bound(&a[0], false)?;
    let hi = Id::bound(&a[1], true)?;
    let count = integer(&a[2])?.max(0) as usize;
    let mut rows = Vec::new();
    if let (Some(lo), Some(hi)) = (lo, hi)
        && lo <= hi
    {
        for (id, p) in g
            .pending
            .range(lo..=hi)
            .filter(|(_, p)| {
                now.saturating_sub(p.time) >= idle && a.get(3).is_none_or(|c| *c == p.consumer)
            })
            .take(count)
        {
            rows.push(Reply::Array(vec![
                id.reply(),
                Reply::Bulk(p.consumer.clone()),
                Reply::Int((now - p.time).max(0)),
                Reply::Int(p.count),
            ]));
        }
    }
    Ok(Reply::Array(rows))
}

#[derive(Default)]
struct Claim {
    just_id: bool,
    force: bool,
    retries: Option<i64>,
    time: Option<i64>,
    last: Option<Id>,
}
impl Claim {
    fn parse(a: &[Bytes], now: i64) -> Result<(Vec<Id>, Self)> {
        let mut ids = Vec::new();
        let mut i = 0;
        while let Some(raw) = a.get(i)
            && let Ok(id) = Id::parse(raw, 0)
        {
            ids.push(id);
            i += 1;
        }
        if ids.is_empty() {
            return Err(INVALID_ID);
        }
        let mut opts = Self::default();
        let mut args = a[i..].iter();
        while let Some(opt) = args.next() {
            if eq(opt, b"JUSTID") {
                opts.just_id = true;
            } else if eq(opt, b"FORCE") {
                opts.force = true;
            } else if eq(opt, b"IDLE") {
                opts.time = Some(
                    now.saturating_sub(integer(args.next().ok_or(SYNTAX)?)?.max(0))
                        .max(0),
                );
            } else if eq(opt, b"TIME") {
                opts.time = Some(integer(args.next().ok_or(SYNTAX)?)?.clamp(0, now));
            } else if eq(opt, b"RETRYCOUNT") {
                opts.retries = Some(integer(args.next().ok_or(SYNTAX)?)?);
            } else if eq(opt, b"LASTID") {
                opts.last = Some(Id::parse(args.next().ok_or(SYNTAX)?, 0)?);
            } else {
                return Err(SYNTAX);
            }
        }
        Ok((ids, opts))
    }
}

impl Db {
    pub(super) fn pending_command(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        let key = &a[0];
        let Some(s) = self.stream(key)? else {
            return if op == Op::Xack {
                Ok(Reply::Int(0))
            } else {
                Err(NO_GROUP)
            };
        };
        let mut s = s.clone();
        let Some(g) = s.groups.get_mut(&a[1]) else {
            return if op == Op::Xack {
                Ok(Reply::Int(0))
            } else {
                Err(NO_GROUP)
            };
        };
        let mut new_consumer = false;
        let reply = match op {
            Op::Xpending => return pending(g, &a[2..], now),
            Op::Xack => {
                let ids = a[2..]
                    .iter()
                    .map(|raw| Id::parse(raw, 0))
                    .collect::<Result<Vec<_>>>()?;
                let n = ids.into_iter().filter(|id| g.ack(*id)).count();
                if n == 0 {
                    return Ok(Reply::Int(0));
                }
                Reply::Int(n as i64)
            }
            Op::Xclaim | Op::Xautoclaim => {
                let owner = &a[2];
                let idle = integer(&a[3])?.max(0);
                let auto = op == Op::Xautoclaim;
                let (ids, opts, count) = if auto {
                    let start = Id::bound(&a[4], false)?.ok_or(SYNTAX)?;
                    let mut count = 100usize;
                    let mut opts = Claim::default();
                    let mut args = a[5..].iter();
                    while let Some(opt) = args.next() {
                        if eq(opt, b"JUSTID") {
                            opts.just_id = true;
                        } else if eq(opt, b"COUNT") {
                            count = usize::try_from(integer(args.next().ok_or(SYNTAX)?)?)
                                .ok()
                                .filter(|n| *n > 0)
                                .ok_or(SYNTAX)?;
                        } else {
                            return Err(SYNTAX);
                        }
                    }
                    let ids = g
                        .pending
                        .range(start..)
                        .take(count.saturating_mul(10))
                        .map(|(&id, _)| id)
                        .collect();
                    (ids, opts, count)
                } else {
                    let (ids, opts) = Claim::parse(&a[4..], now)?;
                    (ids, opts, usize::MAX)
                };
                new_consumer = !g.consumers.contains_key(owner);
                let c = g
                    .consumers
                    .entry(owner.clone())
                    .or_insert_with(|| Consumer::new(now));
                c.seen = now;
                if let Some(last) = opts.last
                    && last > g.last
                {
                    g.last = last;
                    g.read = None;
                }
                let mut claimed = Vec::new();
                let mut deleted = Vec::new();
                let mut last = None;
                for id in ids {
                    if claimed.len() + deleted.len() >= count {
                        break;
                    }
                    last = Some(id);
                    let Some(fields) = s.entries.get(&id) else {
                        if g.ack(id) {
                            deleted.push(id.reply());
                        }
                        continue;
                    };
                    let deliveries = match g.pending.get(&id) {
                        Some(p) if now.saturating_sub(p.time) >= idle => {
                            p.count.saturating_add(i64::from(!opts.just_id))
                        }
                        None if opts.force => 1,
                        _ => continue,
                    };
                    g.assign(
                        id,
                        owner,
                        opts.time.unwrap_or(now),
                        opts.retries.filter(|n| *n >= 0).unwrap_or(deliveries),
                        now,
                    );
                    claimed.push(if opts.just_id {
                        id.reply()
                    } else {
                        entry(id, Some(fields))
                    });
                }
                if auto {
                    let next = last
                        .and_then(|id| {
                            g.pending
                                .range((Excluded(id), Unbounded))
                                .next()
                                .map(|(&id, _)| id)
                        })
                        .unwrap_or(ZERO);
                    Reply::Array(vec![
                        next.reply(),
                        Reply::Array(claimed),
                        Reply::Array(deleted),
                    ])
                } else {
                    Reply::Array(claimed)
                }
            }
            _ => return Err(ARITY),
        };
        self.write_group(key, s, new_consumer.then_some("xgroup-createconsumer"));
        Ok(reply)
    }
}
