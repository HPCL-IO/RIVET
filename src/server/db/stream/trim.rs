use super::*;

#[derive(Default, Clone, Copy, PartialEq)]
enum Policy {
    #[default]
    Keep,
    Remove,
    Acknowledged,
}
impl Policy {
    fn parse(raw: &[u8]) -> Option<Self> {
        if eq(raw, b"KEEPREF") {
            Some(Self::Keep)
        } else if eq(raw, b"DELREF") {
            Some(Self::Remove)
        } else if eq(raw, b"ACKED") {
            Some(Self::Acknowledged)
        } else {
            None
        }
    }
    fn eligible(self, s: &Stream, id: Id) -> bool {
        self != Self::Acknowledged
            || s.groups
                .values()
                .all(|g| g.last >= id && !g.pending.contains_key(&id))
    }
    fn remove(self, s: &mut Stream, id: Id) -> (i64, bool) {
        if !self.eligible(s, id) {
            return (2, false);
        }
        let mut changed = false;
        if self == Self::Remove {
            let names: Vec<_> = s
                .groups
                .iter()
                .filter(|(_, g)| g.pending.contains_key(&id))
                .map(|(n, _)| n.clone())
                .collect();
            for name in names {
                changed |= s.groups.get_mut(&name).unwrap().ack(id);
            }
        }
        if s.entries.remove(&id).is_some() {
            (1, true)
        } else {
            (-1, changed)
        }
    }
}

enum Threshold {
    Length(usize),
    Minimum(Id),
}
#[derive(Default)]
pub(super) struct Options {
    pub no_create: bool,
    threshold: Option<Threshold>,
    policy: Policy,
    approximate: bool,
    limit: Option<usize>,
}

impl Options {
    pub fn parse(mut a: &[Bytes], adding: bool) -> Result<(Self, &[Bytes])> {
        let mut cfg = Self::default();
        let mut policy = None;
        while let Some((flag, rest)) = a.split_first() {
            if let Some(p) = Policy::parse(flag) {
                if policy.replace(p).is_some() {
                    return Err(SYNTAX);
                }
                a = rest;
            } else if adding && eq(flag, b"NOMKSTREAM") {
                cfg.no_create = true;
                a = rest;
            } else if eq(flag, b"LIMIT") && cfg.limit.is_none() {
                let (n, tail) = rest.split_first().ok_or(SYNTAX)?;
                cfg.limit = Some(usize::try_from(integer(n)?).map_err(|_| SYNTAX)?);
                a = tail;
            } else if (eq(flag, b"MAXLEN") || eq(flag, b"MINID")) && cfg.threshold.is_none() {
                let (mark, tail) = rest.split_first().ok_or(SYNTAX)?;
                let (v, tail) = if mark.as_ref() == b"~" || mark.as_ref() == b"=" {
                    cfg.approximate = mark.as_ref() == b"~";
                    tail.split_first().ok_or(SYNTAX)?
                } else {
                    (mark, tail)
                };
                cfg.threshold = Some(if eq(flag, b"MAXLEN") {
                    Threshold::Length(usize::try_from(integer(v)?).map_err(|_| SYNTAX)?)
                } else {
                    Threshold::Minimum(Id::parse(v, 0)?)
                });
                a = tail;
            } else {
                break;
            }
        }
        if !adding && cfg.threshold.is_none() || cfg.limit.is_some() && !cfg.approximate {
            return Err(SYNTAX);
        }
        cfg.policy = policy.unwrap_or_default();
        Ok((cfg, a))
    }
    pub fn apply(&self, s: &mut Stream, node_entries: usize) -> usize {
        let Some(ref threshold) = self.threshold else {
            return 0;
        };
        let count = match threshold {
            Threshold::Length(max) => s.entries.len().saturating_sub(*max),
            Threshold::Minimum(id) => s.entries.range(..*id).count(),
        };
        let count = if self.approximate {
            let cap = match self.limit {
                Some(0) => usize::MAX,
                Some(n) => n,
                None if node_entries == 0 => usize::MAX,
                None => node_entries.saturating_mul(100),
            };
            let group = if node_entries == 0 {
                s.entries.len().max(1)
            } else {
                node_entries
            };
            let budget = count.min(cap);
            if budget == s.entries.len() {
                budget
            } else {
                // Exact trimming and deletes can leave a partially filled head.
                let offset = (s.added.max(0) as usize).saturating_sub(s.entries.len()) % group;
                let first = group - offset;
                if budget < first {
                    0
                } else {
                    first + (budget - first) / group * group
                }
            }
        } else {
            count
        };
        let ids: Vec<_> = s
            .entries
            .keys()
            .copied()
            .take_while(|id| !matches!(threshold, Threshold::Minimum(min) if id >= min))
            .filter(|id| self.policy.eligible(s, *id))
            .take(count)
            .collect();
        ids.into_iter()
            .filter(|id| self.policy.remove(s, *id).0 == 1)
            .count()
    }
}

pub(super) fn delete_ids(s: &mut Stream, op: Op, a: &[Bytes]) -> Result<(Reply, bool)> {
    let (group, mut a) = if op == Op::Xackdel {
        (Some(&a[0]), &a[1..])
    } else {
        (None, a)
    };
    let policy = if let Some(p) = a.first().and_then(|f| Policy::parse(f)) {
        a = &a[1..];
        p
    } else {
        Policy::Keep
    };
    let [ids, n, tail @ ..] = a else {
        return Err(ARITY);
    };
    if !eq(ids, b"IDS") || tail.is_empty() || integer(n)? != tail.len() as i64 {
        return Err(SYNTAX);
    }
    let ids = tail
        .iter()
        .map(|v| Id::parse(v, 0))
        .collect::<Result<Vec<_>>>()?;
    let mut changed = false;
    let reply = Reply::Array(
        ids.into_iter()
            .map(|id| {
                if let Some(group) = group
                    && !s.groups.get_mut(group).is_some_and(|g| g.ack(id))
                {
                    return Reply::Int(-1);
                }
                let (status, removed) = policy.remove(s, id);
                changed |= group.is_some() || removed;
                if status == 1 {
                    s.max_deleted = s.max_deleted.max(id);
                }
                Reply::Int(if group.is_some() && status == -1 {
                    1
                } else {
                    status
                })
            })
            .collect(),
    );
    Ok((reply, changed))
}
