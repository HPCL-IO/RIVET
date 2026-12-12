use super::{ARITY, Db, Object, Op, Reply, Result, SYNTAX, WRONG, eq, integer, optional};
use bytes::Bytes;

impl Db {
    fn sort_lookup(&mut self, pattern: &[u8], member: &Bytes, now: i64) -> Result<Option<Bytes>> {
        if pattern == b"#" {
            return Ok(Some(member.clone()));
        }
        let Some(star) = pattern.iter().position(|b| *b == b'*') else {
            return Ok(None);
        };
        let suffix = &pattern[star + 1..];
        let field = suffix
            .windows(2)
            .position(|w| w == b"->")
            .filter(|i| i + 2 < suffix.len());
        let tail = field.map_or(suffix, |at| &suffix[..at]);
        let key: Bytes = [&pattern[..star], member.as_ref(), tail].concat().into();
        self.expire_key(&key, now);
        let Some(obj) = self.get(&key) else {
            return Ok(None);
        };
        Ok(match (obj, field) {
            (Object::String(value), None) => Some(value.read()?),
            (Object::Hash(values), Some(at)) => values.get(&suffix[at + 2..]).cloned(),
            (Object::HashWithExpiry(hash), Some(at)) => hash.values.get(&suffix[at + 2..]).cloned(),
            _ => None,
        })
    }

    pub(super) fn sort(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        let (key, options) = a.split_first().ok_or(ARITY)?;
        let (mut by, mut store, mut gets) = (None, None, Vec::new());
        let (mut alpha, mut desc) = (false, false);
        let (mut start, mut count) = (0, usize::MAX);
        let mut args = options.iter();
        while let Some(opt) = args.next() {
            if eq(opt, b"ALPHA") {
                alpha = true;
            } else if eq(opt, b"ASC") || eq(opt, b"DESC") {
                desc = eq(opt, b"DESC");
            } else if eq(opt, b"LIMIT") {
                start = integer(args.next().ok_or(SYNTAX)?)?.max(0) as usize;
                count = usize::try_from(integer(args.next().ok_or(SYNTAX)?)?).unwrap_or(usize::MAX);
            } else if eq(opt, b"BY") {
                by = Some(args.next().ok_or(SYNTAX)?);
            } else if eq(opt, b"GET") {
                gets.push(args.next().ok_or(SYNTAX)?);
            } else if eq(opt, b"STORE") && op == Op::Sort {
                store = Some(args.next().ok_or(SYNTAX)?);
            } else {
                return Err(SYNTAX);
            }
        }
        let unordered = matches!(self.get(key), Some(Object::Set(_)));
        let mut members: Vec<Bytes> = match self.get(key) {
            None => Vec::new(),
            Some(Object::List(list)) => list.iter().map(|b| b.read()).collect::<Result<_>>()?,
            Some(Object::Set(set)) => set.iter().cloned().collect(),
            Some(Object::Sorted(z)) => z.order.iter().map(|r| r.0.clone()).collect(),
            _ => return Err(WRONG),
        };
        if by.is_some_and(|p| !p.contains(&b'*')) {
            if unordered && store.is_some() {
                members.sort_unstable();
            }
            if desc {
                members.reverse();
            }
        } else {
            let mut rows = Vec::with_capacity(members.len());
            for member in members {
                let value = by.map_or_else(
                    || Ok(Some(member.clone())),
                    |p| self.sort_lookup(p, &member, now),
                )?;
                let weight = if alpha {
                    0.0
                } else {
                    value
                        .as_deref()
                        .map(super::sorted::numeric_score)
                        .transpose()
                        .map_err(|_| "ERR One or more scores can't be converted into double")?
                        .unwrap_or(0.0)
                };
                rows.push((member, value, weight));
            }
            rows.sort_by(|a, b| {
                let cmp = if alpha {
                    a.1.cmp(&b.1)
                } else {
                    a.2.total_cmp(&b.2).then_with(|| a.0.cmp(&b.0))
                };
                if desc { cmp.reverse() } else { cmp }
            });
            members = rows.into_iter().map(|r| r.0).collect();
        }
        let selected = members.into_iter().skip(start).take(count);
        if selected.len().saturating_mul(gets.len().max(1)) > (64 << 20) / size_of::<Reply>() {
            return Err("ERR sorted result exceeds size limit");
        }
        let mut result = Vec::new();
        for member in selected {
            if gets.is_empty() {
                result.push(Some(member));
            } else {
                for pattern in &gets {
                    result.push(self.sort_lookup(pattern, &member, now)?);
                }
            }
        }
        if let Some(key) = store {
            let n = result.len();
            if n == 0 {
                self.delete(key);
            } else {
                self.store(
                    key,
                    Object::List(
                        result
                            .into_iter()
                            .map(|b| b.unwrap_or_default().into())
                            .collect(),
                    ),
                    None,
                );
            }
            Ok(Reply::Int(n as i64))
        } else {
            Ok(Reply::Array(result.into_iter().map(optional).collect()))
        }
    }
}
