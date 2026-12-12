use super::{
    Db, Object, Op, Reply, Result, SYNTAX, collection, eq, integer, sorted::random::index,
};
use crate::protocol::MAX_FRAME;
use bytes::Bytes;

impl Db {
    pub(super) fn sample(&mut self, op: Op, args: &[Bytes], now: i64) -> Result<Reply> {
        if op == Op::Randomkey {
            self.expire_due(now, usize::MAX);
            let len = self.data.entries.len();
            return Ok(if len == 0 {
                Reply::Null
            } else {
                let initial = self.data.entries.keys().nth(index(len)?).unwrap();
                if self.expiry_pause.is_some() && self.visible_entry(initial).is_none() {
                    let eligible = || {
                        self.data
                            .entries
                            .keys()
                            .filter(|key| self.visible_entry(key).is_some())
                    };
                    let available = eligible().count();
                    if available > 0 {
                        return Ok(Reply::Bulk(
                            eligible().nth(index(available)?).unwrap().clone(),
                        ));
                    }
                }
                Reply::Bulk(initial.clone())
            });
        }
        let key = &args[0];
        let count = args.get(1).map(|v| integer(v)).transpose()?;
        let requested = count.unwrap_or(1);
        if op == Op::Spop && requested < 0 {
            return Err("ERR value is out of range, must be positive");
        }
        let with_values = args.len() == 3;
        if with_values && (op != Op::Hrandfield || !eq(&args[2], b"WITHVALUES")) {
            return Err(SYNTAX);
        }
        if requested == i64::MIN
            || (with_values && requested.unsigned_abs() > (i64::MAX as u64) / 2)
        {
            return Err("ERR value is out of range");
        }
        let mut set = None;
        let mut rows: Vec<(Bytes, Option<Bytes>)> = if op == Op::Hrandfield {
            self.field_hash(key)?
                .values
                .iter()
                .map(|(k, v)| (k, with_values.then_some(v)))
                .collect()
        } else {
            let values = self.members(key, now)?;
            let rows = values.iter().map(|v| (v, None)).collect();
            if op == Op::Spop {
                set = Some(values);
            }
            rows
        };
        if rows.is_empty() {
            return Ok(if count.is_some() {
                Reply::Array(vec![])
            } else {
                Reply::Null
            });
        }
        let draws = if requested < 0 {
            requested.unsigned_abs()
        } else {
            (requested as u64).min(rows.len() as u64)
        };
        let mut budget = MAX_FRAME;
        if draws > (budget / 24) as u64 {
            return Err("ERR response exceeds size limit");
        }
        let mut selected = Vec::new();
        for _ in 0..draws {
            let i = index(rows.len())?;
            let row = if requested < 0 {
                rows[i].clone()
            } else {
                rows.swap_remove(i)
            };
            budget = budget
                .checked_sub(24 + row.0.len() + row.1.as_ref().map_or(0, |v| v.len() + 24))
                .ok_or("ERR response exceeds size limit")?;
            selected.push(row);
        }
        if let Some(mut values) = set
            && !selected.is_empty()
        {
            for (k, _) in &selected {
                values.remove(k);
            }
            if values.is_empty() {
                self.delete(key);
            } else {
                self.update(key, Object::Set(values));
            }
        }
        if count.is_none() {
            return Ok(Reply::Bulk(selected.pop().unwrap().0));
        }
        if with_values {
            let pairs: Vec<_> = selected
                .into_iter()
                .map(|(k, v)| (Reply::Bulk(k), Reply::Bulk(v.unwrap())))
                .collect();
            let flat = Reply::Array(
                pairs
                    .iter()
                    .flat_map(|(k, v)| [k.clone(), v.clone()])
                    .collect(),
            );
            let nested = Reply::Array(
                pairs
                    .into_iter()
                    .map(|(k, v)| Reply::Array(vec![k, v]))
                    .collect(),
            );
            return Ok(Reply::Protocol(Box::new(flat), Box::new(nested)));
        }
        Ok(collection(selected.into_iter().map(|(k, _)| k)))
    }
}
