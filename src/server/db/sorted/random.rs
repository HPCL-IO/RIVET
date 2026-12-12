use super::{Db, Reply, Result, SYNTAX, collection, eq, integer};
use bytes::Bytes;
use std::collections::HashMap;

pub(in crate::server::db) fn index(len: usize) -> Result<usize> {
    let bound = len as u64;
    let threshold = bound.wrapping_neg() % bound;
    loop {
        let sample = getrandom::u64().map_err(|_| "ERR random source unavailable")?;
        if sample >= threshold {
            return Ok((sample % bound) as usize);
        }
    }
}

pub(super) fn sample(db: &Db, key: &Bytes, args: &[Bytes]) -> Result<Reply> {
    let count = args.first().map(|raw| integer(raw)).transpose()?;
    if count == Some(i64::MIN) {
        return Err(
            "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
        );
    }
    let scores = args.len() == 2;
    if scores && !eq(&args[1], b"WITHSCORES") {
        return Err(SYNTAX);
    }
    if scores && count.is_some_and(|n| n.unsigned_abs() > i64::MAX as u64 / 2) {
        return Err("ERR value is out of range");
    }
    let z = db.sorted(key)?;
    let len = z.order.len();
    let Some(count) = count else {
        return Ok(if len == 0 {
            Reply::Null
        } else {
            Reply::Bulk(z.order[index(len)?].0.clone())
        });
    };
    if len == 0 {
        return Ok(Reply::Array(Vec::new()));
    }
    let amount = if count < 0 {
        count.unsigned_abs()
    } else {
        (count as u64).min(len as u64)
    };
    let mut budget = 64 * 1024 * 1024usize;
    if amount > (budget / 24) as u64 {
        return Err("ERR response exceeds size limit");
    }
    let mut selected = Vec::new();
    let mut swaps = HashMap::new();
    for taken in 0..amount as usize {
        let i = if count < 0 {
            index(len)?
        } else {
            let last = len - taken - 1;
            let position = index(last + 1)?;
            let selected = swaps.remove(&position).unwrap_or(position);
            if position != last {
                let replacement = swaps.remove(&last).unwrap_or(last);
                swaps.insert(position, replacement);
            }
            selected
        };
        let row = &z.order[i];
        budget = budget
            .checked_sub(row.0.len() + if scores { 80 } else { 24 })
            .ok_or("ERR response exceeds size limit")?;
        selected.push(row.clone());
    }
    Ok(if scores {
        Reply::Scored(selected)
    } else {
        collection(selected.into_iter().map(|r| r.0))
    })
}
