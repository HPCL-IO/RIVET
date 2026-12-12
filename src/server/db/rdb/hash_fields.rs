use super::{Reader, invalid, write_len, write_string};
use crate::server::db::{
    Object,
    field_expiry::{FieldHash, MAX_FIELD_TIME},
};
use bytes::Bytes;
use std::io::{self, Read, Write};

pub(super) fn encode(out: &mut impl Write, hash: &FieldHash) -> io::Result<()> {
    let first = hash.deadlines.values().min().copied().unwrap_or(0);
    out.write_all(&first.to_le_bytes())?;
    write_len(out, hash.values.len())?;
    for (field, value) in hash.values.iter() {
        let relative = hash.deadlines.get(&field).map_or(0, |at| at - first + 1);
        write_len(out, relative.try_into().map_err(invalid)?)?;
        write_string(out, &field)?;
        write_string(out, &value)?;
    }
    Ok(())
}

fn insert(hash: &mut FieldHash, field: Bytes, value: Bytes, at: i64) -> io::Result<()> {
    if !(0..=MAX_FIELD_TIME).contains(&at) || hash.values.insert(field.clone(), value).is_some() {
        return Err(invalid("invalid hash field or expiry"));
    }
    if at > 0 {
        hash.set_expiry(&field, Some(at));
    }
    Ok(())
}

pub(super) fn decode(r: &mut Reader<impl Read>, kind: u8) -> io::Result<Object> {
    let first = if kind >= 24 {
        i64::from_le_bytes(r.fixed()?)
    } else {
        0
    };
    let mut hash = FieldHash::restoring();
    if kind == 23 || kind == 25 {
        let raw = r.string()?;
        let values = r.elements(raw, true)?;
        if !values.len().is_multiple_of(3) {
            return Err(invalid("invalid hash listpack with field expiry"));
        }
        for t in values.chunks_exact(3) {
            let at = crate::server::db::integer(&t[2]).map_err(invalid)?;
            insert(&mut hash, t[0].clone(), t[1].clone(), at)?;
        }
    } else {
        let n = r.count(64)?;
        for _ in 0..n {
            let stamp = i64::try_from(r.len()?).map_err(invalid)?;
            let at = if kind == 24 && stamp != 0 {
                first
                    .checked_add(stamp - 1)
                    .ok_or_else(|| invalid("hash field expiry overflow"))?
            } else {
                stamp
            };
            insert(&mut hash, r.string()?, r.string()?, at)?;
        }
    }
    if hash.values.is_empty() {
        return Err(invalid("empty hash"));
    }
    if hash.deadlines.is_empty() {
        Ok(Object::Hash(hash.values))
    } else {
        Ok(Object::HashWithExpiry(Box::new(hash)))
    }
}
