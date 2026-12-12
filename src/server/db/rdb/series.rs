use super::*;
use crate::server::db::series::{Policy, Series, gorilla::Chunk};

pub(super) const MODULE: u64 = 0x4d20c1f9360f1008;
fn uint(w: &mut impl Write, n: u64) -> io::Result<()> {
    w.write_all(&[2])?;
    if n > u32::MAX as u64 {
        w.write_all(&[129])?;
        w.write_all(&n.to_be_bytes())
    } else {
        write_len(w, n as usize)
    }
}
fn bytes(w: &mut impl Write, b: &[u8]) -> io::Result<()> {
    w.write_all(&[5])?;
    write_string(w, b)
}
fn double(w: &mut impl Write, v: f64) -> io::Result<()> {
    w.write_all(&[4])?;
    w.write_all(&v.to_le_bytes())
}
fn ty(r: &mut Reader<impl Read>, expected: u8) -> io::Result<()> {
    if r.byte()? != expected {
        Err(invalid("wrong time-series module field type"))
    } else {
        Ok(())
    }
}
fn u(r: &mut Reader<impl Read>) -> io::Result<u64> {
    ty(r, 2)?;
    Ok(r.len()? as u64)
}
fn b(r: &mut Reader<impl Read>) -> io::Result<Bytes> {
    ty(r, 5)?;
    r.string()
}
fn f(r: &mut Reader<impl Read>) -> io::Result<f64> {
    ty(r, 4)?;
    Ok(f64::from_le_bytes(r.fixed()?))
}
fn nonnegative(n: u64) -> io::Result<i64> {
    i64::try_from(n).map_err(invalid)
}

pub(super) fn encode(w: &mut impl Write, key: &Bytes, s: &Series, full: bool) -> io::Result<()> {
    if full && s.has_links() {
        return Err(invalid("time-series rules require a native snapshot"));
    }
    w.write_all(&[129])?;
    w.write_all(&MODULE.to_be_bytes())?;
    bytes(w, key)?;
    let (last, value) = s.samples.get_max().copied().unwrap_or((0, 0.0));
    uint(w, s.retention as u64)?;
    uint(w, s.chunk as u64)?;
    uint(w, if s.compressed { 2 } else { 1 })?;
    uint(w, last as u64)?;
    double(w, value)?;
    uint(w, s.samples.len() as u64)?;
    uint(
        w,
        match s.policy {
            Policy::Block => 1,
            Policy::Last => 2,
            Policy::First => 3,
            Policy::Min => 4,
            Policy::Max => 5,
            Policy::Sum => 6,
        },
    )?;
    uint(w, 0)?;
    uint(w, s.ignore.0 as u64)?;
    double(w, s.ignore.1)?;
    uint(w, s.labels.len() as u64)?;
    for (k, v) in &s.labels {
        bytes(w, k)?;
        bytes(w, v)?
    }
    uint(w, 0)?;
    let per = (s.chunk / if s.compressed { 20 } else { 16 }).max(1);
    let n = s.samples.len().div_ceil(per).max(1);
    uint(w, n as u64)?;
    let mut rows = s.samples.iter().map(|(&t, &v)| (t, v));
    for _ in 0..n {
        let batch: Vec<_> = rows.by_ref().take(per).collect();
        if s.compressed {
            let encoded = Chunk::encode(&batch);
            for n in encoded.header {
                uint(w, n)?
            }
            bytes(w, &encoded.bytes)?;
        } else {
            let base = batch.first().map_or(0, |(t, _)| *t);
            let size = (batch.len() * 16).max(16);
            uint(w, base as u64)?;
            uint(w, batch.len() as u64)?;
            uint(w, size as u64)?;
            let mut data = Vec::with_capacity(size);
            for (t, v) in batch {
                data.extend(t.to_le_bytes());
                data.extend(v.to_le_bytes());
            }
            data.resize(size, 0);
            bytes(w, &data)?;
        }
    }
    w.write_all(&[0])
}

pub(super) fn decode(r: &mut Reader<impl Read>, version: u64) -> io::Result<Object> {
    if !(8..=9).contains(&version) {
        return Err(invalid("unsupported time-series RDB version"));
    }
    let _key = b(r)?;
    let mut s = Series::default();
    s.retention = nonnegative(u(r)?)?;
    s.chunk = usize::try_from(u(r)?).map_err(invalid)?;
    if !(48..=1_048_576).contains(&s.chunk) || !s.chunk.is_multiple_of(8) {
        return Err(invalid("invalid time-series chunk size"));
    }
    s.compressed = match u(r)? {
        1 => false,
        2 => true,
        _ => return Err(invalid("unknown time-series encoding")),
    };
    let last = nonnegative(u(r)?)?;
    let last_value = f(r)?;
    let n = usize::try_from(u(r)?).map_err(invalid)?;
    r.charge(
        n.checked_mul(40)
            .ok_or_else(|| invalid("time-series size overflow"))?,
    )?;
    s.policy = match u(r)? {
        0 | 1 => Policy::Block,
        2 => Policy::Last,
        3 => Policy::First,
        4 => Policy::Min,
        5 => Policy::Max,
        6 => Policy::Sum,
        _ => return Err(invalid("invalid time-series duplicate policy")),
    };
    if u(r)? != 0 {
        return Err(invalid("time-series rules require a native snapshot"));
    }
    s.ignore = (nonnegative(u(r)?)?, f(r)?);
    if !s.ignore.1.is_finite() || s.ignore.1 < 0.0 {
        return Err(invalid("invalid time-series ignore threshold"));
    }
    for _ in 0..u(r)? {
        r.charge(48)?;
        s.labels.push_back((b(r)?, b(r)?));
    }
    if u(r)? != 0 {
        return Err(invalid("time-series rules require a native snapshot"));
    }
    let mut rows = 0;
    let mut push = |t: i64, v: f64| {
        if t < 0 || rows >= n || s.samples.get_max().is_some_and(|&(prev, _)| prev >= t) {
            return Err(invalid("invalid time-series sample order"));
        }
        s.samples.insert(t, v);
        rows += 1;
        Ok(())
    };
    let chunks = u(r)?;
    if chunks > n.max(1) as u64 {
        return Err(invalid("invalid time-series chunk count"));
    }
    for _ in 0..chunks {
        if s.compressed {
            let mut fields = [0u64; 10];
            for n in &mut fields {
                *n = u(r)?;
            }
            Chunk::decode(fields, &b(r)?, &mut push)?;
        } else {
            let base = nonnegative(u(r)?)?;
            let count = usize::try_from(u(r)?).map_err(invalid)?;
            let size = u(r)?;
            let data = b(r)?;
            if size != data.len() as u64 || count > data.len() / 16 {
                return Err(invalid("invalid raw time-series chunk"));
            }
            for (i, row) in data.chunks_exact(16).take(count).enumerate() {
                let t = i64::from_le_bytes(row[..8].try_into().unwrap());
                if i == 0 && base != t {
                    return Err(invalid("invalid time-series chunk timestamp"));
                }
                push(t, f64::from_le_bytes(row[8..].try_into().unwrap()))?;
            }
        }
    }
    if rows != n
        || s.samples
            .get_max()
            .is_some_and(|&(t, v)| t != last || v.to_bits() != last_value.to_bits())
    {
        return Err(invalid("invalid time-series sample totals"));
    }
    ty(r, 0)?;
    s.trim();
    Ok(Object::Series(Box::new(s)))
}
