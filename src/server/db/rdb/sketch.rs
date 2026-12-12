use super::module::*;
use super::*;
use crate::server::db::sketch::{
    Sketch,
    bloom::{Bloom, Link},
};
pub(super) const BLOOM: u64 = 0x3016e5a289bef804;
pub(super) const CMS: u64 = 0x08c4a4f9360f1000;

pub(super) fn encode(w: &mut impl Write, s: &Sketch) -> io::Result<()> {
    w.write_all(&[129])?;
    match s {
        Sketch::CountMin(c) => {
            w.write_all(&CMS.to_be_bytes())?;
            uint(w, c.width as u64)?;
            uint(w, c.depth as u64)?;
            uint(w, c.count)?;
            bytes(
                w,
                &c.cells
                    .iter()
                    .flat_map(|n| n.to_le_bytes())
                    .collect::<Vec<_>>(),
            )?;
        }
        Sketch::Bloom(s) => {
            w.write_all(&BLOOM.to_be_bytes())?;
            uint(w, s.filters.iter().map(|l| l.count as u64).sum())?;
            uint(w, s.filters.len() as u64)?;
            uint(w, s.options().into())?;
            uint(w, s.growth.into())?;
            for l in &s.filters {
                uint(w, l.capacity as u64)?;
                double(w, l.rate)?;
                uint(w, l.hashes.into())?;
                double(w, l.bpe)?;
                uint(w, (l.words.len() * 64) as u64)?;
                uint(w, 0)?;
                bytes(w, &l.raw())?;
                uint(w, l.count as u64)?;
            }
        }
    }
    w.write_all(&[0])
}
pub(super) fn decode(r: &mut Reader<impl Read>, id: u64) -> io::Result<Object> {
    if id == CMS {
        let width = usize::try_from(u(r)?).map_err(invalid)?;
        let depth = usize::try_from(u(r)?).map_err(invalid)?;
        let count = u(r)?;
        let raw = b(r)?;
        if width == 0
            || depth == 0
            || width.checked_mul(depth).and_then(|n| n.checked_mul(4)) != Some(raw.len())
            || count > i64::MAX as u64
        {
            return Err(invalid("invalid count-min sketch dimensions"));
        }
        r.charge(raw.len())?;
        let cells = raw
            .chunks_exact(4)
            .map(|b| u32::from_le_bytes(b.try_into().unwrap()))
            .collect();
        ty(r, 0)?;
        return Ok(Object::Sketch(Box::new(Sketch::CountMin(
            crate::server::db::sketch::countmin::CountMin {
                width,
                depth,
                count,
                cells,
            },
        ))));
    }
    if id != BLOOM {
        return Err(invalid("unknown probabilistic type"));
    }
    let total = u(r)?;
    let n = u(r)?;
    let opts = u(r)?;
    let growth = u32::try_from(u(r)?).map_err(invalid)?;
    let mut filters = Vector::new();
    let mut count = 0u64;
    if !matches!(opts, 5 | 13) || growth == 0 || n == 0 {
        return Err(invalid("invalid Bloom header"));
    }
    for _ in 0..n {
        r.charge(96)?;
        let capacity = u(r)?;
        let rate = f(r)?;
        let hashes = u32::try_from(u(r)?).map_err(invalid)?;
        let bpe = f(r)?;
        let bits = u(r)?;
        let pow = u(r)?;
        let data = b(r)?;
        let items = u(r)?;
        if data.is_empty()
            || !data.len().is_multiple_of(8)
            || bits != data.len() as u64 * 8
            || pow != 0
            || !(0.0 < rate && rate < 1.0)
            || !bpe.is_finite()
            || bpe <= 0.0
            || !(1..=1024).contains(&hashes)
            || capacity == 0
            || capacity > i64::MAX as u64
            || items > capacity
        {
            return Err(invalid("invalid Bloom filter"));
        }
        r.charge(data.len())?;
        let words = data
            .chunks_exact(8)
            .map(|v| u64::from_le_bytes(v.try_into().unwrap()))
            .collect();
        count = count
            .checked_add(items)
            .ok_or_else(|| invalid("invalid Bloom count"))?;
        filters.push_back(Link {
            capacity: capacity as usize,
            rate,
            bpe,
            hashes,
            count: items as usize,
            words,
        });
    }
    if count != total {
        return Err(invalid("invalid Bloom cardinality"));
    }
    ty(r, 0)?;
    Ok(Object::Sketch(Box::new(Sketch::Bloom(Bloom {
        scalable: opts == 5,
        growth,
        filters,
    }))))
}
