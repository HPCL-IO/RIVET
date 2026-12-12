use super::module::*;
use super::*;
use crate::server::db::sketch::{
    Sketch,
    bloom::{Bloom, Link},
    cuckoo::Cuckoo,
    digest::Digest,
    topk::{Entry, TopK},
};
pub(super) const BLOOM: u64 = 0x3016e5a289bef804;
pub(super) const CF: u64 = 0x3016e5a289821404;
pub(super) const TOPK: u64 = 0x4e8a4af9360f1000;
pub(super) const DIGEST: u64 = 0x4c3212f9360f1000;
pub(super) const CMS: u64 = 0x08c4a4f9360f1000;

pub(super) fn encode(w: &mut impl Write, s: &Sketch) -> io::Result<()> {
    w.write_all(&[129])?;
    match s {
        Sketch::Digest(c) => {
            let mut d = c.clone();
            d.compress();
            w.write_all(&DIGEST.to_be_bytes())?;
            for x in [d.compression as f64, d.min, d.max] {
                double(w, x)?
            }
            for x in [d.capacity() as u64, d.nodes.len() as u64, 0, d.passes] {
                uint(w, x)?
            }
            double(w, d.weight as f64)?;
            double(w, 0.)?;
            for &(mean, _) in &d.nodes {
                double(w, mean)?
            }
            for &(_, weight) in &d.nodes {
                double(w, weight as f64)?
            }
        }
        Sketch::Cuckoo(c) => {
            w.write_all(&CF.to_be_bytes())?;
            for value in [
                c.filters.len() as u64,
                c.buckets as u64,
                c.items,
                c.deletes,
                c.bucket_size as u64,
                c.iterations as u64,
                c.expansion as u64,
            ] {
                uint(w, value)?
            }
            for filter in &c.filters {
                uint(w, (filter.len() / c.bucket_size) as u64)?;
                bytes(w, &filter.iter().copied().collect::<Vec<_>>())?;
            }
        }
        Sketch::TopK(c) => {
            w.write_all(&TOPK.to_be_bytes())?;
            for value in [c.heap.len(), c.width, c.depth] {
                uint(w, value as u64)?
            }
            double(w, c.decay)?;
            let mut cells = Vec::with_capacity(c.cells.len() * 8);
            for &(fp, count) in &c.cells {
                cells.extend(fp.to_le_bytes());
                cells.extend(count.to_le_bytes());
            }
            bytes(w, &cells)?;
            let mut heap = Vec::with_capacity(c.heap.len() * 24);
            for entry in &c.heap {
                heap.extend(entry.fp.to_le_bytes());
                heap.extend((entry.value.as_ref().map_or(0, Bytes::len) as u32).to_le_bytes());
                heap.extend([0u8; 8]);
                heap.extend(entry.count.to_le_bytes());
                heap.extend([0u8; 4]);
            }
            bytes(w, &heap)?;
            for entry in &c.heap {
                let mut item = entry.value.as_deref().unwrap_or_default().to_vec();
                item.push(0);
                bytes(w, &item)?;
            }
        }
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
    if id == DIGEST {
        let compression = f(r)?;
        let mut d = Digest::new(compression as usize).map_err(invalid)?;
        if compression != d.compression as f64 {
            return Err(invalid("invalid t-digest compression"));
        }
        d.min = f(r)?;
        d.max = f(r)?;
        let cap = u(r)?;
        let n = u(r)?;
        let pending = u(r)?;
        d.passes = u(r)?;
        let weight = f(r)?;
        let buffered = f(r)?;
        if !d.min.is_finite()
            || !d.max.is_finite()
            || cap != d.capacity() as u64
            || n > cap
            || pending != 0
            || buffered != 0.
            || !weight.is_finite()
            || weight < 0.
            || weight >= i64::MAX as f64
            || weight.fract() != 0.
            || d.passes > i64::MAX as u64
        {
            return Err(invalid("invalid t-digest header"));
        }
        d.weight = weight as u64;
        d.merged_weight = d.weight;
        d.merged = n as usize;
        r.charge(d.merged * 16)?;
        for _ in 0..n {
            let x = f(r)?;
            if !x.is_finite()
                || x < d.min
                || x > d.max
                || d.nodes.back().is_some_and(|(last, _)| *last > x)
            {
                return Err(invalid("invalid t-digest centroid"));
            }
            d.nodes.push_back((x, 0))
        }
        let mut counted = 0u64;
        for (_, count) in &mut d.nodes {
            let x = f(r)?;
            if !x.is_finite() || x < 1. || x > weight || x.fract() != 0. {
                return Err(invalid("invalid t-digest weight"));
            }
            *count = x as u64;
            counted = counted
                .checked_add(*count)
                .ok_or_else(|| invalid("invalid t-digest total"))?;
        }
        if counted != d.weight {
            return Err(invalid("inconsistent t-digest weights"));
        }
        ty(r, 0)?;
        return Ok(Object::Sketch(Box::new(Sketch::Digest(d))));
    }
    if id == CF {
        let n = u(r)? as usize;
        let buckets = u(r)? as usize;
        let items = u(r)?;
        let deletes = u(r)?;
        let size = u(r)? as usize;
        let iterations = u(r)? as usize;
        let expansion = u(r)? as usize;
        let mut c = Cuckoo::blank(items, buckets, deletes, n, size, iterations, expansion)
            .map_err(invalid)?;
        for filter in &mut c.filters {
            if u(r)? as usize != filter.len() / size {
                return Err(invalid("invalid cuckoo bucket count"));
            }
            let raw = b(r)?;
            if raw.len() != filter.len() {
                return Err(invalid("invalid cuckoo filter size"));
            }
            r.charge(raw.len())?;
            *filter = raw.iter().copied().collect();
        }
        ty(r, 0)?;
        return Ok(Object::Sketch(Box::new(Sketch::Cuckoo(c))));
    }
    if id == TOPK {
        let k = u(r)? as usize;
        let width = u(r)? as usize;
        let depth = u(r)? as usize;
        let decay = f(r)?;
        let mut c = TopK::new(k, width, depth, decay).map_err(invalid)?;
        let data = b(r)?;
        let word = |d: &[u8]| u32::from_le_bytes(d[..4].try_into().unwrap());
        if data.len() != c.cells.len() * 8 {
            return Err(invalid("invalid top-k cells"));
        }
        r.charge(data.len())?;
        c.cells = data
            .chunks_exact(8)
            .map(|v| (word(v), word(&v[4..])))
            .collect();
        let heap = b(r)?;
        if heap.len() != k * 24 {
            return Err(invalid("invalid top-k heap"));
        }
        r.charge(heap.len())?;
        for (entry, row) in c.heap.iter_mut().zip(heap.chunks_exact(24)) {
            let fp = word(row);
            let count = word(&row[16..]);
            let raw = b(r)?;
            if raw.last() != Some(&0) || raw.len() - 1 != word(&row[4..]) as usize {
                return Err(invalid("invalid top-k item"));
            }
            let value = (raw.len() > 1 || count != 0).then(|| raw.slice(..raw.len() - 1));
            *entry = Entry { fp, value, count };
        }
        ty(r, 0)?;
        return Ok(Object::Sketch(Box::new(Sketch::TopK(c))));
    }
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
