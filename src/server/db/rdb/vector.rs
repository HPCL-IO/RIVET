use super::module::*;
use super::*;
use crate::server::db::vector::{
    VectorSet, allocate_id,
    graph::{Embedding, Node, Quant},
};
use std::collections::HashSet;
use std::sync::Arc;
pub(super) const TYPE: u64 = 0xbde72da2bb1eb400;
pub(super) fn encode(w: &mut impl Write, set: &VectorSet) -> io::Result<()> {
    w.write_all(&[129])?;
    w.write_all(&TYPE.to_be_bytes())?;
    let attrs = set.nodes.values().any(|n| n.attributes.is_some());
    let quant = match set.quant {
        Quant::Float => 0,
        Quant::Byte => 1,
        Quant::Binary => 2,
    };
    uint(w, set.dim as u64)?;
    uint(w, set.names.len() as u64)?;
    uint(w, (set.m as u64) << 8 | quant)?;
    uint(
        w,
        u64::from(set.projection.is_some()) | (u64::from(attrs) * 2),
    )?;
    if let Some(matrix) = &set.projection {
        uint(w, set.input as u64)?;
        bytes(
            w,
            &matrix
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )?
    }
    for (name, id) in &set.names {
        let node = &set.nodes[id];
        bytes(w, name)?;
        if attrs {
            bytes(w, node.attributes.as_deref().unwrap_or_default())?
        }
        bytes(w, &node.embedding.raw)?;
        uint(
            w,
            (3 + node.layers.iter().map(|l| 3 + l.len()).sum::<usize>()) as u64,
        )?;
        uint(w, *id)?;
        uint(w, (1 << 24) | (node.layers.len() - 1) as u64)?;
        for (i, links) in node.layers.iter().enumerate() {
            uint(w, links.len() as u64)?;
            let limit = if i == 0 { set.m * 2 } else { set.m };
            uint(w, limit.max(links.len()) as u64)?;
            for id in links {
                uint(w, *id)?
            }
            let (worst, dist) = links
                .iter()
                .enumerate()
                .map(|(i, id)| (i, set.distance(&node.embedding, *id)))
                .max_by(|a, b| a.1.total_cmp(&b.1))
                .unwrap_or((0, 0.));
            uint(w, (u64::from(dist.to_bits()) << 32) | worst as u64)?;
        }
        uint(
            w,
            (u64::from(node.embedding.range.to_bits()) << 32)
                | u64::from(node.embedding.norm.to_bits()),
        )?
    }
    w.write_all(&[0])
}
pub(super) fn decode(r: &mut Reader<impl Read>) -> io::Result<Object> {
    let dim = usize::try_from(u(r)?).map_err(invalid)?;
    let count = usize::try_from(u(r)?).map_err(invalid)?;
    let config = u(r)?;
    let quant = match config & 255 {
        0 => Quant::Float,
        1 => Quant::Byte,
        2 => Quant::Binary,
        _ => return Err(invalid("invalid vector quantization")),
    };
    let m = match config >> 8 {
        0 => 16,
        m => usize::try_from(m).map_err(invalid)?,
    };
    let mut set = VectorSet::new(dim, None, quant, m, allocate_id()).map_err(invalid)?;
    let flags = u(r)?;
    if flags > 3 {
        return Err(invalid("unsupported vector set flags"));
    }
    if flags & 1 != 0 {
        let input = u(r)? as usize;
        if input < dim || input > 65536 || input * dim > 16 * 1024 * 1024 {
            return Err(invalid("invalid vector projection"));
        }
        let raw = b(r)?;
        if raw.len() != input * dim * 4 {
            return Err(invalid("invalid vector projection size"));
        }
        r.charge(raw.len())?;
        let matrix: Vec<_> = raw
            .chunks_exact(4)
            .map(|v| f32::from_le_bytes(v.try_into().unwrap()))
            .collect();
        if matrix.iter().any(|v| !v.is_finite()) {
            return Err(invalid("invalid vector projection coefficient"));
        }
        set.input = input;
        set.projection = Some(Arc::new(matrix))
    }
    r.charge(
        count
            .checked_mul(128)
            .ok_or_else(|| invalid("invalid vector set size"))?,
    )?;
    for _ in 0..count {
        let name = b(r)?;
        let attr = if flags & 2 != 0 {
            Some(b(r)?).filter(|b| !b.is_empty())
        } else {
            None
        };
        let raw = b(r)?;
        if raw.len() != quant.size(dim)
            || quant == Quant::Float
                && raw
                    .chunks_exact(4)
                    .any(|v| !f32::from_le_bytes(v.try_into().unwrap()).is_finite())
        {
            return Err(invalid("invalid vector representation"));
        }
        let params = u(r)? as usize;
        if !(5..=300_000).contains(&params) {
            return Err(invalid("invalid HNSW node size"));
        }
        let id = u(r)?;
        let tag = u(r)?;
        let level = (tag & 255) as usize;
        let version = tag >> 24;
        if level > 15 || version > 1 {
            return Err(invalid("unsupported HNSW node layer"));
        }
        let mut layers = Vec::with_capacity(level + 1);
        let mut used = 3;
        for _ in 0..=level {
            let n = u(r)? as usize;
            let cap = u(r)? as usize;
            if n > cap || cap > 16384 || n >= count || n + used + 2 + version as usize > params {
                return Err(invalid("invalid HNSW links"));
            }
            r.charge(n * 8)?;
            let mut links = Vec::with_capacity(n);
            let mut seen = HashSet::with_capacity(n);
            for _ in 0..n {
                let link = u(r)?;
                if link == id || !seen.insert(link) {
                    return Err(invalid("invalid HNSW neighbor"));
                }
                links.push(link)
            }
            if version > 0 {
                u(r)?;
            }
            used += 2 + n + version as usize;
            layers.push(links)
        }
        if used != params {
            return Err(invalid("invalid HNSW node parameter count"));
        }
        let bits = u(r)?;
        let norm = f32::from_bits(bits as u32);
        let range = if quant == Quant::Byte {
            f32::from_bits((bits >> 32) as u32)
        } else {
            0.
        };
        if !norm.is_finite() || norm < 0. || !range.is_finite() || range < 0. {
            return Err(invalid("invalid vector norm"));
        }
        if set
            .entry
            .is_none_or(|k| set.nodes[&k].layers.len() < layers.len())
        {
            set.entry = Some(id)
        }
        set.last = set.last.max(id);
        if set.names.insert(name.clone(), id).is_some()
            || set
                .nodes
                .insert(
                    id,
                    Node {
                        name,
                        attributes: attr,
                        embedding: Embedding { norm, range, raw },
                        layers,
                    },
                )
                .is_some()
        {
            return Err(invalid("duplicate vector member"));
        }
    }
    for node in set.nodes.values() {
        for (level, links) in node.layers.iter().enumerate() {
            if links
                .iter()
                .any(|link| set.nodes.get(link).is_none_or(|n| n.layers.len() <= level))
            {
                return Err(invalid("missing HNSW neighbor"));
            }
        }
    }
    ty(r, 0)?;
    Ok(Object::Vector(Box::new(set)))
}
