use super::*;
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet};

#[derive(Copy, Clone, Serialize, Deserialize, PartialEq)]
pub(in crate::server::db) enum Quant {
    Float,
    Byte,
    Binary,
}
impl Quant {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Float => "f32",
            Self::Byte => "int8",
            Self::Binary => "bin",
        }
    }
    pub(in crate::server::db) fn size(self, dim: usize) -> usize {
        match self {
            Self::Float => dim * 4,
            Self::Byte => dim,
            Self::Binary => dim.div_ceil(64) * 8,
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server::db) struct Embedding {
    pub raw: Bytes,
    pub norm: f32,
    pub range: f32,
}
impl Embedding {
    fn pack(mut input: Vec<f32>, mode: Quant) -> Result<Self> {
        let mut groups = input.chunks_exact(4);
        let mut squares = 0.;
        for v in &mut groups {
            squares += v[0] * v[0] + v[1] * v[1] + v[2] * v[2] + v[3] * v[3]
        }
        for &v in groups.remainder() {
            squares += v * v
        }
        let norm = if squares == 0. { 1. } else { squares.sqrt() };
        if !norm.is_finite() {
            return Err(SYNTAX);
        }
        if norm > 0. {
            for x in &mut input {
                *x /= norm
            }
        }
        let mut range = 0.;
        let raw: Vec<u8> = match mode {
            Quant::Float => input.iter().flat_map(|x| x.to_le_bytes()).collect(),
            Quant::Byte => {
                range = input.iter().map(|v| v.abs()).fold(0., f32::max);
                let scale = if range > 0. { 127. / range } else { 0. };
                input
                    .iter()
                    .map(|x| (x * scale).round() as i8 as u8)
                    .collect()
            }
            Quant::Binary => {
                let mut raw = vec![0; mode.size(input.len())];
                for (i, x) in input.iter().enumerate() {
                    if *x > 0. {
                        raw[i / 8] |= 1 << (i % 8)
                    }
                }
                raw
            }
        };
        Ok(Self {
            raw: raw.into(),
            norm,
            range,
        })
    }
    pub(super) fn unpack(&self, mode: Quant, dim: usize) -> Vec<f32> {
        match mode {
            Quant::Float => self
                .raw
                .chunks_exact(4)
                .map(|x| f32::from_le_bytes(x.try_into().unwrap()) * self.norm)
                .collect(),
            Quant::Byte => self
                .raw
                .iter()
                .map(|&x| (x as i8 as f32 * self.range / 127.) * self.norm)
                .collect(),
            Quant::Binary => (0..dim)
                .map(|i| {
                    if self.raw[i / 8] & (1 << (i % 8)) != 0 {
                        1.
                    } else {
                        -1.
                    }
                })
                .collect(),
        }
    }
    pub(super) fn distance(&self, other: &Self, mode: Quant, dim: usize) -> f32 {
        let dot = match mode {
            Quant::Float => self
                .raw
                .chunks_exact(4)
                .zip(other.raw.chunks_exact(4))
                .map(|(a, b)| {
                    f32::from_le_bytes(a.try_into().unwrap())
                        * f32::from_le_bytes(b.try_into().unwrap())
                })
                .sum(),
            Quant::Byte => {
                let d = self
                    .raw
                    .iter()
                    .zip(&other.raw)
                    .map(|(&a, &b)| i64::from(a as i8) * i64::from(b as i8))
                    .sum::<i64>();
                d as f32 * ((self.range / 127.) * (other.range / 127.))
            }
            Quant::Binary => {
                return self
                    .raw
                    .iter()
                    .zip(&other.raw)
                    .map(|(&a, &b)| (a ^ b).count_ones())
                    .sum::<u32>() as f32
                    * 2.
                    / dim as f32;
            }
        };
        (1. - dot).clamp(0., 2.)
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server::db) struct Node {
    pub name: Bytes,
    pub embedding: Embedding,
    pub attributes: Option<Bytes>,
    pub layers: Vec<Vec<u64>>,
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct VectorSet {
    pub dim: usize,
    pub(in crate::server::db) quant: Quant,
    pub m: usize,
    pub projection: Option<Arc<Vec<f32>>>,
    pub input: usize,
    pub uid: u64,
    pub last: u64,
    pub entry: Option<u64>,
    pub names: imbl::OrdMap<Bytes, u64>,
    pub(in crate::server::db) nodes: imbl::HashMap<u64, Node>,
}
#[derive(Clone, Copy, PartialEq)]
struct Neighbor(f32, u64);
impl Eq for Neighbor {}
impl Ord for Neighbor {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .total_cmp(&other.0)
            .then_with(|| self.1.cmp(&other.1))
    }
}
impl PartialOrd for Neighbor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl VectorSet {
    pub(in crate::server::db) fn new(
        input: usize,
        reduce: Option<usize>,
        quant: Quant,
        m: usize,
        uid: u64,
    ) -> Result<Self> {
        let dim = reduce.unwrap_or(input);
        if !(1..=65_536).contains(&input) || dim == 0 || dim > input || !(4..=4096).contains(&m) {
            return Err(SYNTAX);
        }
        let projection = if reduce.is_some() {
            if input * dim > 16 * 1024 * 1024 {
                return Err(SYNTAX);
            }
            let scale = 1. / (input as f32).sqrt();
            Some(Arc::new(
                (0..dim)
                    .flat_map(|i| {
                        (0..input).map(move |j| {
                            if (i & j).count_ones().is_multiple_of(2) {
                                scale
                            } else {
                                -scale
                            }
                        })
                    })
                    .collect(),
            ))
        } else {
            None
        };
        Ok(Self {
            dim,
            quant,
            m,
            input,
            projection,
            uid,
            last: 0,
            entry: None,
            names: imbl::OrdMap::new(),
            nodes: imbl::HashMap::new(),
        })
    }
    pub(super) fn prepare(&self, input: Vec<f32>) -> Result<Embedding> {
        if input.len() != self.input {
            return Err("ERR vector dimension mismatch");
        }
        let projected = if let Some(matrix) = &self.projection {
            matrix
                .chunks_exact(self.input)
                .map(|row| row.iter().zip(&input).map(|(a, b)| a * b).sum())
                .collect()
        } else {
            input
        };
        Embedding::pack(projected, self.quant)
    }
    pub(super) fn prepare_member(&self, node: &Node) -> Result<Embedding> {
        Embedding::pack(node.embedding.unpack(self.quant, self.dim), self.quant)
    }
    pub(in crate::server::db) fn distance(&self, v: &Embedding, id: u64) -> f32 {
        v.distance(&self.nodes[&id].embedding, self.quant, self.dim)
    }
    fn layer(&self, v: &Embedding, entry: u64, level: usize, ef: usize) -> Vec<Neighbor> {
        let first = Neighbor(self.distance(v, entry), entry);
        let mut best = BinaryHeap::from([first]);
        let mut open = BinaryHeap::from([Reverse(first)]);
        let mut seen = HashSet::from([entry]);
        while let Some(Reverse(candidate)) = open.pop() {
            if best.len() == ef && candidate > *best.peek().unwrap() {
                break;
            }
            for &id in &self.nodes[&candidate.1].layers[level] {
                if !seen.insert(id) {
                    continue;
                }
                let next = Neighbor(self.distance(v, id), id);
                if best.len() < ef || next < *best.peek().unwrap() {
                    open.push(Reverse(next));
                    best.push(next);
                    if best.len() > ef {
                        best.pop();
                    }
                }
            }
        }
        best.into_sorted_vec()
    }
    pub(super) fn nearest(&self, v: &Embedding, ef: usize, exact: bool) -> Vec<(f32, u64)> {
        let Some(mut entry) = self.entry else {
            return vec![];
        };
        let ranked = if exact || ef >= self.nodes.len() {
            let mut all: Vec<_> = self
                .nodes
                .keys()
                .map(|&id| Neighbor(self.distance(v, id), id))
                .collect();
            all.sort_unstable();
            all
        } else {
            for level in (1..self.nodes[&entry].layers.len()).rev() {
                entry = self.layer(v, entry, level, 1)[0].1
            }
            self.layer(v, entry, 0, ef.max(1))
        };
        ranked.into_iter().map(|x| (x.0, x.1)).collect()
    }
    fn prune(&mut self, id: u64, level: usize) {
        let limit = if level == 0 { self.m * 2 } else { self.m };
        let node = &self.nodes[&id];
        if node.layers[level].len() <= limit {
            return;
        }
        let mut links = node.layers[level].clone();
        links.sort_unstable_by(|a, b| {
            self.distance(&node.embedding, *a)
                .total_cmp(&self.distance(&node.embedding, *b))
                .then(a.cmp(b))
        });
        links.truncate(limit);
        self.nodes.get_mut(&id).unwrap().layers[level] = links
    }
    pub(super) fn remove_node(&mut self, name: &Bytes) -> Option<Node> {
        let id = self.names.remove(name)?;
        let removed = self.nodes.remove(&id)?;
        let affected: Vec<_> = self
            .nodes
            .iter()
            .filter_map(|(&n, x)| x.layers.iter().any(|l| l.contains(&id)).then_some(n))
            .collect();
        for n in affected {
            for level in 0..self.nodes[&n].layers.len().min(removed.layers.len()) {
                let edges = &mut self.nodes.get_mut(&n).unwrap().layers[level];
                if !edges.contains(&id) {
                    continue;
                }
                edges.retain(|p| *p != id);
                for &p in &removed.layers[level] {
                    if p != n && !edges.contains(&p) {
                        edges.push(p)
                    }
                }
                self.prune(n, level);
            }
        }
        if self.entry == Some(id) {
            self.entry = self
                .nodes
                .iter()
                .max_by_key(|(id, n)| (n.layers.len(), Reverse(**id)))
                .map(|(&id, _)| id)
        }
        Some(removed)
    }
    pub(super) fn insert(
        &mut self,
        name: Bytes,
        v: Embedding,
        attrs: Option<Bytes>,
        ef: usize,
    ) -> Result<bool> {
        let old = self.remove_node(&name);
        self.last = self.last.checked_add(1).ok_or(SYNTAX)?;
        let id = self.last;
        let level =
            (super::super::hll::hash(&id.to_le_bytes(), 0).trailing_zeros() / 2).min(15) as usize;
        let mut layers = vec![vec![]; level + 1];
        let mut promote = self.entry.is_none();
        if let Some(mut entry) = self.entry {
            let top = self.nodes[&entry].layers.len() - 1;
            promote = level > top;
            for i in (level + 1..=top).rev() {
                entry = self.layer(&v, entry, i, 1)[0].1
            }
            for i in (0..=level.min(top)).rev() {
                let near = self.layer(&v, entry, i, ef.max(self.m));
                entry = near[0].1;
                layers[i] = near.into_iter().take(self.m).map(|x| x.1).collect();
            }
        }
        self.names.insert(name.clone(), id);
        self.nodes.insert(
            id,
            Node {
                name,
                embedding: v,
                attributes: attrs.or_else(|| old.as_ref().and_then(|n| n.attributes.clone())),
                layers: layers.clone(),
            },
        );
        for (i, links) in layers.iter().enumerate() {
            for &n in links {
                self.nodes.get_mut(&n).unwrap().layers[i].push(id);
                self.prune(n, i)
            }
        }
        if promote {
            self.entry = Some(id)
        }
        Ok(old.is_none())
    }
}
