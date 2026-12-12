use super::countmin::hash;
use super::*;

#[derive(Clone, Default, Serialize, Deserialize)]
pub(in crate::server::db) struct Entry {
    pub fp: u32,
    pub value: Option<Bytes>,
    pub count: u32,
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct TopK {
    pub width: usize,
    pub depth: usize,
    pub decay: f64,
    pub(in crate::server::db) heap: Vector<Entry>,
    pub cells: Vector<(u32, u32)>,
    pub seed: u64,
}
impl TopK {
    pub(in crate::server::db) fn new(
        k: usize,
        width: usize,
        depth: usize,
        decay: f64,
    ) -> Result<Self> {
        let n = width.checked_mul(depth).ok_or(SYNTAX)?;
        if k == 0
            || n == 0
            || k > LIMIT / 48
            || n > (LIMIT - k * 48) / 8
            || !(decay > 0.0 && decay <= 1.0)
        {
            return Err(SYNTAX);
        }
        Ok(Self {
            width,
            depth,
            decay,
            heap: std::iter::repeat_n(Entry::default(), k).collect(),
            cells: std::iter::repeat_n((0, 0), n).collect(),
            seed: 0x9e3779b97f4a7c15,
        })
    }
    fn chance(seed: &mut u64) -> f64 {
        let mut x = *seed;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        *seed = x;
        ((x.wrapping_mul(0x2545f4914f6cdd1d) >> 11) as f64) / 9_007_199_254_740_992.0
    }
    fn pos(&self, item: &Bytes) -> Option<usize> {
        let fp = hash(item, 1919);
        self.heap
            .iter()
            .rposition(|e| e.fp == fp && e.value.as_ref() == Some(item))
    }
    fn estimate(&self, item: &Bytes) -> u32 {
        let fp = hash(item, 1919);
        let min = if self.pos(item).is_some() {
            self.heap[0].count
        } else {
            0
        };
        (0..self.depth)
            .filter_map(|r| {
                let (id, n) =
                    self.cells[r * self.width + hash(item, r as u32) as usize % self.width];
                (id == fp && n >= min).then_some(n)
            })
            .max()
            .unwrap_or(0)
    }
    fn down(&mut self, mut i: usize) {
        let mut first = true;
        loop {
            let left = i * 2 + 1;
            if left >= self.heap.len() {
                break;
            }
            let right = left + 1;
            let child = if right < self.heap.len() && self.heap[right].count < self.heap[left].count
            {
                right
            } else {
                left
            };
            if self.heap[child].count > self.heap[i].count
                || !first && self.heap[child].count == self.heap[i].count
            {
                break;
            }
            self.heap.swap(i, child);
            i = child;
            first = false;
        }
    }
    fn add(&mut self, item: &Bytes, increment: u32) -> Option<Bytes> {
        let fp = hash(item, 1919);
        let mut max = 0;
        for r in 0..self.depth {
            let pos = r * self.width + hash(item, r as u32) as usize % self.width;
            let cell = &mut self.cells[pos];
            if cell.1 == 0 {
                *cell = (fp, increment);
                max = max.max(increment)
            } else if cell.0 == fp {
                cell.1 = cell.1.saturating_add(increment);
                max = max.max(cell.1)
            } else {
                let mut left = increment;
                while left > 0 {
                    let prob = self.decay.powf(f64::from(cell.1));
                    if prob == 0.0 {
                        break;
                    }
                    if prob == 1.0 {
                        let decrement = left.min(cell.1);
                        cell.1 -= decrement;
                        left -= decrement;
                        if cell.1 == 0 {
                            *cell = (fp, left + 1);
                            max = max.max(cell.1)
                        }
                        break;
                    }
                    let u = Self::chance(&mut self.seed);
                    let waiting = ((1.0 - u).ln() / (-prob).ln_1p()).floor() as u32;
                    if waiting >= left {
                        break;
                    }
                    left -= waiting;
                    cell.1 -= 1;
                    if cell.1 == 0 {
                        *cell = (fp, left);
                        max = max.max(left);
                        break;
                    }
                    left -= 1;
                }
            }
        }
        if max < self.heap[0].count {
            return None;
        }
        if let Some(i) = self.pos(item) {
            self.heap[i].count = max;
            self.down(i);
            return None;
        }
        let old = self.heap[0].value.take();
        self.heap[0] = Entry {
            fp,
            value: Some(item.clone()),
            count: max,
        };
        self.down(0);
        old
    }
    fn list(&self, counts: bool) -> Reply {
        let mut heap: Vec<_> = self
            .heap
            .iter()
            .filter(|e| e.value.is_some() && e.count > 0)
            .collect();
        heap.sort_by_key(|e| std::cmp::Reverse(e.count));
        let mut output = Vec::new();
        for e in heap {
            output.push(Reply::Bulk(e.value.clone().unwrap()));
            if counts {
                output.push(Reply::Int(e.count.into()))
            }
        }
        Reply::Array(output)
    }
    pub(super) fn info(&self) -> Reply {
        Reply::Map(vec![
            (Reply::text("k"), Reply::Int(self.heap.len() as i64)),
            (Reply::text("width"), Reply::Int(self.width as i64)),
            (Reply::text("depth"), Reply::Int(self.depth as i64)),
            (Reply::text("decay"), Reply::Double(self.decay)),
        ])
    }
}
impl Db {
    pub(in crate::server::db) fn topk_command(&mut self, op: Op, a: &[Bytes]) -> Result<Reply> {
        use Op::*;
        if !super::super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let key = &a[0];
        let put =
            |db: &mut Self, s: TopK| db.update(key, Object::Sketch(Box::new(Sketch::TopK(s))));
        if op == Topkreserve {
            if self.get(key).is_some() {
                return Err("ERR TopK: key already exists");
            }
            let (width, depth, decay) = match &a[2..] {
                [] => (8, 7, 0.9),
                [w, d, decay] => (
                    positive(w)?,
                    positive(d)?,
                    std::str::from_utf8(decay)
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .ok_or(SYNTAX)?,
                ),
                _ => return Err(ARITY),
            };
            put(self, TopK::new(positive(&a[1])?, width, depth, decay)?);
            return Ok(Reply::ok());
        }
        let s = match self.get(key) {
            Some(Object::Sketch(s)) => match &**s {
                Sketch::TopK(s) => s,
                _ => return Err(WRONG),
            },
            None => return Err(MISSING),
            _ => return Err(WRONG),
        };
        match op {
            Topkinfo => Ok(s.info()),
            Topklist => {
                let with = a.get(1);
                if with.is_some_and(|b| !eq(b, b"WITHCOUNT")) {
                    return Err(SYNTAX);
                }
                Ok(s.list(with.is_some()))
            }
            Topkquery | Topkcount => Ok(Reply::Array(
                a[1..]
                    .iter()
                    .map(|v| {
                        if op == Topkquery {
                            Reply::Bool(s.pos(v).is_some())
                        } else {
                            Reply::Int(s.estimate(v).into())
                        }
                    })
                    .collect(),
            )),
            Topkadd | Topkincrby => {
                let step = if op == Topkadd { 1 } else { 2 };
                if !(a.len() - 1).is_multiple_of(step) {
                    return Err(ARITY);
                }
                let mut s = s.clone();
                let mut out = Vec::new();
                for p in a[1..].chunks_exact(step) {
                    let n = if step == 1 {
                        1
                    } else if let Ok(n @ 0..=100000) = integer(&p[1]) {
                        n as u32
                    } else {
                        out.push(Reply::error("ERR TopK: invalid increment"));
                        continue;
                    };
                    out.push(s.add(&p[0], n).map_or(Reply::Null, Reply::Bulk));
                }
                put(self, s);
                Ok(Reply::Array(out))
            }
            _ => Err(ARITY),
        }
    }
}
