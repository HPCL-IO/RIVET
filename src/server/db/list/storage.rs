use super::Blob;
use crate::server::db::listpack::Builder;
use bytes::Bytes;
use imbl::Vector;
use serde::{Deserialize, Serialize};
use std::ops::{Deref, DerefMut, Range};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::server) struct Limits {
    pub fill: i32,
    pub depth: u32,
    pub plain: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            fill: -2,
            depth: 0,
            plain: 0,
        }
    }
}

impl Limits {
    fn capacity(self) -> (usize, usize) {
        if self.fill < 0 {
            (usize::MAX, 4096 << (-self.fill.max(-5) - 1))
        } else {
            (self.fill.max(1) as usize, 8192)
        }
    }
}

// Each packed node has a single listpack allocation. The persistent vector indexes
// its payload slices, so end updates can retain old nodes and reads need no parser.
// Snapshots and journal records continue to use the logical sequence of values.
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub(in crate::server) struct Stored {
    items: Vector<Blob>,
    #[serde(skip)]
    quick: bool,
    #[serde(skip)]
    replacing_full_pack: bool,
    #[serde(skip)]
    limits: Limits,
}

impl From<Vector<Blob>> for Stored {
    fn from(items: Vector<Blob>) -> Self {
        Self {
            items,
            quick: false,
            replacing_full_pack: false,
            limits: Limits::default(),
        }
    }
}
impl Deref for Stored {
    type Target = Vector<Blob>;
    fn deref(&self) -> &Self::Target {
        &self.items
    }
}
impl DerefMut for Stored {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.items
    }
}

fn size(len: usize) -> usize {
    let encoded = len
        + if len < 64 {
            1
        } else if len < 4096 {
            2
        } else {
            5
        };
    encoded
        + if encoded < 128 {
            1
        } else if encoded < 16383 {
            2
        } else {
            3
        }
}

impl Stored {
    pub(super) fn replacement(
        items: Vector<Blob>,
        old: &Self,
        added: usize,
        limits: Limits,
    ) -> Self {
        let (count, bytes) = limits.capacity();
        let mut list = Self::from(items);
        list.replacing_full_pack = !old.quick
            && (old.len() >= count
                || old.iter().fold(7usize.saturating_add(added), |total, v| {
                    total.saturating_add(size(v.len()))
                }) > bytes);
        list
    }

    pub(in crate::server) fn encoding(&self) -> &'static str {
        if self.quick { "quicklist" } else { "listpack" }
    }
    pub(in crate::server) fn quicklist_limits(&self) -> Option<(i32, bool)> {
        self.quick
            .then_some((self.limits.fill, self.limits.depth != 0))
    }
    fn pack(&mut self, range: Range<usize>) {
        let mut builder = Builder::new();
        let mut offsets = Vec::with_capacity(range.len());
        for i in range.clone() {
            self.items[i].expand();
            let Blob::Heap(bytes) = &self.items[i] else {
                return;
            };
            offsets.push(builder.string_range(bytes).expect("bounded listpack entry"));
        }
        let packed = Bytes::from(builder.finish().expect("bounded listpack"));
        for (i, offset) in range.zip(offsets) {
            self.items[i] = Blob::Heap(packed.slice(offset));
        }
    }
    pub(in crate::server) fn prepare(&mut self, limits: Limits, old: Option<&Self>) {
        self.limits = limits;
        let (count, bytes) = limits.capacity();
        let was_quick =
            std::mem::take(&mut self.replacing_full_pack) || old.is_some_and(|list| list.quick);
        let shrink = if was_quick { 2 } else { 1 };
        let mut used = 7;
        self.quick = self.len() > count / shrink
            || self.iter().any(|item| {
                used += size(item.len());
                used > bytes / shrink || matches!(item, Blob::Disk(_))
            });
        if !self.quick {
            self.pack(0..self.len());
            return;
        }
        // An existing uncompressed vector already shares all unchanged nodes.
        // Do not rescan an unbounded list on each push or pop.
        if limits.depth == 0 && old.is_some_and(|list| list.quick && list.limits == limits) {
            return;
        }
        let mut nodes = Vec::new();
        let mut start = 0;
        let mut used = 7;
        for (i, item) in self.iter().enumerate() {
            let n = size(item.len());
            let plain = matches!(item, Blob::Disk(_))
                || n + 7 > bytes
                || limits.plain > 0 && item.len() >= limits.plain as usize;
            if i > start && (plain || i - start >= count || used + n > bytes) {
                nodes.push((start..i, false));
                start = i;
                used = 7;
            }
            if plain {
                nodes.push((i..i + 1, true));
                start = i + 1;
            } else {
                used += n;
            }
        }
        if start < self.len() {
            nodes.push((start..self.len(), false));
        }
        let depth = limits.depth as usize;
        let last = nodes.len().saturating_sub(depth);
        for (n, (range, plain)) in nodes.into_iter().enumerate() {
            if depth > 0 && n >= depth && n < last {
                for i in range {
                    self.items[i].compress();
                }
            } else if plain {
                self.items[range.start].expand();
            } else {
                self.pack(range);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nodes_and_logical_snapshot() {
        let items: Vector<Blob> = (0..7).map(|b| Blob::Heap(vec![b; 8193].into())).collect();
        let mut list = Stored::from(items.clone());
        list.prepare(
            Limits {
                fill: 1,
                depth: 2,
                plain: 0,
            },
            None,
        );
        assert_eq!(list.encoding(), "quicklist");
        for (i, v) in list.iter().enumerate() {
            assert_eq!(matches!(v, Blob::Runs(_)), (2..5).contains(&i));
            assert!(items[i].same(v));
        }
        assert_eq!(
            bincode::serialize(&items).unwrap(),
            bincode::serialize(&list).unwrap()
        );
        let old = list.clone();
        list.prepare(Limits::default(), Some(&old));
        assert!(list.iter().all(|v| matches!(v, Blob::Heap(_))));
    }
    #[test]
    fn compact_values_share_a_listpack_until_the_threshold_is_crossed() {
        let mut list = Stored::from(Vector::from(vec![
            Blob::from(Bytes::from_static(b"one")),
            Blob::from(Bytes::from_static(b"two")),
        ]));
        list.prepare(Limits::default(), None);
        let a = list[0].read().unwrap();
        let b = list[1].read().unwrap();
        assert_eq!(a.as_ptr().wrapping_add(5), b.as_ptr());
        assert_eq!(list.encoding(), "listpack");
        list.prepare(
            Limits {
                fill: 0,
                ..Limits::default()
            },
            None,
        );
        assert_eq!(list.encoding(), "quicklist");
    }
}
