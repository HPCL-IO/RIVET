use super::{Bytes, ElementChange, ElementLog, Names};
use crate::server::db::list::Stored;
use std::{ops::Range, sync::Arc};

#[derive(Clone, Default)]
pub(super) struct Revisions(Arc<Vec<(usize, u64)>>);

impl Revisions {
    pub(super) fn uniform(len: usize, revision: u64) -> Self {
        Self(Arc::new(vec![(len, revision)]))
    }
    pub(super) fn get(&self, index: usize) -> Option<u64> {
        let i = self.0.partition_point(|(end, _)| *end <= index);
        self.0.get(i).map(|(_, revision)| *revision)
    }
    pub(super) fn entries(&self) -> impl Iterator<Item = (Bytes, u64)> + '_ {
        let mut start = 0;
        self.0.iter().flat_map(move |&(end, revision)| {
            let range = start..end;
            start = end;
            range.map(move |i| (Bytes::from(i.to_string()), revision))
        })
    }
    fn changed(mut self, changes: &[Range<usize>], len: usize, revision: u64) -> Self {
        let old_len = self.0.last().map_or(0, |(end, _)| *end);
        if let [tail] = changes
            && tail.start == old_len
            && tail.end == len
        {
            Arc::make_mut(&mut self.0).push((len, revision));
            return self;
        }
        if let [tail] = changes
            && tail.start == len
            && tail.end == old_len
        {
            let runs = Arc::make_mut(&mut self.0);
            let keep = runs.partition_point(|(end, _)| *end < len);
            runs.truncate(keep + 1);
            runs[keep].0 = len;
            return self;
        }
        let mut runs = Vec::new();
        let mut cursor = 0;
        let mut previous = self.0.iter().copied().peekable();
        let mut append = |end, revision| {
            if let Some((last, rev)) = runs.last_mut()
                && *rev == revision
            {
                *last = end
            } else {
                runs.push((end, revision))
            }
        };
        for changed in changes.iter().cloned().chain(std::iter::once(len..len)) {
            let unchanged_end = changed.start.min(len);
            while cursor < unchanged_end {
                while previous.peek().is_some_and(|(end, _)| *end <= cursor) {
                    previous.next();
                }
                let &(end, rev) = previous.peek().expect("existing list revision");
                cursor = end.min(unchanged_end);
                append(cursor, rev);
            }
            let end = changed.end.min(len);
            if end > cursor {
                append(end, revision);
                cursor = end;
            }
        }
        Self(Arc::new(runs))
    }
}

fn changed_positions(before: Option<&Stored>, after: Option<&Stored>) -> Vec<Range<usize>> {
    let mut ranges: Vec<Range<usize>> = Vec::new();
    let mut push = |range: Range<usize>| {
        if let Some(last) = ranges.last_mut()
            && last.end == range.start
        {
            last.end = range.end
        } else {
            ranges.push(range)
        }
    };
    if let (Some(old), Some(new)) = (before, after) {
        for (i, (a, b)) in old.iter().zip(new.iter()).enumerate() {
            if !a.same(b) {
                push(i..i + 1);
            }
        }
    }
    let a = before.map_or(0, |v| v.len());
    let b = after.map_or(0, |v| v.len());
    if a != b {
        push(a.min(b)..a.max(b))
    }
    ranges
}

impl ElementLog {
    pub(super) fn record_list(
        &mut self,
        key: &Bytes,
        before: Option<&Stored>,
        after: Option<&Stored>,
        revision: u64,
    ) {
        let changes = changed_positions(before, after);
        if changes.is_empty() && before.is_some() == after.is_some() {
            return;
        }
        let len = after.map_or(0, |v| v.len());
        if len == 0 {
            self.lists.remove(key);
        } else {
            let previous = self.lists.remove(key).unwrap_or_default();
            self.lists
                .insert(key.clone(), previous.changed(&changes, len, revision));
        }
        self.changes.push_back(ElementChange {
            key: key.clone(),
            revision,
            kind: if after.is_some() { "list" } else { "none" },
            names: Names::List(Arc::new(changes)),
        });
    }
}
