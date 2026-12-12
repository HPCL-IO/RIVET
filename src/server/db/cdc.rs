use super::{Db, Object, Reply, Result, glob, integer};
use bincode::Options;
use bytes::Bytes;
use imbl::Vector;
use serde::{Deserialize, Serialize};
use std::io::{self, Read, Write};

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct Source {
    epoch: Bytes,
    parents: Vec<(Bytes, u64)>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct Event {
    key: Bytes,
    value: Option<Object>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) struct Window {
    pub db: u8,
    end: u64,
    rows: Vec<Event>,
}

#[derive(Clone)]
pub(super) struct History {
    source: Source,
    end: u64,
    rows: Vector<Event>,
    passive: bool,
}

pub(in crate::server) fn write_windows(out: &mut impl Write, windows: &[Window]) -> io::Result<()> {
    out.write_all(&[windows.len() as u8])?;
    for w in windows {
        out.write_all(&[w.db])?;
        out.write_all(&w.end.to_be_bytes())?;
        out.write_all(&(w.rows.len() as u64).to_be_bytes())?;
        for row in &w.rows {
            crate::server::persist::codec()
                .serialize_into(&mut *out, row)
                .map_err(io::Error::other)?;
        }
    }
    Ok(())
}
pub(in crate::server) fn read_windows(
    input: &mut impl Read,
    keep: usize,
) -> io::Result<Vec<Window>> {
    let mut tag = [0];
    input.read_exact(&mut tag)?;
    let count = usize::from(tag[0]);
    if count > 16 {
        return Err(io::Error::other("invalid database history count"));
    }
    let mut seen = 0u32;
    let mut result = Vec::with_capacity(count);
    for _ in 0..count {
        input.read_exact(&mut tag)?;
        let db = tag[0];
        if db >= 16 || seen & (1 << db) != 0 {
            return Err(io::Error::other("duplicate or unknown database history"));
        }
        seen |= 1 << db;
        let mut number = [0; 8];
        input.read_exact(&mut number)?;
        let end = u64::from_be_bytes(number);
        input.read_exact(&mut number)?;
        let n = u64::from_be_bytes(number);
        if n > end {
            return Err(io::Error::other("invalid database history span"));
        }
        let skip = n.saturating_sub(keep as u64);
        let mut rows = Vec::new();
        for i in 0..n {
            let row = crate::server::persist::codec()
                .deserialize_from(&mut *input)
                .map_err(io::Error::other)?;
            if i >= skip {
                rows.push(row);
            }
        }
        result.push(Window { db, end, rows });
    }
    Ok(result)
}

impl Window {
    pub(in crate::server) fn can_apply(&self, db: &Db) -> bool {
        db.feed.as_ref().is_some_and(|h| self.end >= h.end)
    }
}

impl Source {
    pub(in crate::server) fn valid(&self) -> bool {
        let id =
            |b: &Bytes| !b.is_empty() && b.len() <= 96 && b.iter().all(|c| c.is_ascii_graphic());
        let mut used = std::collections::HashSet::from([&self.epoch]);
        id(&self.epoch)
            && self.parents.len() <= 32
            && self
                .parents
                .iter()
                .all(|(key, _)| id(key) && used.insert(key))
            && self.parents.windows(2).all(|pair| pair[0].1 <= pair[1].1)
    }
}

impl Db {
    pub(in crate::server) fn feed_source(&self) -> Source {
        self.feed.as_ref().map_or_else(
            || Source {
                epoch: self.epoch.clone(),
                parents: Vec::new(),
            },
            |h| h.source.clone(),
        )
    }
    pub(in crate::server) fn feed_position(&self) -> u64 {
        self.feed.as_ref().map_or(self.data.revision, |h| h.end)
    }
    pub(in crate::server) fn feed_cursor(&self) -> (Reply, Reply) {
        let epoch = self.feed.as_ref().map_or(&self.epoch, |h| &h.source.epoch);
        (
            Reply::Bulk(epoch.clone()),
            Reply::Int(self.feed_position() as i64),
        )
    }
    fn earliest(&self) -> u64 {
        self.feed.as_ref().map_or_else(
            || self.data.revision - self.data.events.len() as u64,
            |h| h.end - h.rows.len() as u64,
        )
    }
    fn visit(&self, from: u64, count: usize, mut f: impl FnMut(u64, &Bytes, Option<&Object>)) {
        let start = (from - self.earliest()) as usize;
        if let Some(h) = &self.feed {
            for (i, row) in h.rows.iter().skip(start).take(count).enumerate() {
                f(from + 1 + i as u64, &row.key, row.value.as_ref());
            }
        } else {
            for row in self.data.events.range(start..).take(count) {
                f(row.revision, &row.key, row.value.as_ref());
            }
        }
    }
    pub(in crate::server) fn public_window(&self, db: u8, seen: u64) -> Window {
        let end = self.feed_position();
        let from = seen.max(self.earliest()).max(self.private_floor).min(end);
        let mut rows = Vec::new();
        self.visit(from, usize::MAX, |_, k, v| {
            rows.push(Event {
                key: k.clone(),
                value: v.cloned(),
            })
        });
        Window { db, end, rows }
    }
    pub(in crate::server) fn set_source(&mut self, source: Source, reset: bool) {
        if reset || self.feed.is_none() {
            self.feed = Some(History {
                source,
                end: 0,
                rows: Vector::new(),
                passive: true,
            });
            self.private_floor = 0;
        } else if let Some(h) = &mut self.feed {
            h.source = source;
            h.passive = true;
        }
    }
    pub(in crate::server) fn apply_window(&mut self, window: &Window) -> io::Result<()> {
        let h = self
            .feed
            .as_mut()
            .ok_or_else(|| io::Error::other("missing database history"))?;
        let start = window
            .end
            .checked_sub(window.rows.len() as u64)
            .ok_or_else(|| io::Error::other("invalid CDC window"))?;
        if window.end < h.end {
            return Err(io::Error::other("database history moved backwards"));
        }
        if start > h.end {
            h.rows.clear();
        }
        let skip = h.end.saturating_sub(start) as usize;
        h.end = window.end;
        h.rows.extend(window.rows.iter().skip(skip).cloned());
        if h.rows.len() > self.data.capacity {
            h.rows = h.rows.split_off(h.rows.len() - self.data.capacity);
        }
        Ok(())
    }
    pub(in crate::server) fn promote_feed(&mut self, next: Bytes) {
        if let Some(h) = &mut self.feed {
            h.passive = false;
            if h.source.parents.len() == 32 {
                h.source.parents.remove(0);
            }
            h.source
                .parents
                .push((std::mem::replace(&mut h.source.epoch, next), h.end));
        }
    }
    pub(super) fn feed_update(&mut self, key: &Bytes, value: Option<&Object>) {
        if let Some(h) = &mut self.feed
            && !h.passive
        {
            h.end = h.end.checked_add(1).expect("database history exhausted");
            if h.rows.len() == self.data.capacity {
                h.rows.pop_front();
            }
            h.rows.push_back(Event {
                key: key.clone(),
                value: value.cloned(),
            });
        }
    }
    pub(super) fn change_page(&self, args: &[Bytes]) -> Result<Reply> {
        let id = &args[0];
        let seen = u64::try_from(integer(&args[1])?).map_err(|_| super::INTEGER)?;
        let limit = usize::try_from(integer(&args[2])?)
            .map_err(|_| super::INTEGER)?
            .min(4096);
        let oldest = self.earliest();
        let head = self.feed_position();
        if seen < oldest || seen > head {
            return Ok(Reply::Error(format!(
                "LAGGED earliest_cursor {oldest} latest {head}"
            )));
        }
        let mut end = head;
        if let Some(feed) = &self.feed {
            if id != &feed.source.epoch {
                let Some(index) = feed
                    .source
                    .parents
                    .iter()
                    .position(|(prior, _)| prior == id)
                else {
                    return Err("LAGGED table epoch changed");
                };
                let boundary = feed.source.parents[index].1;
                if seen > boundary {
                    return Err("LAGGED cursor is beyond the source fork");
                }
                if seen == boundary {
                    let successor = feed
                        .source
                        .parents
                        .get(index + 1)
                        .map_or(&feed.source.epoch, |(id, _)| id);
                    return Ok(Reply::Error(format!(
                        "HISTORY {} {seen}",
                        String::from_utf8_lossy(successor)
                    )));
                }
                end = end.min(boundary);
            }
        } else if id != &self.epoch {
            return Err("LAGGED table epoch changed");
        }
        let mut cursor = seen;
        let mut rows = Vec::new();
        let count = limit.min(usize::try_from(end - seen).unwrap_or(usize::MAX));
        self.visit(seen, count, |revision, key, value| {
            cursor = revision;
            if args.get(4).is_none_or(|p| glob(p, key)) {
                rows.push(Reply::Array(vec![
                    Reply::Int(revision as i64),
                    Reply::Bulk(key.clone()),
                    value.map_or(Reply::Null, Object::reply),
                ]));
            }
        });
        Ok(if args.len() == 5 {
            Reply::Array(vec![Reply::Int(cursor as i64), Reply::Array(rows)])
        } else {
            Reply::Array(rows)
        })
    }
}
