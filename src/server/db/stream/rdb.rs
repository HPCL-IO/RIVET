use super::{Consumer, Delivery, Fields, Group, Id, Stream, ZERO};
use crate::server::db::rdb::{Reader, invalid, write_len, write_number, write_string};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
};

mod listpack;

impl Id {
    fn raw(self) -> [u8; 16] {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&self.0.to_be_bytes());
        id[8..].copy_from_slice(&self.1.to_be_bytes());
        id
    }
    fn from_raw(raw: &[u8]) -> io::Result<Self> {
        let raw: &[u8; 16] = raw.try_into().map_err(invalid)?;
        Ok(Self(
            u64::from_be_bytes(raw[..8].try_into().unwrap()),
            u64::from_be_bytes(raw[8..].try_into().unwrap()),
        ))
    }
    fn from_numbers(r: &mut Reader<impl Read>) -> io::Result<Self> {
        Ok(Self(r.number()?, r.number()?))
    }
    fn numbers(self, out: &mut impl Write) -> io::Result<()> {
        write_number(out, self.0)?;
        write_number(out, self.1)
    }
}

impl Stream {
    fn legacy_read(&self, id: Id) -> Option<i64> {
        if self.added == 0 || self.entries.is_empty() && id <= self.last || id == self.last {
            return Some(self.added);
        }
        if id > self.last {
            return None;
        }
        let first = self.entries.get_min()?.0;
        if id < first {
            Some(self.added - self.entries.len() as i64)
        } else if id == first {
            Some(self.added - self.entries.len() as i64 + 1)
        } else {
            None
        }
    }
    pub(in crate::server::db) fn rdb_kind(&self) -> u8 {
        if self
            .groups
            .values()
            .any(|g| g.consumers.values().any(|c| c.active != Some(c.seen)))
        {
            return 21;
        }
        if self.added != self.entries.len() as i64
            || self.max_deleted != ZERO
            || self
                .groups
                .values()
                .any(|g| g.read != self.legacy_read(g.last))
        {
            return 19;
        }
        15
    }
    pub(in crate::server::db) fn write_rdb(&self, out: &mut impl Write) -> io::Result<()> {
        let kind = self.rdb_kind();
        write_len(out, self.entries.len())?;
        for (id, fields) in &self.entries {
            write_string(out, &id.raw())?;
            write_string(out, &listpack::one(fields)?)?;
        }
        write_len(out, self.entries.len())?;
        self.last.numbers(out)?;
        if kind >= 19 {
            self.entries
                .get_min()
                .map_or(ZERO, |(id, _)| *id)
                .numbers(out)?;
            self.max_deleted.numbers(out)?;
            write_number(out, self.added.try_into().map_err(invalid)?)?;
        }
        write_len(out, self.groups.len())?;
        for (name, g) in &self.groups {
            write_string(out, name)?;
            g.last.numbers(out)?;
            if kind >= 19 {
                write_number(out, g.read.map_or(u64::MAX, |n| n as u64))?;
            }
            write_len(out, g.pending.len())?;
            for (id, d) in &g.pending {
                out.write_all(&id.raw())?;
                out.write_all(&d.time.to_le_bytes())?;
                write_number(out, d.count.try_into().map_err(invalid)?)?;
            }
            write_len(out, g.consumers.len())?;
            for (name, c) in &g.consumers {
                write_string(out, name)?;
                out.write_all(&c.seen.to_le_bytes())?;
                if kind >= 21 {
                    out.write_all(&c.active.unwrap_or(-1).to_le_bytes())?;
                }
                write_len(out, c.pending.len())?;
                for id in &c.pending {
                    out.write_all(&id.raw())?;
                }
            }
        }
        Ok(())
    }

    pub(in crate::server::db) fn read_rdb(r: &mut Reader<impl Read>, kind: u8) -> io::Result<Self> {
        let mut stream = Self::default();
        let mut previous = None;
        for _ in 0..r.count(48)? {
            let master = Id::from_raw(&r.string()?)?;
            if previous.is_some_and(|id| master <= id) {
                return Err(invalid("unordered stream listpack"));
            }
            let raw = r.string()?;
            let items = r.elements(raw, true)?;
            listpack::read(&mut stream, master, &items, r)?;
            previous = Some(master);
        }
        let live = r.len()?;
        if live != stream.entries.len() {
            return Err(invalid("invalid stream entry count"));
        }
        stream.last = Id::from_numbers(r)?;
        if stream
            .entries
            .get_max()
            .is_some_and(|(id, _)| *id > stream.last)
        {
            return Err(invalid("invalid last stream ID"));
        }
        stream.added = live as i64;
        if kind >= 19 {
            let first = Id::from_numbers(r)?;
            if first != stream.entries.get_min().map_or(ZERO, |(id, _)| *id) {
                return Err(invalid("invalid first stream ID"));
            }
            stream.max_deleted = Id::from_numbers(r)?;
            stream.added = r.number()?.try_into().map_err(invalid)?;
            if stream.added < live as i64 {
                return Err(invalid("invalid stream append count"));
            }
        }
        for _ in 0..r.count(128)? {
            let name = r.string()?;
            let group = stream.read_group(r, kind)?;
            if stream.groups.insert(name, group).is_some() {
                return Err(invalid("duplicate stream group"));
            }
        }
        if kind >= 26
            && (r.number()? != 100
                || r.number()? != 100
                || r.number()? != 0
                || r.number()? != 0
                || r.number()? != 0)
        {
            return Err(invalid(
                "stream producer deduplication metadata is unsupported",
            ));
        }
        Ok(stream)
    }

    fn read_group(&self, r: &mut Reader<impl Read>, kind: u8) -> io::Result<Group> {
        let last = Id::from_numbers(r)?;
        let read = if kind >= 19 {
            match r.number()? {
                u64::MAX => None,
                n => Some(i64::try_from(n).map_err(invalid)?),
            }
        } else {
            self.legacy_read(last)
        };
        let mut group = Group {
            last,
            read,
            ..Default::default()
        };
        let mut unowned = BTreeMap::new();
        for _ in 0..r.count(64)? {
            let id = Id::from_raw(&r.fixed::<16>()?)?;
            let time = i64::from_le_bytes(r.fixed()?);
            let count = i64::try_from(r.number()?).map_err(invalid)?;
            if unowned.insert(id, (time, count)).is_some() {
                return Err(invalid("duplicate stream pending ID"));
            }
        }
        for _ in 0..r.count(64)? {
            let name = r.string()?;
            let seen = i64::from_le_bytes(r.fixed()?);
            let active = if kind >= 21 {
                i64::from_le_bytes(r.fixed()?)
            } else {
                seen
            };
            let mut c = Consumer {
                seen,
                active: (active != -1).then_some(active),
                pending: Default::default(),
            };
            for _ in 0..r.count(24)? {
                let id = Id::from_raw(&r.fixed::<16>()?)?;
                let (time, count) = unowned
                    .remove(&id)
                    .ok_or_else(|| invalid("invalid stream delivery ownership"))?;
                c.pending.insert(id);
                group.pending.insert(
                    id,
                    Delivery {
                        consumer: name.clone(),
                        time,
                        count,
                    },
                );
            }
            if group.consumers.insert(name, c).is_some() {
                return Err(invalid("duplicate stream consumer"));
            }
        }
        if kind >= 27 && r.number()? != 0 || !unowned.is_empty() {
            return Err(invalid("unowned stream pending entry is unsupported"));
        }
        Ok(group)
    }
}
