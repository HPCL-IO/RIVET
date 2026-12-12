use super::{Replication, Reply, integer, peer::Value};
use bytes::Bytes;
use std::{collections::VecDeque, io};

#[derive(Default)]
pub(super) struct Lineage(VecDeque<(Bytes, u64)>);

impl Lineage {
    pub(super) fn promote(&mut self, history: Bytes, end: u64) {
        if self.0.len() == 32 {
            self.0.pop_front();
        }
        self.0.push_back((history, end));
    }

    pub(super) fn accepts(&self, history: &Bytes, revision: u64) -> bool {
        self.0
            .iter()
            .any(|(id, end)| id == history && revision <= *end)
    }

    pub(super) fn reply(&self) -> Reply {
        Reply::Array(
            self.0
                .iter()
                .flat_map(|(id, end)| [Reply::Bulk(id.clone()), Reply::Int(*end as i64)])
                .collect(),
        )
    }

    pub(super) fn parse(values: &[Value], current: &Bytes) -> io::Result<Self> {
        if !values.len().is_multiple_of(2) || values.len() > 64 {
            return Err(io::Error::other("invalid replication lineage"));
        }
        let mut out = Self::default();
        for pair in values.chunks_exact(2) {
            let id = pair[0].bytes()?;
            super::follower::validate_epoch(id)?;
            let end = pair[1].number()?;
            if id == current
                || out.0.iter().any(|(seen, _)| seen == id)
                || out.0.back().is_some_and(|(_, n)| end < *n)
            {
                return Err(io::Error::other("invalid replication predecessor"));
            }
            out.promote(id.clone(), end);
        }
        Ok(out)
    }
}

impl Replication {
    pub(super) fn journal(&self, args: &[Bytes]) -> io::Result<Reply> {
        if self
            .upstream
            .as_ref()
            .is_some_and(|link| link.origin.is_none())
        {
            return Ok(Reply::error("LOADING initial replication in progress"));
        }
        if args.is_empty() {
            return Ok(Reply::Array(vec![
                Reply::Bulk(self.epoch.clone()),
                Reply::Int(self.revision as i64),
            ]));
        }
        let [id, offset] = args else {
            return Err(io::Error::other("expected JOURNAL [history revision]"));
        };
        let offset =
            u64::try_from(integer(offset).map_err(io::Error::other)?).map_err(io::Error::other)?;
        if offset > self.revision || id != &self.epoch && !self.lineage.accepts(id, offset) {
            return Ok(Reply::error(
                "LAGGED unknown or divergent replication cursor",
            ));
        }
        let mut next = offset;
        let mut record = Reply::Null;
        if offset < self.revision {
            let batch = self
                .history
                .front()
                .and_then(|first| offset.checked_add(1)?.checked_sub(first.revision))
                .and_then(|index| usize::try_from(index).ok())
                .and_then(|index| self.history.get(index));
            let Some(batch) = batch else {
                return Ok(Reply::error("LAGGED committed changes no longer retained"));
            };
            next = batch.revision;
            let effects = batch
                .changes
                .iter()
                .filter(|c| usize::from(c.db) < crate::server::functions::CATALOG_DB)
                .map(|c| {
                    Reply::Array(vec![
                        Reply::Int(i64::from(c.db)),
                        Reply::Bulk(c.key.clone()),
                        c.value
                            .as_ref()
                            .map_or(Reply::Null, |v| Reply::text(v.name())),
                        c.value.as_ref().map_or(Reply::Null, |v| v.reply()),
                        c.expires.map_or(Reply::Null, Reply::Int),
                    ])
                })
                .collect();
            record = Reply::Array(vec![
                Reply::Bulk(batch.history.clone()),
                Reply::Int(next as i64),
                Reply::Array(effects),
            ]);
        }
        Ok(Reply::Array(vec![
            Reply::Bulk(self.epoch.clone()),
            Reply::Int(next as i64),
            record,
        ]))
    }
}
