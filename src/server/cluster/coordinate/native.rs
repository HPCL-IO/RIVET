//! A cluster view borrows only the keys named in the batch. Validation and
//! read-your-writes use the same kernel as a standalone store.
use super::*;
use crate::{
    Entry,
    kernel::{self, Failure, Fault, Item, Outcome, Table, Update, retained},
};
use std::collections::HashMap;

struct Location {
    node: u16,
    revision: u64,
    deadline: Option<i64>,
}

struct View<'a, 'b> {
    epoch: &'a Bytes,
    revision: u64,
    locations: HashMap<&'a Bytes, Location>,
    engines: &'a Engines<'b>,
    effects: Vec<Effect>,
}

impl Table for View<'_, '_> {
    const GROUP_REVISION: bool = true;

    fn epoch(&self) -> &Bytes {
        self.epoch
    }
    fn revision(&self) -> u64 {
        self.revision
    }
    fn version(&self, key: &Bytes) -> u64 {
        self.locations[key].revision
    }
    fn read(&mut self, key: &Bytes) -> Result<Option<Entry>, Fault> {
        let loc = &self.locations[key];
        let db = &self.engines[usize::from(loc.node)].dbs[0];
        let Some(entry) = db.data.entries.get(key) else {
            return Ok(None);
        };
        let Object::String(blob) = &entry.value else {
            return Err(Fault::WrongType);
        };
        Ok(Some(Entry {
            value: blob.read().map_err(|_| Fault::Unavailable)?,
            revision: loc.revision,
        }))
    }
    fn apply(&mut self, key: &Bytes, update: Update<'_>, frame: usize) {
        let loc = self
            .locations
            .get_mut(key)
            .expect("key routed before validation");
        if !matches!(update, Update::Add(_)) {
            loc.deadline = None;
        }
        self.effects.push(Effect {
            node: loc.node,
            key: retained(key, frame),
            deadline: loc.deadline,
            value: match update {
                Update::Put(v) => Some(Object::string(retained(v, frame))),
                Update::Add(n) => Some(Object::counter(n)),
                Update::Delete => None,
            },
        });
    }
}

impl Local {
    pub(in crate::server) fn epoch(&self) -> &Bytes {
        &self.state.epoch
    }

    /// Avoid a worker handoff for bounded, resident reads. Any contention,
    /// pending publication, disk access or possible expiry uses the worker.
    pub(in crate::server) fn try_native_read(
        &self,
        user: &Bytes,
        addr: SocketAddr,
        epoch: &[u8],
        items: &[Item],
    ) -> Option<Result<Vec<Outcome>, Failure>> {
        if self.state.nodes.len() > 16
            || items.len() > 64
            || items
                .iter()
                .any(|i| i.key.len() > 256 || i.op != kernel::Operation::Get)
        {
            return None;
        }
        let nodes = nodes(&self.state).ok()?;
        let engines = nodes
            .iter()
            .map(|m| m.try_lock())
            .collect::<Option<Engines>>()?;
        if engines.iter().any(|e| {
            e.dbs[0].has_expirations()
                || e.dbs
                    .iter()
                    .any(|db| db.tier.is_some() || db.journal_dirty())
        }) {
            return None;
        }
        Some(self.native_locked(engines, None, user, addr, epoch, items))
    }

    pub(in crate::server) fn native_batch(
        &self,
        client: u64,
        user: &Bytes,
        addr: SocketAddr,
        epoch: &[u8],
        items: &[Item],
    ) -> Result<Vec<Outcome>, Failure> {
        let unavailable = Failure::global(Fault::Unavailable);
        let nodes = nodes(&self.state).map_err(|_| unavailable)?;
        // The participant order is shared by migration, recovery and commits.
        let engines = nodes.iter().map(|m| m.lock()).collect();
        self.native_locked(engines, Some(client), user, addr, epoch, items)
    }

    fn native_locked(
        &self,
        mut engines: Engines<'_>,
        writer: Option<u64>,
        user: &Bytes,
        addr: SocketAddr,
        epoch: &[u8],
        items: &[Item],
    ) -> Result<Vec<Outcome>, Failure> {
        let unavailable = Failure::global(Fault::Unavailable);
        if self.state.fault.load(Ordering::Acquire) || !self.state.covered.load(Ordering::Acquire) {
            return Err(unavailable);
        }
        let home = usize::from(self.index);
        let writes = items.iter().any(|i| i.op.writes());
        for e in &engines {
            if !engines[home].acl.same_user(&e.acl, user) {
                return Err(Failure::global(Fault::Denied));
            }
            e.acl.authorize_batch(user, addr, 0, 0, items)?;
            if e.stale_replica()
                || e.journal_ok().is_err()
                || e.admin.native_pause(writes).is_some()
                || (writes && !e.can_accept_writes())
            {
                return Err(unavailable);
            }
            if writes && e.replication.upstream.is_some() {
                return Err(Failure::global(Fault::ReadOnly));
            }
        }
        let now = engines[home].now();
        let mut locations = HashMap::with_capacity(items.len());
        for item in items {
            let key = &item.key;
            let s = slot(key);
            if self.state.migrating[s].load(Ordering::Acquire) != NONE
                || self.state.importing[s].load(Ordering::Acquire) != NONE
            {
                return Err(unavailable);
            }
            let node = self.owner(s);
            let db = &mut engines[usize::from(node)].dbs[0];
            db.expire_key(key, now);
            locations.insert(
                key,
                Location {
                    node,
                    revision: 0,
                    deadline: db.deadlines.get(key).copied(),
                },
            );
        }
        // Publish expirations first so the guards use the resulting feed cursor.
        if writer.is_some() {
            for e in &mut engines {
                e.commit_journal().map_err(|_| unavailable)?;
            }
        }
        for (key, loc) in &mut locations {
            loc.revision = feed::key_revision(&engines[usize::from(loc.node)], key)
                .map_err(|_| unavailable)?;
        }
        let mut view = View {
            epoch: self.epoch(),
            revision: self.state.sequence.load(Ordering::Acquire),
            locations,
            engines: &engines,
            effects: Vec::new(),
        };
        let outcomes = kernel::execute(&mut view, epoch, items)?;
        if !view.effects.is_empty() {
            let decision = Decision {
                id: [0; 16],
                effects: view.effects,
                ownership: None,
            };
            engines[home].tracking_writer = Some(writer.ok_or(unavailable)?);
            let result = self.apply(&mut engines, decision);
            engines[home].tracking_writer = None;
            result.map_err(|e| match e {
                ApplyError::Capacity(_) => Failure::global(Fault::Capacity),
                ApplyError::Unavailable(_) => unavailable,
            })?;
        }
        Ok(outcomes)
    }
}
