use super::{
    Engine, Session,
    db::{Db, Object, SYNTAX, eq, glob},
    wire::{Op, Reply},
};
use bincode::Options;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    io,
    net::{Ipv4Addr, SocketAddr},
};

pub(super) const TRIGGER_DB: usize = 18;
pub(super) const RESERVATION: u64 = 64 * 1024;
const MAX_TRIGGERS: usize = 32;
const MAX_PENDING: usize = 256;
const QUEUE_BYTES: usize = 48 * 1024;

#[derive(Serialize, Deserialize)]
struct Event {
    epoch: Bytes,
    revision: u64,
    deleted: bool,
    key: Bytes,
}
impl Event {
    fn size(&self) -> usize {
        self.key.len() + self.epoch.len() + 48
    }
}

#[derive(Serialize, Deserialize)]
struct Trigger {
    db: u8,
    owner: Bytes,
    pattern: Bytes,
    module: Bytes,
    target: Option<Bytes>,
    pending: VecDeque<Event>,
    completed: u64,
    skipped: u64,
    attempts: u8,
    next_attempt: i64,
    error: Option<String>,
}

impl Trigger {
    fn read(obj: &Object) -> io::Result<Self> {
        let Object::String(data) = obj else {
            return Err(io::Error::other("invalid trigger record"));
        };
        let trigger: Self = super::persist::codec()
            .with_limit(RESERVATION)
            .reject_trailing_bytes()
            .deserialize(&data.read().map_err(io::Error::other)?)
            .map_err(io::Error::other)?;
        if trigger.db >= 16
            || trigger.pending.len() > MAX_PENDING
            || trigger.pattern.len() > 1024
            || trigger.target.as_ref().is_some_and(|k| k.len() > 1024)
            || trigger.owner.is_empty()
            || trigger.owner.len() > 256
            || trigger.attempts > 3
            || trigger.pending.iter().map(Event::size).sum::<usize>() > QUEUE_BYTES
        {
            return Err(io::Error::other("invalid trigger definition or queue"));
        }
        super::wasm::catalog_key(&trigger.module).map_err(io::Error::other)?;
        Ok(trigger)
    }
    fn write(&self, db: &mut Db, key: &Bytes) -> io::Result<()> {
        let data = super::persist::codec()
            .with_limit(RESERVATION)
            .serialize(self)
            .map_err(io::Error::other)?;
        db.store(key, Object::string(data.into()), None);
        Ok(())
    }
    fn status(&self) -> Reply {
        let count = |n: u64| Reply::Int(n.min(i64::MAX as u64) as i64);
        Reply::Map(vec![
            (Reply::text("db"), Reply::Int(self.db.into())),
            (Reply::text("owner"), Reply::Bulk(self.owner.clone())),
            (Reply::text("pattern"), Reply::Bulk(self.pattern.clone())),
            (Reply::text("function"), Reply::Bulk(self.module.clone())),
            (
                Reply::text("target"),
                self.target.clone().map(Reply::Bulk).unwrap_or(Reply::Null),
            ),
            (
                Reply::text("pending"),
                Reply::Int(self.pending.len() as i64),
            ),
            (Reply::text("completed"), count(self.completed)),
            (Reply::text("skipped"), count(self.skipped)),
            (Reply::text("attempts"), Reply::Int(self.attempts.into())),
            (
                Reply::text("error"),
                self.error
                    .clone()
                    .map(|e| Reply::Bulk(e.into()))
                    .unwrap_or(Reply::Null),
            ),
        ])
    }
}
pub(super) fn validate_catalog(db: &Db) -> io::Result<()> {
    if db.data.entries.len() > MAX_TRIGGERS || !db.deadlines.is_empty() {
        return Err(io::Error::other("invalid trigger catalog"));
    }
    for (name, entry) in &db.data.entries {
        super::wasm::catalog_key(name).map_err(io::Error::other)?;
        Trigger::read(&entry.value)?;
    }
    Ok(())
}

impl Engine {
    pub(super) fn reset_trigger_heads(&mut self) {
        for (head, db) in self.trigger_heads.iter_mut().zip(&self.dbs) {
            *head = db.data.revision;
        }
    }
    pub(super) fn capture_triggers(&mut self) -> io::Result<()> {
        if self.replication.upstream.is_some() || self.dbs[TRIGGER_DB].data.entries.is_empty() {
            self.reset_trigger_heads();
            return Ok(());
        }
        if self
            .trigger_heads
            .iter()
            .zip(&self.dbs)
            .all(|(head, db)| *head == db.data.revision)
        {
            return Ok(());
        }
        let entries = self.dbs[TRIGGER_DB].data.entries.clone();
        for (name, entry) in &entries {
            let mut trigger = Trigger::read(&entry.value)?;
            let index = usize::from(trigger.db);
            let db = &self.dbs[index];
            let head = self.trigger_heads[index];
            if head >= db.data.revision {
                continue;
            }
            let first = db
                .data
                .events
                .front()
                .map_or(db.data.revision.saturating_add(1), |v| v.revision);
            let missing = first.saturating_sub(head.saturating_add(1));
            trigger.skipped = trigger.skipped.saturating_add(missing);
            let mut dirty = missing > 0;
            let mut size: usize = trigger.pending.iter().map(Event::size).sum();
            let start = db.data.events.partition_point(|e| e.revision <= head);
            for change in db.data.events.range(start..) {
                if !glob(&trigger.pattern, &change.key) {
                    continue;
                }
                let event = Event {
                    epoch: db.epoch().clone(),
                    revision: change.revision,
                    deleted: change.value.is_none(),
                    key: change.key.clone(),
                };
                dirty = true;
                if trigger.pending.len() == MAX_PENDING || event.size() > QUEUE_BYTES - size {
                    trigger.skipped = trigger.skipped.saturating_add(1);
                } else {
                    size += event.size();
                    trigger.pending.push_back(event);
                }
            }
            if dirty {
                trigger.write(&mut self.dbs[TRIGGER_DB], name)?;
            }
        }
        self.reset_trigger_heads();
        Ok(())
    }
    pub(super) fn trigger_command(&mut self, s: &Session, a: &[Bytes]) -> Result<Reply, String> {
        let free = self.tenant_remaining().unwrap_or(u64::MAX);
        match a {
            [cmd] if eq(cmd, b"LIST") => {
                let mut names: Vec<_> = self.dbs[TRIGGER_DB].data.entries.keys().cloned().collect();
                names.sort();
                Ok(Reply::Array(names.into_iter().map(Reply::Bulk).collect()))
            }
            [cmd, name, pattern, module, rest @ ..] if eq(cmd, b"ADD") && rest.len() <= 1 => {
                super::wasm::catalog_key(name)?;
                let module_key = super::wasm::catalog_key(module)?;
                if !self.dbs[super::wasm::PROGRAM_DB]
                    .data
                    .entries
                    .contains_key(&module_key)
                {
                    return Err("ERR WebAssembly function not found".into());
                }
                let db = &mut self.dbs[TRIGGER_DB];
                if db.data.entries.contains_key(name) {
                    return Err("ERR trigger already exists".into());
                }
                if pattern.len() > 1024
                    || rest.first().is_some_and(|k| k.len() > 1024)
                    || db.data.entries.len() >= MAX_TRIGGERS
                {
                    return Err("ERR trigger limit exceeded".into());
                }
                if free < RESERVATION {
                    return Err("OOM trigger queue exceeds tenant memory quota".into());
                }
                Trigger {
                    db: s.db as u8,
                    owner: s.user.clone(),
                    pattern: pattern.clone(),
                    module: module.clone(),
                    target: rest.first().cloned(),
                    pending: VecDeque::new(),
                    completed: 0,
                    skipped: 0,
                    attempts: 0,
                    next_attempt: 0,
                    error: None,
                }
                .write(db, name)
                .map_err(|e| e.to_string())?;
                Ok(Reply::ok())
            }
            [cmd, name] if eq(cmd, b"DROP") => {
                Ok(Reply::Int(self.dbs[TRIGGER_DB].delete(name) as i64))
            }
            [cmd, name] if eq(cmd, b"STATUS") || eq(cmd, b"RETRY") => {
                let db = &mut self.dbs[TRIGGER_DB];
                let value = db.data.entries.get(name).ok_or("ERR trigger not found")?;
                let mut trigger = Trigger::read(&value.value).map_err(|e| e.to_string())?;
                if eq(cmd, b"STATUS") {
                    return Ok(trigger.status());
                }
                trigger.attempts = 0;
                trigger.next_attempt = 0;
                trigger.error = None;
                trigger.write(db, name).map_err(|e| e.to_string())?;
                Ok(Reply::ok())
            }
            _ => Err(SYNTAX.into()),
        }
    }
    fn trigger_arguments(
        &self,
        trigger: &Trigger,
        event: &Event,
        name: &Bytes,
        addr: SocketAddr,
    ) -> Result<Vec<Bytes>, String> {
        if !self.acl.enabled(&trigger.owner) {
            return Err("NOAUTH trigger owner disabled".into());
        }
        let mut args = vec![
            trigger.module.clone(),
            if trigger.target.is_some() {
                Bytes::from_static(b"2")
            } else {
                Bytes::from_static(b"1")
            },
            event.key.clone(),
        ];
        args.extend(trigger.target.iter().cloned());
        args.extend([
            if event.deleted {
                Bytes::from_static(b"delete")
            } else {
                Bytes::from_static(b"set")
            },
            event.revision.to_string().into(),
            event.epoch.clone(),
            name.clone(),
        ]);
        self.acl.check(
            &trigger.owner,
            Op::Get,
            std::slice::from_ref(&event.key),
            "trigger",
            addr,
        )?;
        self.acl
            .check(&trigger.owner, Op::Rvwcall, &args, "trigger", addr)?;
        Ok(args)
    }
    fn expire_trigger_keys(
        &mut self,
        name: &Bytes,
        trigger: &mut Trigger,
        now: i64,
    ) -> io::Result<()> {
        let db = &mut self.dbs[usize::from(trigger.db)];
        let before = db.data.revision;
        db.expire_key(&trigger.pending[0].key, now);
        if let Some(target) = &trigger.target {
            db.expire_key(target, now);
        }
        if db.data.revision != before {
            self.capture_triggers()?;
            *trigger = Trigger::read(&self.dbs[TRIGGER_DB].data.entries[name].value)?;
        }
        Ok(())
    }
    pub(super) fn run_trigger(&mut self) -> io::Result<()> {
        if self.replication.upstream.is_some() || self.dbs[TRIGGER_DB].data.entries.is_empty() {
            return Ok(());
        }
        self.journal_ok()?;
        self.capture_triggers()?;
        let now = self.now();
        let mut keys: Vec<_> = self.dbs[TRIGGER_DB].data.entries.keys().cloned().collect();
        keys.sort_unstable();
        let start = keys.partition_point(|k| k <= &self.last_trigger);
        let len = keys.len();
        keys.rotate_left(start % len);
        for name in keys {
            let value = &self.dbs[TRIGGER_DB].data.entries[&name].value;
            let mut trigger = Trigger::read(value)?;
            let Some(event) = trigger.pending.front() else {
                continue;
            };
            if trigger.attempts >= 3 || trigger.next_attempt > now {
                continue;
            }
            self.last_trigger = name.clone();
            let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
            let args = self.trigger_arguments(&trigger, event, &name, addr);
            if args.is_ok() {
                self.expire_trigger_keys(&name, &mut trigger, now)?;
            }
            let before = (self.admin.memory_limit().0 > 0).then(|| self.live_bytes());
            for db in &mut self.dbs {
                db.begin_transaction();
            }
            let mut outcome = args.and_then(|args| {
                self.wasm_as(
                    trigger.db.into(),
                    &trigger.owner,
                    addr,
                    Op::Rvwcall,
                    &args,
                    now,
                )
                .map(|_| ())
            });
            if outcome.is_ok()
                && let Some(before) = before
            {
                outcome = self.enforce_memory(before).map_err(str::to_owned);
            }
            for db in &mut self.dbs {
                db.end_transaction(outcome.is_ok());
            }
            match outcome {
                Ok(()) => {
                    trigger.pending.pop_front();
                    trigger.completed = trigger.completed.saturating_add(1);
                    trigger.attempts = 0;
                    trigger.next_attempt = 0;
                    trigger.error = None;
                }
                Err(e) => {
                    trigger.attempts += 1;
                    trigger.next_attempt = now.saturating_add(100 * (1i64 << trigger.attempts));
                    trigger.error = Some(e.chars().take(256).collect());
                }
            }
            trigger.write(&mut self.dbs[TRIGGER_DB], &name)?;
            self.reset_trigger_heads();
            self.commit_journal()?;
            break;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
