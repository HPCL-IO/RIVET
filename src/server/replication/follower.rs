use super::{
    Change, Engine, ReplicaConfig,
    lineage::Lineage,
    peer::{Peer, Value},
};
use crate::server::db::cdc::{self, Source, Window};
use crate::server::{
    Config,
    db::{Db, JournalValue},
    functions, persist,
};
use bincode::Options;
use bytes::Bytes;
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    io::{self, Read},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

mod upstream_redis;
pub(super) use upstream_redis::RedisCursor;
type Shared = Arc<Mutex<Engine>>;

type PreviousKeys = Option<Vec<crate::server::db::entries::Entries>>;

struct Cut {
    epoch: Bytes,
    revision: u64,
    origin: (Bytes, u64),
    ancestors: Vec<Bytes>,
    lineage: Lineage,
    redis: Option<RedisCursor>,
}

struct Connection {
    db: Shared,
    generation: u64,
    stop: watch::Receiver<bool>,
    peer: Peer,
}

impl Connection {
    fn check(&self, engine: &Engine) -> io::Result<()> {
        if *self.stop.borrow() || engine.replication.generation != self.generation {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "replication target changed",
            ));
        }
        Ok(())
    }
}

struct Chunks<'a> {
    connection: &'a mut Connection,
    current: Bytes,
    end: bool,
}

impl Read for Chunks<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        while self.current.is_empty() && !self.end {
            self.connection.check(&self.connection.db.lock())?;
            match self.connection.peer.call(&[b"RVREPL", b"CHUNK"])? {
                Value::Bytes(data) if !data.is_empty() => self.current = data,
                Value::Status(status) if status == b"END" => self.end = true,
                Value::Null => std::thread::sleep(Duration::from_millis(2)),
                _ => return Err(io::Error::other("invalid replication chunk")),
            }
        }
        let n = out.len().min(self.current.len());
        out[..n].copy_from_slice(&self.current.split_to(n));
        Ok(n)
    }
}

pub(super) fn validate_epoch(epoch: &Bytes) -> io::Result<()> {
    if epoch.len() != 40 || !epoch.iter().all(u8::is_ascii_hexdigit) {
        return Err(io::Error::other("invalid replication history"));
    }
    Ok(())
}

fn read_batch(source: impl Read) -> io::Result<(Vec<Change>, Vec<Window>)> {
    let mut source = source.take(super::DEFAULT_BACKLOG as u64 + 1);
    let mut word = [0; 8];
    source.read_exact(&mut word)?;
    let count = u64::from_be_bytes(word);
    if count > 1_048_576 {
        return Err(io::Error::other("replication batch exceeds change limit"));
    }
    let mut changes = Vec::new();
    for _ in 0..count {
        let change: Change = persist::codec()
            .with_limit(super::DEFAULT_BACKLOG as u64)
            .deserialize_from(&mut source)
            .map_err(io::Error::other)?;
        if usize::from(change.db) > crate::server::search::CATALOG_DB
            || usize::from(change.db) == crate::server::cluster::RECEIPT_DB
            || (change.value.is_none() && change.expires.is_some())
        {
            return Err(io::Error::other("invalid replicated change"));
        }
        changes.push(change);
    }
    let windows = cdc::read_windows(&mut source, usize::MAX)?;
    if source.read(&mut word)? != 0 || source.limit() == 0 {
        return Err(io::Error::other("trailing replication data"));
    }
    Ok((changes, windows))
}

fn committed(
    engine: &mut Engine,
    epoch: Bytes,
    revision: u64,
    origin: (Bytes, u64),
) -> io::Result<()> {
    engine.commit_journal()?;
    engine.replication.epoch = origin.0.clone();
    engine.replication.revision = origin.1;
    engine.replication.upstream.as_mut().unwrap().origin = Some(origin);
    let journal = engine.journal.as_ref().map(|log| log.revision);
    let link = engine.replication.upstream.as_mut().unwrap();
    link.epoch = epoch;
    link.applied = revision;
    link.journal_at = journal;
    link.connected = true;
    engine.replication.notify_readers();
    engine.replication.wake();
    Ok(())
}

impl Connection {
    fn full(
        &mut self,
        epoch: Bytes,
        revision: u64,
        origin: (Bytes, u64),
        topology: (Vec<Bytes>, Lineage, Vec<Source>),
    ) -> io::Result<()> {
        let (ancestors, lineage, sources) = topology;
        if ancestors.contains(&self.db.lock().replication.id) || ancestors.len() > 32 {
            return Err(io::Error::other("replication loop"));
        }
        let (mut staging, old) = self.staging()?;
        let capacity = staging.dbs[0].data.capacity;
        let mut input = Chunks {
            connection: self,
            current: Bytes::new(),
            end: false,
        };
        let windows = cdc::read_windows(&mut input, capacity)?;
        if windows.len() != 16 {
            return Err(io::Error::other("incomplete database histories"));
        }
        persist::read_rows(input, &mut staging)?;
        for (db, source) in staging.dbs.iter_mut().zip(sources) {
            db.set_source(source, true);
        }
        for win in &windows {
            staging.dbs[usize::from(win.db)].apply_window(win)?;
        }
        self.install(
            staging,
            old,
            Cut {
                epoch,
                revision,
                origin,
                ancestors,
                lineage,
                redis: None,
            },
        )
    }

    fn staging(&self) -> io::Result<(Engine, PreviousKeys)> {
        let (config, old, tier, list_limits, zset_limits, collection_limits) = {
            let engine = self.db.lock();
            self.check(&engine)?;
            let keys = engine.journal.as_ref().map(|_| {
                engine
                    .dbs
                    .iter()
                    .map(|db| db.data.entries.clone())
                    .collect::<Vec<_>>()
            });
            (
                Config {
                    ring_capacity: engine.dbs[0].data.capacity,
                    ..Default::default()
                },
                keys,
                engine.dbs[0].tier.clone(),
                engine.dbs[0].list_limits,
                engine.dbs[0].zset_limits,
                engine.dbs[0].collection_limits,
            )
        };
        let mut staging = Engine::new(&config)?;
        for db in &mut staging.dbs[..functions::CATALOG_DB] {
            db.tier = tier.clone();
            db.list_limits = list_limits;
            db.zset_limits = zset_limits;
            db.collection_limits = collection_limits;
        }
        Ok((staging, old))
    }

    fn install(&self, mut staging: Engine, old: PreviousKeys, cut: Cut) -> io::Result<()> {
        let Cut {
            epoch,
            revision,
            origin,
            ancestors,
            lineage,
            redis,
        } = cut;
        let catalog = functions::Catalog::recover(&staging.dbs[functions::CATALOG_DB])
            .map_err(io::Error::other)?;
        staging
            .wasm
            .validate_catalog(&staging.dbs[crate::server::wasm::PROGRAM_DB])
            .map_err(io::Error::other)?;
        crate::server::triggers::validate_catalog(
            &staging.dbs[crate::server::triggers::TRIGGER_DB],
        )?;
        let definitions =
            crate::server::search::validate(&staging.dbs[crate::server::search::CATALOG_DB])?;
        crate::server::search::rebuild(&mut staging.dbs, definitions);
        staging.track_memory(true);
        if let Some(old) = old {
            for (next, previous) in staging.dbs.iter_mut().zip(old) {
                let mut effects = HashMap::new();
                for key in previous.keys() {
                    if !next.data.entries.contains_key(key) {
                        effects.insert(
                            key.clone(),
                            JournalValue {
                                value: None,
                                expires: None,
                            },
                        );
                    }
                }
                for (key, entry) in &next.data.entries {
                    effects.insert(
                        key.clone(),
                        JournalValue {
                            value: Some(entry.value.clone()),
                            expires: next.deadlines.get(key).copied(),
                        },
                    );
                }
                next.journal_keys = Some(effects);
            }
        }
        let old = {
            let mut engine = self.db.lock();
            self.check(&engine)?;
            if engine.admin.memory_limit().0 == 0 && redis.is_none() {
                staging.track_memory(false);
            }
            let replaced_changes = engine.total_changes();
            let mut old = std::mem::replace(&mut engine.dbs, staging.dbs);
            if let Err(error) = committed(&mut engine, epoch, revision, origin) {
                engine.dbs = old;
                return Err(error);
            }
            for db in &mut old {
                db.reset_clients();
            }
            engine.replaced_changes = replaced_changes;
            engine.apply_runtime_settings();
            engine.update_notifications();
            if engine.tracking.enabled() {
                engine.invalidate_all();
                for db in &mut engine.dbs {
                    db.invalidations = Some(Vec::new());
                }
            }
            engine.functions = catalog;
            engine.functions.publish_counts(&engine.running);
            engine.replication.lineage = lineage;
            engine.replication.history.clear();
            engine.replication.history_bytes = 0;
            engine.replication.revisions.clear();
            engine.replication.peers.clear();
            let link = engine.replication.upstream.as_mut().unwrap();
            link.ancestors = ancestors;
            link.full_syncs += 1;
            link.durable = None;
            link.redis = redis;
            engine.refresh_expiry_pause();
            old
        };
        drop(old);
        Ok(())
    }

    fn delta(
        &mut self,
        epoch: Bytes,
        revision: u64,
        origin: (Bytes, u64),
        batch: (Vec<Change>, Vec<Window>),
        record_history: Bytes,
    ) -> io::Result<()> {
        let (changes, windows) = batch;
        let mut engine = self.db.lock();
        self.check(&engine)?;
        let link = engine.replication.upstream.as_ref().unwrap();
        if link.epoch != epoch || link.applied.checked_add(1) != Some(revision) {
            return Err(io::Error::other("gap in replication history"));
        }
        if windows
            .iter()
            .any(|window| !window.can_apply(&engine.dbs[usize::from(window.db)]))
        {
            return Err(io::Error::other("nonmonotonic database change window"));
        }
        if changes
            .iter()
            .any(|change| usize::from(change.db) >= engine.dbs.len())
        {
            return Err(io::Error::other("unknown replicated database"));
        }
        let stage_catalog = |index: usize| {
            if !changes.iter().any(|c| usize::from(c.db) == index) {
                return None;
            }
            let mut catalog = Db::new(1, Bytes::new());
            catalog.data.entries = engine.dbs[index].data.entries.clone();
            catalog.deadlines = engine.dbs[index].deadlines.clone();
            for c in changes.iter().filter(|c| usize::from(c.db) == index) {
                match &c.value {
                    Some(v) => catalog.store(&c.key, v.clone(), c.expires),
                    None => {
                        catalog.delete(&c.key);
                    }
                }
            }
            Some(catalog)
        };
        let definitions = stage_catalog(crate::server::search::CATALOG_DB)
            .map(|db| crate::server::search::validate(&db))
            .transpose()?;
        if let Some(catalog) = stage_catalog(crate::server::triggers::TRIGGER_DB) {
            crate::server::triggers::validate_catalog(&catalog)?;
        }
        if let Some(catalog) = stage_catalog(crate::server::wasm::PROGRAM_DB) {
            engine
                .wasm
                .validate_catalog(&catalog)
                .map_err(io::Error::other)?;
        }
        if let Some(catalog) = stage_catalog(functions::CATALOG_DB) {
            engine.functions = functions::Catalog::recover(&catalog).map_err(io::Error::other)?;
            engine.functions.publish_counts(&engine.running);
        }
        for change in &changes {
            let db = &mut engine.dbs[usize::from(change.db)];
            match &change.value {
                Some(value) => db.store(&change.key, value.clone(), change.expires),
                None => {
                    db.delete(&change.key);
                }
            }
        }
        for win in &windows {
            engine.dbs[usize::from(win.db)].apply_window(win)?;
        }
        committed(&mut engine, epoch, revision, origin)?;
        if let Some(items) = definitions {
            crate::server::search::rebuild(&mut engine.dbs, items)
        }
        engine
            .replication
            .retain_batch(record_history, changes, windows);
        Ok(())
    }

    fn run(&mut self, port: u16) -> io::Result<()> {
        let port = port.to_string();
        let id = self.db.lock().replication.id.clone();
        let fence = self.db.lock().replication.failover.fence_token();
        if let Some(token) = fence
            && self
                .peer
                .call(&[b"RVREPL", b"FAILOVER-STATUS", token.as_bytes()])?
                .number()?
                != 1
        {
            return Err(io::Error::other("target has not committed this promotion"));
        }
        let mut resumed = false;
        let mut handshake = true;
        loop {
            let prepared = {
                let engine = self.db.lock();
                self.check(&engine)?;
                engine.replication.failover.candidate()?
            };
            if let Some(token) = prepared {
                let reply = self
                    .peer
                    .call(&[b"RVREPL", b"FAILOVER-READY", token.as_bytes()])?;
                let commit = match reply.bytes()?.as_ref() {
                    b"COMMIT" => true,
                    b"CANCEL" => false,
                    _ => return Err(io::Error::other("invalid failover decision")),
                };
                let mut engine = self.db.lock();
                self.check(&engine)?;
                engine.finish_promotion(&token, commit)?;
                if commit {
                    return Ok(());
                }
            }
            let (history, applied, durable) = {
                let mut engine = self.db.lock();
                self.check(&engine)?;
                let synced = engine.journal.as_ref().map(|log| log.synced);
                let link = engine.replication.upstream.as_mut().unwrap();
                if link
                    .journal_at
                    .zip(synced)
                    .is_some_and(|(needed, at)| at >= needed)
                {
                    link.durable = Some(link.applied);
                }
                (link.epoch.clone(), link.applied, link.durable)
            };
            let epoch = if history.is_empty() {
                b"?".as_slice()
            } else {
                history.as_ref()
            };
            let offset = applied.to_string();
            let durable = durable.map_or_else(|| "-1".into(), |n| n.to_string());
            let answer = self.peer.call(&[
                b"RVREPL",
                if handshake { b"RESUME" } else { b"PULL" },
                &id,
                port.as_bytes(),
                epoch,
                offset.as_bytes(),
                durable.as_bytes(),
            ]);
            if handshake
                && crate::server::redis_compat()
                && let Err(e) = &answer
                && e.kind() == io::ErrorKind::Unsupported
                && self.redis_fallback_allowed()
            {
                return self.follow_redis(&port);
            }
            let Value::Array(reply) = answer? else {
                return Err(io::Error::other("invalid replication response"));
            };
            handshake = false;
            let [kind, epoch, revision, origin, root_rev, extra @ ..] = reply.as_slice() else {
                return Err(io::Error::other("missing replication cursor"));
            };
            let epoch = epoch.bytes()?.clone();
            let revision = revision.number()?;
            validate_epoch(&epoch)?;
            let root = origin.bytes()?.clone();
            validate_epoch(&root)?;
            let position = (root, root_rev.number()?);
            match (kind.bytes()?.as_ref(), extra) {
                (b"PREPARE-FAILOVER", [nonce]) => {
                    let mut engine = self.db.lock();
                    self.check(&engine)?;
                    engine.prepare_promotion(nonce.bytes()?, &epoch, revision)?;
                }
                (
                    kind @ (b"FULL" | b"CONTINUE"),
                    [
                        Value::Array(ancestry),
                        Value::Array(historical),
                        Value::Bytes(meta),
                    ],
                ) => {
                    let sources: Vec<Source> = persist::codec()
                        .with_limit(256 * 1024)
                        .deserialize(meta)
                        .map_err(io::Error::other)?;
                    if self.db.lock().replication.failover.fenced() && ancestry.len() != 1 {
                        return Err(io::Error::other("waiting for the promoted primary"));
                    }
                    if sources.len() != 16 || !sources.iter().all(Source::valid) {
                        return Err(io::Error::other("invalid database lineage"));
                    }
                    let ancestors = ancestry
                        .iter()
                        .map(|v| {
                            let id = v.bytes()?;
                            validate_epoch(id)?;
                            Ok(id.clone())
                        })
                        .collect::<io::Result<Vec<_>>>()?;
                    if ancestors.len() > 32
                        || ancestors.contains(&id)
                        || position != (epoch.clone(), revision)
                    {
                        return Err(io::Error::other("invalid replication topology"));
                    }
                    let lineage = Lineage::parse(historical, &epoch)?;
                    if kind == b"FULL" {
                        self.full(epoch, revision, position, (ancestors, lineage, sources))?;
                        resumed = true;
                    } else {
                        if revision != applied
                            || history != epoch && !lineage.accepts(&history, applied)
                        {
                            return Err(io::Error::other("invalid replication resume point"));
                        }
                        let mut engine = self.db.lock();
                        self.check(&engine)?;
                        for (db, source) in engine.dbs.iter_mut().zip(sources) {
                            db.set_source(source, false);
                        }
                        engine.replication.lineage = lineage;
                        engine.replication.epoch = epoch.clone();
                        let link = engine.replication.upstream.as_mut().unwrap();
                        link.ancestors = ancestors;
                        link.epoch = epoch;
                        link.origin = Some(position);
                        link.connected = true;
                        link.partial_syncs += 1;
                        resumed = true;
                        engine.replication.notify_readers();
                        engine.replication.wake();
                    }
                }
                (b"DELTA", [history, bytes @ ..]) => {
                    let record_history = history.bytes()?.clone();
                    validate_epoch(&record_history)?;
                    let changes = match bytes {
                        [Value::Bytes(data)] => read_batch(data.as_ref())?,
                        [] => read_batch(Chunks {
                            connection: self,
                            current: Bytes::new(),
                            end: false,
                        })?,
                        _ => return Err(io::Error::other("invalid replication delta")),
                    };
                    self.delta(epoch, revision, position, changes, record_history)?;
                }
                (b"IDLE", []) if epoch == history && revision == applied => {
                    let mut engine = self.db.lock();
                    self.check(&engine)?;
                    let link = engine.replication.upstream.as_mut().unwrap();
                    let advanced = !link.connected || link.origin.as_ref() != Some(&position);
                    link.connected = true;
                    link.origin = Some(position);
                    if advanced {
                        engine.replication.notify_readers();
                    }
                    engine.replication.wake();
                    let link = engine.replication.upstream.as_mut().unwrap();
                    if !resumed {
                        link.partial_syncs += 1;
                        resumed = true;
                    }
                    drop(engine);
                    std::thread::sleep(Duration::from_millis(12));
                }
                _ => return Err(io::Error::other("invalid replication response")),
            }
        }
    }
}

pub(in crate::server) async fn supervise(
    db: Shared,
    config: ReplicaConfig,
    mut stop: watch::Receiver<bool>,
) {
    let mut changes = db.lock().replication.updates.subscribe();
    loop {
        if *stop.borrow() {
            break;
        }
        let target = {
            let engine = db.lock();
            engine.replication.upstream.as_ref().map(|link| {
                let mut settings = config.clone();
                let key_pass = engine.admin.replica_login(&mut settings);
                (
                    link.host.clone(),
                    link.port,
                    engine.replication.generation,
                    settings,
                    key_pass,
                    engine.listener_port(),
                )
            })
        };
        if let Some((host, peer_port, generation, settings, key_pass, port)) = target {
            let (shared, shutdown) = (db.clone(), stop.clone());
            let result = tokio::task::spawn_blocking(move || {
                let peer = Peer::connect(
                    &host,
                    peer_port,
                    &settings,
                    key_pass.as_ref().map(|p| p.as_slice()),
                )?;
                Connection {
                    db: shared,
                    generation,
                    stop: shutdown,
                    peer,
                }
                .run(port)
            })
            .await;
            if let Some(link) = db.lock().replication.upstream.as_mut() {
                let was_up = std::mem::take(&mut link.connected);
                if was_up
                    && !*stop.borrow()
                    && let Ok(Err(error)) = result
                {
                    eprintln!("replica link closed: {error}");
                }
            }
            if *stop.borrow() {
                break;
            }
            tokio::select! {_=tokio::time::sleep(Duration::from_millis(250))=>{},_=changes.changed()=>{},_=stop.changed()=>{}}
        } else {
            tokio::select! {_=changes.changed()=>{},_=stop.changed()=>{}}
        }
    }
}
