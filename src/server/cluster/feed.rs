use super::*;
use bincode::Options;
use db::Object;

type Rows = Vec<(Bytes, Option<Object>)>;
const EPOCH: &[u8] = b"cdc1.epoch";
const VERSION: &[u8] = b"cdc2.key:";
const INITIALIZED: &[u8] = b"cdc2.ready";
const FLOOR: &[u8] = b"cdc1.floor";
const LAST: &[u8] = b"cdc1.decision";
const BATCH: &[u8] = b"cdc1.batch:";
const MAX_BYTES: usize = 32 << 20;
const MAX_BATCHES: usize = 8192;

fn store(db: &mut Db, key: Bytes, value: Bytes) {
    db.store(&key, Object::string(value), None);
}

fn value(db: &Db, key: &[u8]) -> io::Result<Option<Bytes>> {
    db.data
        .entries
        .get(key)
        .map(|e| match &e.value {
            Object::String(bytes) => bytes.read().map_err(io::Error::other),
            _ => Err(io::Error::other("invalid cluster feed metadata type")),
        })
        .transpose()
}

pub(super) fn version(db: &Db, key: &[u8]) -> io::Result<u64> {
    value(db, &[VERSION, key].concat())?
        .map(|v| number(&v))
        .transpose()
        .map(|n| n.unwrap_or(0))
}

pub(super) fn key_revision(engine: &Engine, key: &[u8]) -> io::Result<u64> {
    if !engine.dbs[0].data.entries.contains_key(key) {
        return Ok(0);
    }
    let rev = version(&engine.dbs[RECEIPT_DB], key)?;
    if rev == 0 {
        return Err(io::Error::other("live cluster key has no revision"));
    }
    Ok(rev)
}

pub(super) fn set_version(db: &mut Db, key: &[u8], revision: Option<u64>) {
    let stamp = Bytes::from([VERSION, key].concat());
    if let Some(rev) = revision {
        store(db, stamp, Bytes::copy_from_slice(&rev.to_be_bytes()));
    } else {
        db.delete(&stamp);
    }
}

fn initialize_versions(shards: &[Arc<Mutex<Engine>>], latest: &mut u64) -> io::Result<()> {
    let pending: Vec<_> = shards
        .iter()
        .filter(|shard| {
            !shard.lock().dbs[RECEIPT_DB]
                .data
                .entries
                .contains_key(INITIALIZED)
        })
        .collect();
    if pending.is_empty() {
        return Ok(());
    }
    let mut known = std::collections::HashMap::<Bytes, u64>::new();
    for shard in shards {
        for (revision, bytes) in &shard.lock().cluster_log.batches {
            for (key, _) in decode(bytes)? {
                let old = known.entry(key).or_default();
                *old = (*old).max(*revision);
            }
        }
    }
    if *latest == 0
        && pending
            .iter()
            .any(|shard| !shard.lock().dbs[0].data.entries.is_empty())
    {
        let mut e = shards[0].lock();
        *latest = 1;
        e.cluster_log.dropped = 1;
        store(
            &mut e.dbs[RECEIPT_DB],
            Bytes::from_static(FLOOR),
            Bytes::copy_from_slice(&1u64.to_be_bytes()),
        );
        e.commit_journal()?;
        e.sync_journal()?;
    }
    for shard in pending {
        let mut e = shard.lock();
        let entries = e.dbs[0].data.entries.clone();
        for key in entries.keys() {
            let rev = known.get(key).copied().unwrap_or(*latest);
            set_version(&mut e.dbs[RECEIPT_DB], key, Some(rev));
        }
        store(
            &mut e.dbs[RECEIPT_DB],
            Bytes::from_static(INITIALIZED),
            Bytes::from_static(b"1"),
        );
        e.commit_journal()?;
        e.sync_journal()?;
    }
    Ok(())
}

fn batch_key(revision: u64) -> Bytes {
    [BATCH, &revision.to_be_bytes()].concat().into()
}

fn number(input: &[u8]) -> io::Result<u64> {
    Ok(u64::from_be_bytes(input.try_into().map_err(|_| {
        io::Error::other("invalid cluster revision")
    })?))
}

pub(super) fn recorded(db: &Db, id: &[u8; 16]) -> bool {
    matches!(value(db, LAST), Ok(Some(v)) if v.as_ref() == id)
}

pub(super) fn mark(db: &mut Db, id: &[u8; 16]) {
    store(db, Bytes::from_static(LAST), Bytes::copy_from_slice(id));
}

fn decode(bytes: &[u8]) -> io::Result<Rows> {
    persist::codec()
        .with_limit(MAX_BYTES as u64)
        .deserialize(bytes)
        .map_err(io::Error::other)
}

pub(super) fn reply(bytes: &[u8]) -> io::Result<Reply> {
    Ok(Reply::Map(
        decode(bytes)?
            .into_iter()
            .map(|(k, v)| (Reply::Bulk(k), v.map_or(Reply::Null, |obj| obj.reply())))
            .collect(),
    ))
}

pub(super) fn restore(nodes: &[Node]) -> io::Result<(Bytes, u64)> {
    let mut epoch: Option<Bytes> = None;
    let mut latest = 0;
    let mut used = HashSet::new();
    let shards: Vec<_> = nodes
        .iter()
        .map(|n| {
            n.engine
                .upgrade()
                .ok_or_else(|| io::Error::other("unavailable cluster shard"))
        })
        .collect::<io::Result<_>>()?;
    for shard in &shards {
        let mut e = shard.lock();
        let db = &e.dbs[RECEIPT_DB];
        if let Some(id) = value(db, EPOCH)? {
            if id.len() != 32
                || !id.iter().all(u8::is_ascii_hexdigit)
                || epoch.as_ref().is_some_and(|old| old != &id)
            {
                return Err(io::Error::other("cluster shard history epoch mismatch"));
            }
            epoch = Some(id);
        }
        let mut history = History::default();
        if let Some(raw) = value(db, FLOOR)? {
            history.dropped = number(&raw)?;
        }
        let mut batches = Vec::new();
        for (key, entry) in &db.data.entries {
            let Some(suffix) = key.strip_prefix(BATCH) else {
                continue;
            };
            let rev = number(suffix)?;
            let Object::String(bytes) = &entry.value else {
                return Err(io::Error::other("invalid cluster batch"));
            };
            let bytes = bytes.read().map_err(io::Error::other)?;
            if rev <= history.dropped || !used.insert(rev) {
                return Err(io::Error::other("inconsistent cluster revision"));
            }
            decode(&bytes)?;
            history.bytes += bytes.len();
            batches.push((rev, bytes));
        }
        if history.bytes > MAX_BYTES || batches.len() > MAX_BATCHES {
            return Err(io::Error::other("cluster history exceeds retention limit"));
        }
        batches.sort_unstable_by_key(|(rev, _)| *rev);
        history.batches = batches.into();
        latest = latest.max(
            history
                .batches
                .back()
                .map_or(history.dropped, |(rev, _)| *rev),
        );
        e.cluster_log = history;
    }
    let epoch = match epoch {
        Some(id) => id,
        None => {
            let mut entropy = [0; 16];
            getrandom::fill(&mut entropy).map_err(io::Error::other)?;
            format!("{:032x}", u128::from_be_bytes(entropy)).into()
        }
    };
    for shard in &shards {
        let mut e = shard.lock();
        if value(&e.dbs[RECEIPT_DB], EPOCH)?.is_none() {
            store(
                &mut e.dbs[RECEIPT_DB],
                Bytes::from_static(EPOCH),
                epoch.clone(),
            );
            e.commit_journal()?;
            e.sync_journal()?;
        }
    }
    initialize_versions(&shards, &mut latest)?;
    Ok((epoch, latest))
}

impl Engine {
    pub(in crate::server) fn record_cluster_batch(&mut self) -> io::Result<bool> {
        let Some(local) = self.cluster.clone() else {
            return Ok(false);
        };
        let db = &mut self.dbs[0];
        let keys = db
            .cluster_keys
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default();
        let changes = keys
            .into_iter()
            .filter_map(|key| {
                db.journal_keys
                    .as_ref()?
                    .get(&key)
                    .map(|row| (key, row.value.clone()))
            })
            .collect::<Rows>();
        if changes.is_empty() {
            return Ok(false);
        }
        let mut changes = changes;
        let revision = self.stage_cluster_batch(&local.state, &mut changes)?;
        for (key, value) in &changes {
            set_version(
                &mut self.dbs[RECEIPT_DB],
                key,
                value.as_ref().map(|_| revision),
            );
        }
        Ok(true)
    }

    pub(super) fn stage_cluster_batch(
        &mut self,
        state: &State,
        rows: &mut Rows,
    ) -> io::Result<u64> {
        rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let length = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .serialized_size(&rows)
            .map_err(io::Error::other)?;
        let batch = if length <= MAX_BYTES as u64 {
            Some(Bytes::from(
                persist::codec()
                    .serialize(&rows)
                    .map_err(io::Error::other)?,
            ))
        } else {
            None
        };
        let rev = state
            .sequence
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < i64::MAX as u64).then(|| n + 1)
            })
            .map_err(|_| io::Error::other("cluster revision exhausted"))?
            + 1;
        let db = &mut self.dbs[RECEIPT_DB];
        let history = &mut self.cluster_log;
        let prior = history.dropped;
        if let Some(bytes) = batch {
            history.bytes += bytes.len();
            store(db, batch_key(rev), bytes.clone());
            history.batches.push_back((rev, bytes));
        } else {
            history.dropped = rev;
        }
        while history.bytes > MAX_BYTES
            || history.batches.len() > MAX_BATCHES
            || history
                .batches
                .front()
                .is_some_and(|(old, _)| *old <= history.dropped)
        {
            let (old, bytes) = history.batches.pop_front().unwrap();
            db.delete(&batch_key(old));
            history.bytes -= bytes.len();
            history.dropped = history.dropped.max(old);
        }
        if history.dropped != prior {
            store(
                db,
                Bytes::from_static(FLOOR),
                Bytes::copy_from_slice(&history.dropped.to_be_bytes()),
            );
        }
        Ok(rev)
    }
}
