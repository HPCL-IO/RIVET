use super::{
    Config, Engine, Op,
    db::{Db, Object},
    encryption::{Decoder, Encoder, Key, ciphertext_size},
    persist,
};
use bincode::Options;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::Path,
    str::FromStr,
};

mod rewrite;
pub(super) use rewrite::RewriteState;

const MAGIC: &[u8; 8] = b"RIVETJL\x01";
const ENCRYPTED: &[u8; 8] = b"RIVETJL\x02";

#[derive(Clone)]
struct FrameKey {
    file_id: [u8; 16],
    key: Key,
}

impl FrameKey {
    fn context(&self, revision: u64) -> [u8; 32] {
        let mut context = [0u8; 32];
        context[..8].copy_from_slice(ENCRYPTED);
        context[8..24].copy_from_slice(&self.file_id);
        context[24..].copy_from_slice(&revision.to_be_bytes());
        context
    }
}

impl Engine {
    pub(super) fn backup_chunk(&mut self, args: &[Bytes]) -> io::Result<super::Reply> {
        use super::{Reply, db::integer};
        let token = self.dbs[0].epoch();
        let log = self
            .journal
            .as_mut()
            .ok_or_else(|| io::Error::other("journal is disabled"))?;
        let size = log.file.metadata()?.len();
        match args {
            [] => Ok(Reply::Array(vec![
                Reply::Bulk(token.clone()),
                Reply::Int(log.revision.try_into().map_err(invalid)?),
                Reply::Int(size.try_into().map_err(invalid)?),
            ])),
            [id, start, count] if id == token => {
                let start = u64::try_from(integer(start).map_err(invalid)?).map_err(invalid)?;
                let count = u64::try_from(integer(count).map_err(invalid)?).map_err(invalid)?;
                if count > 4 * 1024 * 1024 || start > size || count > size - start {
                    return Err(invalid("range exceeds journal or 4 MiB read limit"));
                }
                let mut bytes = vec![0; count as usize];
                let read = log
                    .file
                    .seek(SeekFrom::Start(start))
                    .and_then(|_| log.file.read_exact(&mut bytes));
                if let Err(e) = log.file.seek(SeekFrom::End(0)) {
                    return Err(self.journal_failure(e));
                }
                read?;
                Ok(Reply::Bulk(bytes.into()))
            }
            [_, _, _] => Err(invalid("journal source changed during backup")),
            _ => Err(invalid("expected RVBACKUP or RVBACKUP token offset count")),
        }
    }
    pub(super) fn journal_ok(&self) -> io::Result<()> {
        match &self.journal_error {
            Some(message) => Err(io::Error::other(message.clone())),
            None => Ok(()),
        }
    }

    fn journal_failure(&mut self, error: io::Error) -> io::Error {
        if let Some(cluster) = &self.cluster {
            cluster.halt();
        }
        let message = format!("journal I/O failure: {error}");
        self.journal_error = Some(message.clone());
        io::Error::other(message)
    }

    pub(super) fn local_commits(&self) -> bool {
        self.journal.is_none()
            && self.cluster.is_none()
            && self.admin.memory_limit().0 == 0
            && self.replication.upstream.is_none()
            && self.dbs[0].replica_keys.is_none()
            && self.dbs[super::triggers::TRIGGER_DB]
                .data
                .entries
                .is_empty()
            && !self.tracking.enabled()
            && self.admin.notification_flags().is_empty()
    }

    pub(super) fn commit_local(&mut self, db: usize) -> bool {
        let revision = self.dbs[db].data.revision;
        if !self.replication.record_local_revision(db, revision) {
            return false;
        }
        self.trigger_heads[db] = revision;
        true
    }

    pub(super) fn commit_request(
        &mut self,
        op: Op,
        db: usize,
        completed: &mut super::blocking::Completed,
    ) -> io::Result<Option<u64>> {
        if completed.is_empty()
            && super::transactions::single_db_operation(op)
            && self.local_commits()
            && self.commit_local(db)
        {
            self.replication.wake();
            return Ok(None);
        }
        self.commit_waiters(completed)
    }

    pub(super) fn commit_journal(&mut self) -> io::Result<Option<u64>> {
        self.commit_waiters(&mut Vec::new())
    }

    pub(super) fn publish_waiters(
        &mut self,
        completed: &mut super::blocking::Completed,
    ) -> io::Result<Option<u64>> {
        let result = self.commit_waiters(completed);
        if result.is_err() {
            for (tx, _) in completed.drain(..) {
                let _ = tx.send((super::Reply::error("MISCONF commit failed"), 0));
            }
        }
        result
    }

    pub(super) fn commit_waiters(
        &mut self,
        completed: &mut super::blocking::Completed,
    ) -> io::Result<Option<u64>> {
        self.journal_ok()?;
        self.capture_triggers()?;
        let cluster_write = self
            .record_cluster_batch()
            .map_err(|e| self.journal_failure(e))?;
        let now = self.now();
        let committed = if let Some(log) = self.journal.as_mut() {
            match log.append(&mut self.dbs, now) {
                Ok(changed) => changed.then_some(log.revision),
                Err(e) => return Err(self.journal_failure(e)),
            }
        } else {
            None
        };
        self.replication.record(&mut self.dbs);
        self.replication.wake();
        if cluster_write {
            self.sync_journal()?;
        }
        for (tx, reply) in completed.drain(..) {
            let _ = tx.send((reply, committed.unwrap_or(0)));
        }
        self.publish_invalidations(self.tracking_writer);
        self.publish_key_events();
        Ok(committed)
    }

    pub(super) fn sync_journal(&mut self) -> io::Result<()> {
        self.journal_ok()?;
        if let Some(log) = self.journal.as_mut()
            && let Err(e) = log.sync()
        {
            return Err(self.journal_failure(e));
        }
        if let (Some(log), Some(link)) = (&self.journal, &mut self.replication.upstream)
            && link.journal_at.is_some_and(|needed| log.synced >= needed)
        {
            link.durable = Some(link.applied);
        }
        Ok(())
    }

    pub(super) fn wait_args(
        a: &[Bytes],
    ) -> Result<(bool, u64, Option<std::time::Instant>), &'static str> {
        use super::db::integer;
        let [local, replicas, timeout] = a else {
            return Err(super::db::ARITY);
        };
        let local = match integer(local)? {
            0 => false,
            1 => true,
            _ => return Err("ERR numlocal must be 0 or 1"),
        };
        let replicas = integer(replicas)?
            .try_into()
            .map_err(|_| "ERR negative replica count")?;
        let timeout = integer(timeout)?
            .try_into()
            .map_err(|_| "ERR negative timeout")?;
        let end = if timeout == 0 {
            None
        } else {
            Some(
                std::time::Instant::now()
                    .checked_add(std::time::Duration::from_millis(timeout))
                    .ok_or("ERR timeout out of range")?,
            )
        };
        Ok((local, replicas, end))
    }

    pub(super) fn locally_synced(&self, revision: u64) -> bool {
        self.journal
            .as_ref()
            .is_some_and(|log| log.synced >= revision)
            && !self.dbs.iter().any(Db::journal_dirty)
    }
    pub(super) fn acknowledgements(&self, revision: u64, replica_revision: u64) -> super::Reply {
        super::Reply::Array(vec![
            super::Reply::Int(i64::from(self.locally_synced(revision))),
            super::Reply::Int(self.replication.count(replica_revision, true)),
        ])
    }
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fsync {
    Always,
    #[default]
    Everysec,
    No,
}

impl FromStr for Fsync {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        match value {
            "always" => Ok(Self::Always),
            "everysec" => Ok(Self::Everysec),
            "no" => Ok(Self::No),
            _ => Err(io::Error::other("expected always, everysec or no")),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Effect {
    db: u8,
    key: Bytes,
    value: Option<Object>,
    expires: Option<i64>,
}

impl Effect {
    fn read(db: &Db, index: usize, key: &Bytes) -> Self {
        Self {
            db: index as u8,
            key: key.clone(),
            value: db.data.entries.get(key).map(|v| v.value.clone()),
            expires: db.deadlines.get(key).copied(),
        }
    }
}

struct HashIo<T> {
    io: T,
    hash: Sha1,
}

impl<T: Write> Write for HashIo<T> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.io.write(bytes)?;
        self.hash.update(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.io.flush()
    }
}

pub(super) fn runtime_path(cfg: &Config) -> io::Result<Option<std::path::PathBuf>> {
    let (Some(snapshot), None) = (&cfg.snapshot, &cfg.journal) else {
        return Ok(None);
    };
    let mut name = snapshot.as_os_str().to_owned();
    name.push(".appendonly.rvlog");
    let path = std::path::PathBuf::from(name);
    for other in [snapshot]
        .into_iter()
        .chain(&cfg.acl_file)
        .chain(&cfg.config_file)
        .chain(&cfg.audit_log)
        .chain(&cfg.storage_key_file)
    {
        persist::separate(other, &path)?;
    }
    if path.is_symlink() {
        return Err(invalid("runtime journal cannot be a symbolic link"));
    }
    Ok(Some(path))
}

impl Engine {
    pub(super) fn appendonly(&mut self, enabled: bool) -> Result<(), &'static str> {
        if self.journal.is_some() == enabled {
            return Ok(());
        }
        let path = self
            .runtime_log
            .clone()
            .ok_or("ERR appendonly requires RIVET_SNAPSHOT without a fixed RIVET_JOURNAL")?;
        if self.cluster.is_some()
            || self.tenant_rate.is_some()
            || self.replication.upstream.is_some()
            || self.snapshot_job.is_some()
            || self.rewrite.in_progress()
            || self.dbs.iter().any(|d| d.in_transaction())
        {
            return Err(
                "ERR cannot change appendonly during active persistence, replication or a transaction",
            );
        }
        if enabled {
            self.journal = Some(
                Journal::open_inner(&path, self.runtime_fsync, self, true)
                    .map_err(|_| "ERR could not create appendonly journal")?,
            );
        } else {
            // The snapshot must be durable before retiring the runtime log.
            self.sync_journal()
                .and_then(|()| self.save())
                .map_err(|_| "ERR could not checkpoint the appendonly journal")?;
            std::fs::remove_file(&path).map_err(|_| "ERR could not retire appendonly journal")?;
            self.journal = None;
            for db in &mut self.dbs {
                db.journal_keys = None;
            }
            if let Err(error) = persist::sync_directory(persist::parent(&path)) {
                self.journal_failure(error);
                return Err("ERR could not sync the journal directory");
            }
        }
        Ok(())
    }

    pub(super) fn replay_debug_log(&mut self, target: &mut Engine) -> io::Result<()> {
        self.sync_journal()?;
        target.storage_key = self.storage_key.clone();
        let Some(log) = self.journal.as_mut() else {
            return self.rewrite.load(target);
        };
        log.file.rewind()?;
        let loaded = replay(&mut log.file, target, None);
        if let Err(error) = log.file.seek(SeekFrom::End(0)) {
            return Err(self.journal_failure(error));
        }
        let loaded = loaded?;
        if loaded.revision != log.revision || loaded.valid_end != log.file.metadata()?.len() {
            return Err(invalid("incomplete journal"));
        }
        Ok(())
    }
}

pub(super) struct Journal {
    file: File,
    _lock: File,
    pub policy: Fsync,
    pub revision: u64,
    pub synced: u64,
    encryption: Option<FrameKey>,
}

impl Journal {
    pub fn open(path: &Path, policy: Fsync, engine: &mut Engine) -> io::Result<Self> {
        Self::open_inner(path, policy, engine, false)
    }

    fn open_inner(path: &Path, policy: Fsync, engine: &mut Engine, live: bool) -> io::Result<Self> {
        let lock = persist::lock(path)?;
        let (file, revision, encryption) = match File::options().read(true).write(true).open(path) {
            Ok(_) if live => return Err(invalid("runtime journal already exists")),
            Ok(mut file) => {
                file.try_lock().map_err(io::Error::other)?;
                let result = replay(&mut file, engine, None)?;
                if file.metadata()?.len() != result.valid_end {
                    file.set_len(result.valid_end)?;
                }
                file.sync_all()?;
                file.seek(SeekFrom::End(0))?;
                (file, result.revision, result.encryption)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if !live && let Some(snapshot) = engine.snapshot.clone() {
                    persist::load(&snapshot, engine)?;
                }
                let parent = persist::parent(path);
                let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
                tmp.as_file().try_lock().map_err(io::Error::other)?;
                let encryption = write_header(tmp.as_file_mut(), engine.storage_key.as_ref())?;
                let baseline = || {
                    engine.dbs.iter().enumerate().flat_map(|(i, db)| {
                        db.data
                            .entries
                            .keys()
                            .map(move |key| Effect::read(db, i, key))
                    })
                };
                write_frame(
                    tmp.as_file_mut(),
                    0,
                    engine.now(),
                    baseline,
                    encryption.as_ref(),
                )?;
                tmp.as_file().sync_all()?;
                let file = tmp.persist_noclobber(path).map_err(|e| e.error)?;
                persist::sync_directory(parent)?;
                (file, 0, encryption)
            }
            Err(e) => return Err(e),
        };
        for db in &mut engine.dbs {
            db.journal_keys = Some(Default::default());
        }
        Ok(Self {
            file,
            _lock: lock,
            policy,
            revision,
            synced: revision,
            encryption,
        })
    }

    pub fn append(&mut self, dbs: &mut [Db], now: i64) -> io::Result<bool> {
        if !dbs.iter().any(Db::journal_dirty) {
            return Ok(false);
        }
        let revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("journal revision exhausted"))?;
        let effects = || {
            dbs.iter().enumerate().flat_map(|(i, db)| {
                db.journal_keys
                    .iter()
                    .flatten()
                    .map(move |(key, effect)| Effect {
                        db: i as u8,
                        key: key.clone(),
                        value: effect.value.clone(),
                        expires: effect.expires,
                    })
            })
        };
        write_frame(
            &mut self.file,
            revision,
            now,
            effects,
            self.encryption.as_ref(),
        )?;
        self.revision = revision;
        if self.policy == Fsync::Always {
            self.sync()?;
        }
        for db in dbs {
            if let Some(keys) = &mut db.journal_keys {
                keys.clear();
            }
        }
        Ok(true)
    }

    pub fn sync(&mut self) -> io::Result<()> {
        if self.synced < self.revision {
            self.file.sync_all()?;
            self.synced = self.revision;
        }
        Ok(())
    }
}

fn invalid(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

fn write_header(file: &mut File, key: Option<&Key>) -> io::Result<Option<FrameKey>> {
    if let Some(key) = key {
        let mut file_id = [0u8; 16];
        getrandom::fill(&mut file_id).map_err(io::Error::other)?;
        file.write_all(ENCRYPTED)?;
        file.write_all(&file_id)?;
        Ok(Some(FrameKey {
            file_id,
            key: key.clone(),
        }))
    } else {
        file.write_all(MAGIC)?;
        Ok(None)
    }
}

fn write_frame<I>(
    file: &mut File,
    revision: u64,
    time: i64,
    effects: impl Fn() -> I,
    encryption: Option<&FrameKey>,
) -> io::Result<()>
where
    I: Iterator<Item = Effect>,
{
    let mut len = 16u64;
    for effect in effects() {
        let size = persist::codec().serialized_size(&effect).map_err(invalid)?;
        len = len
            .checked_add(size)
            .ok_or_else(|| invalid("journal frame too large"))?;
    }
    if encryption.is_some() {
        len = ciphertext_size(len)?;
    }
    let mut out = BufWriter::new(file);
    out.write_all(&len.to_be_bytes())?;
    out.write_all(&(!len).to_be_bytes())?;
    let mut sink = HashIo {
        io: &mut out,
        hash: Sha1::new(),
    };
    if let Some(key) = encryption {
        let context = key.context(revision);
        let mut encoder = Encoder::new(&mut sink, &key.key, &context)?;
        write_effects(&mut encoder, revision, time, effects())?;
        encoder.finish()?;
    } else {
        write_effects(&mut sink, revision, time, effects())?;
    }
    let checksum = sink.hash.finalize();
    out.write_all(&checksum)?;
    out.flush()
}

fn write_effects(
    mut sink: impl Write,
    revision: u64,
    time: i64,
    effects: impl Iterator<Item = Effect>,
) -> io::Result<()> {
    sink.write_all(&revision.to_be_bytes())?;
    sink.write_all(&time.to_be_bytes())?;
    for effect in effects {
        persist::codec()
            .serialize_into(&mut sink, &effect)
            .map_err(invalid)?;
    }
    Ok(())
}

struct Replayed {
    revision: u64,
    time: i64,
    valid_end: u64,
    encryption: Option<FrameKey>,
}

fn replay(file: &mut File, engine: &mut Engine, target: Option<u64>) -> io::Result<Replayed> {
    let size = file.metadata()?.len();
    let mut input = BufReader::new(file);
    let mut word = [0; 8];
    input.read_exact(&mut word)?;
    let encryption = match (&word, &engine.storage_key) {
        (MAGIC, None) => None,
        (ENCRYPTED, Some(key)) => {
            let mut file_id = [0u8; 16];
            input.read_exact(&mut file_id)?;
            Some(FrameKey {
                file_id,
                key: key.clone(),
            })
        }
        (MAGIC | ENCRYPTED, _) => {
            return Err(invalid(
                "journal encryption setting does not match storage key",
            ));
        }
        _ => return Err(invalid("invalid journal header")),
    };
    let mut offset = input.stream_position()?;
    let mut next = 0u64;
    let mut last = None;
    while size - offset >= 16 {
        input.read_exact(&mut word)?;
        let len = u64::from_be_bytes(word);
        input.read_exact(&mut word)?;
        if u64::from_be_bytes(word) != !len || len < 16 {
            return Err(invalid("invalid journal frame length"));
        }
        let length = len
            .checked_add(36)
            .ok_or_else(|| invalid("journal frame too large"))?;
        if length > size - offset {
            break;
        }
        let mut hash = Sha1::new();
        io::copy(&mut (&mut input).take(len), &mut hash)?;
        let mut expected = [0; 20];
        input.read_exact(&mut expected)?;
        if hash.finalize()[..] != expected {
            return Err(invalid("invalid journal frame checksum"));
        }
        input.seek(SeekFrom::Start(offset + 16))?;
        let source = (&mut input).take(len);
        let time = if let Some(key) = &encryption {
            let context = key.context(next);
            let decoder = Decoder::new(source, len, &key.key, &context)?;
            read_effects(decoder, engine, next)?
        } else {
            read_effects(source, engine, next)?
        };
        let revision = next;
        input.seek_relative(20)?;
        offset += length;
        last = Some(Replayed {
            revision,
            time,
            valid_end: offset,
            encryption: encryption.clone(),
        });
        if target == Some(revision) {
            break;
        }
        next = next
            .checked_add(1)
            .ok_or_else(|| invalid("journal revision exhausted"))?;
    }
    let result = last.ok_or_else(|| invalid("missing journal baseline"))?;
    if target.is_some_and(|t| t != result.revision) {
        return Err(invalid("journal revision is unavailable"));
    }
    Ok(result)
}

fn read_effects(source: impl Read, engine: &mut Engine, next: u64) -> io::Result<i64> {
    let mut word = [0u8; 8];
    let mut body = BufReader::new(source);
    body.read_exact(&mut word)?;
    let revision = u64::from_be_bytes(word);
    if revision != next {
        return Err(invalid("unexpected journal revision"));
    }
    body.read_exact(&mut word)?;
    let time = i64::from_be_bytes(word);
    while !body.fill_buf()?.is_empty() {
        let effect: Effect = persist::codec()
            .deserialize_from(&mut body)
            .map_err(invalid)?;
        let db = engine
            .dbs
            .get_mut(effect.db as usize)
            .ok_or_else(|| invalid("invalid journal database"))?;
        match effect.value {
            Some(value) => db.store(&effect.key, value, effect.expires),
            None if effect.expires.is_none() => {
                db.delete(&effect.key);
            }
            None => return Err(invalid("deadline on deleted journal key")),
        }
    }
    Ok(time)
}

pub fn recover_journal(journal: &Path, revision: u64, output: &Path) -> io::Result<()> {
    recover_with_key(journal, revision, output, None)
}

pub fn recover_with_key(
    journal: &Path,
    revision: u64,
    output: &Path,
    key_file: Option<&Path>,
) -> io::Result<()> {
    let _reader = persist::lock(journal)?;
    let _target = persist::lock(output)?;
    let mut engine = Engine::new(&Config {
        storage_key_file: key_file.map(Path::to_path_buf),
        ..Default::default()
    })?;
    let mut file = File::open(journal)?;
    file.try_lock_shared().map_err(io::Error::other)?;
    let result = replay(&mut file, &mut engine, Some(revision))?;
    persist::write_snapshot(output, &mut engine, result.time, false)
}
