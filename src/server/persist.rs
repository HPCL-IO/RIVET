use super::{
    Engine,
    db::Object,
    encryption::{Decoder, Encoder, Key},
};
use bincode::Options;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

#[derive(Serialize, Deserialize)]
struct Row {
    db: u8,
    key: Bytes,
    object: Object,
    expires: Option<i64>,
}
const HEADER: &[u8] = b"RIVETDB\x01";
const ENCRYPTED: &[u8] = b"RIVETDB\x02";
fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    name.into()
}
pub(super) fn separate(snapshot: &Path, journal: &Path) -> io::Result<()> {
    fn resolve(path: &Path) -> io::Result<PathBuf> {
        match path.canonicalize() {
            Ok(path) => Ok(path),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(parent(path).canonicalize()?.join(
                path.file_name()
                    .ok_or_else(|| invalid("invalid persistence path"))?,
            )),
            Err(e) => Err(e),
        }
    }
    fn same(a: &Path, b: &Path) -> bool {
        #[cfg(windows)]
        {
            a.to_string_lossy().to_lowercase() == b.to_string_lossy().to_lowercase()
        }
        #[cfg(not(windows))]
        {
            a == b
        }
    }
    let log = [resolve(journal)?, resolve(&lock_path(journal))?];
    for file in [resolve(snapshot)?, resolve(&lock_path(snapshot))?] {
        if log.iter().any(|j| same(j, &file)) {
            return Err(invalid(
                "journal and snapshot require distinct data and lock files",
            ));
        }
    }
    Ok(())
}
pub(super) fn lock(path: &Path) -> io::Result<File> {
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path(path))?;
    file.try_lock()
        .map_err(|e| io::Error::other(format!("cannot lock snapshot {}: {e}", path.display())))?;
    Ok(file)
}
pub(super) fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(if super::redis_compat() {
            (1 << 30) + (1 << 20)
        } else {
            256 << 20
        })
}
fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}
pub(super) fn save(path: &Path, engine: &mut Engine) -> io::Result<()> {
    let now = engine.now();
    write_snapshot(path, engine, now, true)
}
pub(super) fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
pub(super) fn sync_directory(_parent: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(_parent)?.sync_all()?;
    Ok(())
}
pub(super) fn write_snapshot(
    path: &Path,
    engine: &mut Engine,
    now: i64,
    replace: bool,
) -> io::Result<()> {
    let snapshot = Snapshot::capture(engine, now);
    snapshot.write(path, replace)?;
    engine.saved_changes = snapshot.changes;
    engine.lastsave = now / 1000;
    Ok(())
}

struct SnapshotDb {
    entries: super::db::entries::Entries,
    deadlines: imbl::HashMap<Bytes, i64>,
}

pub(super) struct Snapshot {
    delay: Option<std::sync::Arc<std::sync::atomic::AtomicI32>>,
    dbs: Vec<SnapshotDb>,
    key: Option<Key>,
    now: i64,
    changes: u128,
}

impl Snapshot {
    pub(super) fn capture(engine: &Engine, now: i64) -> Self {
        let dbs = engine
            .dbs
            .iter()
            .map(|db| SnapshotDb {
                entries: db.data.entries.clone(),
                deadlines: db.deadlines.clone(),
            })
            .collect();
        Self {
            dbs,
            delay: None,
            key: engine.storage_key.clone(),
            now,
            changes: engine.total_changes(),
        }
    }

    pub(super) fn for_replication(engine: &Engine, now: i64) -> Self {
        let mut snapshot = Self::capture(engine, now);
        snapshot.dbs[super::cluster::RECEIPT_DB].entries.clear();
        snapshot.dbs[super::cluster::RECEIPT_DB].deadlines.clear();
        snapshot
    }

    fn write(&self, path: &Path, replace: bool) -> io::Result<()> {
        let parent = parent(path);
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        {
            let mut out = BufWriter::new(&mut tmp);
            if let Some(key) = &self.key {
                out.write_all(ENCRYPTED)?;
                let mut encoder = Encoder::new(out, key, ENCRYPTED)?;
                self.write_rows(&mut encoder)?;
                encoder.finish()?;
            } else {
                out.write_all(HEADER)?;
                self.write_rows(&mut out)?;
                out.flush()?;
            }
        }
        tmp.as_file().sync_all()?;
        if replace {
            tmp.persist(path)
        } else {
            tmp.persist_noclobber(path)
        }
        .map_err(|e| e.error)?;
        sync_directory(parent)
    }
    pub(super) fn write_rows(&self, mut out: impl Write) -> io::Result<()> {
        let count: usize = self
            .dbs
            .iter()
            .map(|db| {
                db.entries.len() - db.deadlines.values().filter(|at| **at <= self.now).count()
            })
            .sum();
        out.write_all(&(count as u64).to_be_bytes())?;
        for (index, db) in self.dbs.iter().enumerate() {
            for (key, entry) in &db.entries {
                let expires = db.deadlines.get(key).copied();
                if expires.is_some_and(|at| at <= self.now) {
                    continue;
                }
                let row = Row {
                    db: index as u8,
                    key: key.clone(),
                    object: entry.value.clone(),
                    expires,
                };
                codec().serialize_into(&mut out, &row).map_err(invalid)?;
                if let Some(delay) = &self.delay {
                    let started = std::time::Instant::now();
                    loop {
                        let value = delay.load(std::sync::atomic::Ordering::Relaxed);
                        let micros = if value < 0 {
                            use std::hash::{BuildHasher, RandomState};
                            u64::from(
                                RandomState::new()
                                    .hash_one(key)
                                    .is_multiple_of(u64::from(value.unsigned_abs())),
                            )
                        } else {
                            value as u64
                        };
                        let interval = std::time::Duration::from_micros(micros);
                        let remaining = interval.saturating_sub(started.elapsed());
                        if remaining.is_zero() {
                            break;
                        }
                        std::thread::sleep(remaining.min(std::time::Duration::from_millis(25)));
                    }
                }
            }
        }
        Ok(())
    }
}

pub(super) type SnapshotJob = tokio::sync::watch::Receiver<Option<Result<(i64, u128), String>>>;

impl Engine {
    pub(super) fn total_changes(&self) -> u128 {
        self.replaced_changes
            + self
                .dbs
                .iter()
                .map(|db| u128::from(db.data.revision).saturating_add_signed(db.dirty_adjustment))
                .sum::<u128>()
    }
    pub(super) fn reap_snapshot(&mut self) {
        if let Some(job) = &self.snapshot_job {
            if job.borrow().is_none() && job.has_changed().is_ok() {
                return;
            }
            let outcome = job.borrow().clone();
            match outcome {
                Some(Ok((time, changes))) => {
                    self.lastsave = time;
                    self.saved_changes = changes;
                    self.snapshot_ok = true;
                }
                Some(Err(_)) => self.snapshot_ok = false,
                None => self.snapshot_ok = false,
            }
            self.snapshot_job = None;
            self.start_scheduled_rewrite();
        }
    }

    pub(super) fn start_snapshot(
        &mut self,
    ) -> io::Result<tokio::sync::oneshot::Receiver<(super::Reply, u64)>> {
        self.journal_ok()?;
        self.reap_snapshot();
        if self.snapshot_job.is_some() {
            return Err(io::Error::other("background save already in progress"));
        }
        if self.rewrite.in_progress() {
            return Err(io::Error::other(
                "background append only file rewriting in progress",
            ));
        }
        let path = self
            .snapshot
            .clone()
            .ok_or_else(|| io::Error::other("snapshot path not configured"))?;
        let lock = self
            .snapshot_lock
            .as_ref()
            .ok_or_else(|| io::Error::other("snapshot lock missing"))?
            .try_clone()?;
        let mut snapshot = Snapshot::capture(self, self.now());
        if self
            .admin
            .snapshot_delay
            .load(std::sync::atomic::Ordering::Relaxed)
            != 0
        {
            snapshot.delay = Some(self.admin.snapshot_delay.clone());
        }
        let (complete, job) = tokio::sync::watch::channel(None);
        let (reply, client) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("snapshot-writer".into())
            .spawn(move || {
                let result = snapshot.write(&path, true);
                drop(lock);
                let (outcome, response) = match result {
                    Ok(()) => (
                        Ok((snapshot.now / 1000, snapshot.changes)),
                        super::Reply::ok(),
                    ),
                    Err(error) => {
                        eprintln!("snapshot write failed: {error}");
                        (
                            Err(error.to_string()),
                            super::Reply::Error(format!("ERR snapshot: {error}")),
                        )
                    }
                };
                complete.send_replace(Some(outcome));
                let _ = reply.send((response, 0));
            })?;
        self.snapshot_job = Some(job);
        self.admin.started_snapshot();
        Ok(client)
    }
}

pub fn encrypt_snapshot(source: &Path, output: &Path, key: &Path) -> io::Result<()> {
    let _source = lock(source)?;
    let _target = lock(output)?;
    let mut engine = Engine::new(&super::Config::default())?;
    File::open(source)?;
    load(source, &mut engine)?;
    engine.storage_key = Some(Key::load(key)?);
    let now = engine.now();
    write_snapshot(output, &mut engine, now, false)
}

pub(super) fn load(path: &Path, engine: &mut Engine) -> io::Result<()> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len();
    let mut input = BufReader::new(file);
    let mut h = [0; 8];
    input.read_exact(&mut h)?;
    let r: Box<dyn Read> = match (h.as_slice(), &engine.storage_key) {
        (HEADER, None) => Box::new(input),
        (ENCRYPTED, Some(key)) => Box::new(Decoder::new(input, len - 8, key, ENCRYPTED)?),
        (HEADER | ENCRYPTED, _) => {
            return Err(invalid(
                "snapshot encryption setting does not match storage key",
            ));
        }
        _ => return Err(invalid("invalid RIVET snapshot header")),
    };
    read_rows(r, engine)
}

pub(super) fn read_rows(mut r: impl Read, engine: &mut Engine) -> io::Result<()> {
    let mut header = [0; 8];
    r.read_exact(&mut header)?;
    let count = u64::from_be_bytes(header);
    let now = engine.now();
    for _ in 0..count {
        let row: Row = codec().deserialize_from(&mut r).map_err(invalid)?;
        let db = engine
            .dbs
            .get_mut(row.db as usize)
            .ok_or_else(|| invalid("invalid database index"))?;
        if row.expires.is_none_or(|t| t > now) {
            db.store(&row.key, row.object, row.expires);
        }
    }
    if r.read(&mut header)? != 0 {
        return Err(invalid("trailing snapshot bytes"));
    }
    Ok(())
}
