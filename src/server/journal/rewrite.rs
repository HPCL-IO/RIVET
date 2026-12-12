use super::{Config, Effect, Engine, Key, invalid, persist, replay, write_frame, write_header};
use crate::server::{Reply, db::entries::Entries};
use bytes::Bytes;
use std::{
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::watch;

pub(in crate::server) struct RewriteState {
    target: Option<PathBuf>,
    protected: Vec<PathBuf>,
    private: Option<Arc<tempfile::TempDir>>,
    job: Option<watch::Receiver<Option<bool>>>,
    scheduled: bool,
    previous_ok: bool,
    previous_count: u64,
}

impl RewriteState {
    pub(in crate::server) fn new(cfg: &Config) -> Self {
        let target = cfg
            .snapshot
            .as_ref()
            .or(cfg.journal.as_ref())
            .map(|source| {
                let mut name = source.as_os_str().to_owned();
                name.push(".rewrite.rvlog");
                PathBuf::from(name)
            });
        let protected = [
            &cfg.snapshot,
            &cfg.journal,
            &cfg.config_file,
            &cfg.acl_file,
            &cfg.native_access_file,
            &cfg.storage_key_file,
            &cfg.audit_log,
            &cfg.tenants_file,
        ]
        .into_iter()
        .filter_map(|path| path.clone())
        .collect();
        Self {
            target,
            protected,
            private: None,
            job: None,
            scheduled: false,
            previous_ok: true,
            previous_count: 0,
        }
    }

    pub(in crate::server) fn scheduled(&self) -> bool {
        self.scheduled
    }

    pub(in crate::server) fn in_progress(&self) -> bool {
        self.job
            .as_ref()
            .is_some_and(|j| j.borrow().is_none() && j.has_changed().is_ok())
    }
    pub(in crate::server) fn last_ok(&self) -> bool {
        self.job
            .as_ref()
            .and_then(|j| *j.borrow())
            .unwrap_or_else(|| {
                self.previous_ok && self.job.as_ref().is_none_or(|j| j.has_changed().is_ok())
            })
    }
    pub(in crate::server) fn completed(&self) -> u64 {
        self.previous_count + u64::from(self.job.is_some() && !self.in_progress())
    }

    fn prepare(&mut self) -> io::Result<PathBuf> {
        if self.target.is_none() {
            let dir = Arc::new(
                tempfile::Builder::new()
                    .prefix("rivet-rewrite-")
                    .tempdir()?,
            );
            self.target = Some(dir.path().join("appendonly.rvlog"));
            self.private = Some(dir);
        }
        let path = self.target.as_ref().unwrap();
        for other in &self.protected {
            persist::separate(other, path)?;
        }
        if path.is_symlink() {
            return Err(invalid("rewrite target cannot be a symbolic link"));
        }
        Ok(path.clone())
    }

    pub(super) fn load(&self, engine: &mut Engine) -> io::Result<()> {
        let path = self
            .target
            .as_ref()
            .ok_or_else(|| invalid("no rewritten journal"))?;
        if path.is_symlink() {
            return Err(invalid("invalid rewrite target"));
        }
        for other in &self.protected {
            persist::separate(other, path)?;
        }
        let _lock = persist::lock(path)?;
        let mut file = File::open(path)?;
        let result = replay(&mut file, engine, None)?;
        if result.revision != 0 || result.valid_end != file.metadata()?.len() {
            return Err(invalid("incomplete rewritten journal"));
        }
        Ok(())
    }
}

type Dataset = Vec<(Entries, imbl::HashMap<Bytes, i64>)>;

fn write_baseline(path: &Path, dbs: &Dataset, now: i64, key: Option<&Key>) -> io::Result<()> {
    let _lock = persist::lock(path)?;
    match File::open(path) {
        Ok(mut existing) => {
            let mut header = [0u8; 8];
            existing.read_exact(&mut header)?;
            if &header != super::MAGIC && &header != super::ENCRYPTED {
                return Err(invalid("refusing to replace an unrelated file"));
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let dir = persist::parent(path);
    let mut output = tempfile::NamedTempFile::new_in(dir)?;
    let encryption = write_header(output.as_file_mut(), key)?;
    let effects = || {
        dbs.iter()
            .enumerate()
            .flat_map(|(id, (entries, deadlines))| {
                entries.iter().filter_map(move |(key, value)| {
                    let expires = deadlines.get(key).copied();
                    if expires.is_some_and(|at| at <= now) {
                        return None;
                    }
                    Some(Effect {
                        db: id as u8,
                        key: key.clone(),
                        value: Some(value.value.clone()),
                        expires,
                    })
                })
            })
    };
    write_frame(output.as_file_mut(), 0, now, effects, encryption.as_ref())?;
    output.as_file().sync_all()?;
    output.persist(path).map_err(|e| e.error)?;
    persist::sync_directory(dir)
}

impl Engine {
    pub(in crate::server) fn start_scheduled_rewrite(&mut self) {
        if std::mem::take(&mut self.rewrite.scheduled)
            && let Err(error) = self.bgrewriteaof()
        {
            self.rewrite.previous_count = self.rewrite.completed().saturating_add(1);
            self.rewrite.job = None;
            self.rewrite.previous_ok = false;
            eprintln!("scheduled journal rewrite failed: {error}");
        }
    }

    pub(in crate::server) fn bgrewriteaof(&mut self) -> Result<Reply, &'static str> {
        if self.rewrite.in_progress() {
            return Err("ERR Background append only file rewriting already in progress");
        }
        if self.cluster.is_some()
            || self.replication.upstream.is_some()
            || self.dbs.iter().any(|d| d.in_transaction())
        {
            return Err("ERR BGREWRITEAOF requires a standalone primary outside a transaction");
        }
        if self.snapshot_job.is_some() {
            self.rewrite.scheduled = true;
            return Ok(Reply::Simple(
                "Background append only file rewriting scheduled",
            ));
        }
        self.journal_ok().map_err(|_| "ERR journal unavailable")?;
        let path = self
            .rewrite
            .prepare()
            .map_err(|_| "ERR could not prepare rewrite destination")?;
        let dbs = self
            .dbs
            .iter()
            .map(|db| (db.data.entries.clone(), db.deadlines.clone()))
            .collect();
        let now = self.now();
        let key = self.storage_key.clone();
        let lifetime = self.rewrite.private.clone();
        let (done, job) = watch::channel(None);
        std::thread::Builder::new()
            .name("rivet-aof".into())
            .spawn(move || {
                let _lifetime = lifetime;
                let result = write_baseline(&path, &dbs, now, key.as_ref());
                if let Err(e) = &result {
                    eprintln!("background journal rewrite failed: {e}");
                }
                done.send_replace(Some(result.is_ok()));
            })
            .map_err(|_| "ERR unable to start background journal rewrite")?;
        self.rewrite.previous_count = self.rewrite.completed();
        self.rewrite.previous_ok = self.rewrite.last_ok();
        self.rewrite.job = Some(job);
        Ok(Reply::Simple(
            "Background append only file rewriting started",
        ))
    }
}
