use super::{Condition, Engine, ReplicaConfig};
use crate::{
    protocol::{Op, Reply},
    server::Config,
};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex};
use std::{
    io,
    sync::Arc,
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicationCursor {
    pub history: Bytes,
    pub revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicaState {
    pub connected: bool,
    pub cursor: Option<ReplicationCursor>,
}

#[derive(Default)]
pub(super) struct Progress {
    version: Mutex<u64>,
    change: Condvar,
}

impl Progress {
    pub(super) fn notify(&self) {
        let mut version = self.version.lock();
        *version = version.wrapping_add(1);
        self.change.notify_all();
    }
}

pub struct EmbeddedReplica {
    db: Arc<Mutex<Engine>>,
    progress: Arc<Progress>,
    stop: watch::Sender<bool>,
    worker: Option<JoinHandle<()>>,
}

impl EmbeddedReplica {
    pub fn start(options: ReplicaConfig) -> io::Result<Self> {
        if options.primary.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "upstream address required",
            ));
        }
        let config = Config {
            replica: options.clone(),
            ..Default::default()
        };
        config.validate()?;
        let mut engine = Engine::new(&config)?;
        let progress = Arc::new(Progress::default());
        engine.replication.progress = Some(progress.clone());
        let db = Arc::new(Mutex::new(engine));
        let (stop, receiver) = watch::channel(false);
        let shared = db.clone();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        let worker = std::thread::Builder::new()
            .name("embedded-replica".into())
            .spawn(move || {
                runtime.block_on(super::supervise(shared, options, 0, receiver));
            })?;
        Ok(Self {
            db,
            progress,
            stop,
            worker: Some(worker),
        })
    }

    pub fn follow(&self, host: impl Into<Bytes>, port: u16) -> io::Result<()> {
        let mut engine = self.db.lock();
        match engine.replicaof(&[host.into(), port.to_string().into()]) {
            Reply::Error(error) => Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
            _ => Ok(()),
        }
    }

    pub fn state(&self) -> ReplicaState {
        let db = self.db.lock();
        let link = db.replication.upstream.as_ref().unwrap();
        ReplicaState {
            connected: link.connected,
            cursor: link
                .origin
                .as_ref()
                .map(|(history, revision)| ReplicationCursor {
                    history: history.clone(),
                    revision: *revision,
                }),
        }
    }

    pub fn wait_ready(&self, timeout: Duration) -> io::Result<bool> {
        self.wait(timeout, |db| {
            Ok(db
                .replication
                .upstream
                .as_ref()
                .is_some_and(|link| link.connected && link.origin.is_some()))
        })
    }

    pub fn wait_revision(&self, cursor: &ReplicationCursor, timeout: Duration) -> io::Result<bool> {
        let condition = Condition::CaughtUp {
            epoch: cursor.history.clone(),
            offset: cursor.revision,
        };
        self.wait(timeout, |db| {
            let (done, reply) = db.replication.status(&condition);
            match reply {
                Reply::Error(error) => Err(io::Error::other(error)),
                _ => Ok(done),
            }
        })
    }

    fn wait(
        &self,
        timeout: Duration,
        satisfied: impl Fn(&Engine) -> io::Result<bool>,
    ) -> io::Result<bool> {
        let until = Instant::now().checked_add(timeout).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "timeout exceeds clock range")
        })?;
        loop {
            let seen = *self.progress.version.lock();
            if satisfied(&self.db.lock())? {
                return Ok(true);
            }
            if Instant::now() >= until {
                return Ok(false);
            }
            let mut version = self.progress.version.lock();
            if *version == seen {
                self.progress.change.wait_until(&mut version, until);
            }
        }
    }

    pub fn read(&self, database: u8, op: Op, args: &[Bytes]) -> io::Result<Reply> {
        if usize::from(database) >= crate::server::functions::CATALOG_DB
            || !super::super::read_only(op)
            || !super::super::arity(op, args.len())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid local read command or database",
            ));
        }
        let mut engine = self.db.lock();
        if engine
            .replication
            .upstream
            .as_ref()
            .is_none_or(|link| link.origin.is_none())
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "initial replication is in progress",
            ));
        }
        let now = engine.now();
        engine.dbs[usize::from(database)]
            .run(op, args, now)
            .map_err(io::Error::other)
    }

    pub fn get(&self, database: u8, key: impl Into<Bytes>) -> io::Result<Option<Bytes>> {
        match self.read(database, Op::Get, &[key.into()])? {
            Reply::Null => Ok(None),
            Reply::Bulk(value) => Ok(Some(value)),
            _ => Err(io::Error::other("unexpected GET response")),
        }
    }
}

impl Drop for EmbeddedReplica {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
