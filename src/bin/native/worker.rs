use super::{
    config::Config,
    disk::{Directory, Journal},
    topology::{Placement, Plan, Policy},
};
use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use rivet_kv::{
    kernel::{Failure, Fault, Store, access::AccessFile},
    rvt2::{self, Command, Response},
};
use std::{
    collections::{HashMap, hash_map::Entry},
    io,
    num::NonZeroUsize,
    sync::Arc,
    thread,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

pub fn failure(id: u64, fault: Fault) -> Response {
    Response {
        id,
        epoch: Bytes::new(),
        result: Err(Failure::global(fault)),
    }
}

type Answer = oneshot::Sender<io::Result<Response>>;

struct Job {
    from: usize,
    frame: BytesMut,
    reply: Answer,
    budget: OwnedSemaphorePermit,
}

#[derive(Clone)]
pub struct Router(Arc<Route>);

enum Route {
    Inline(Mutex<Partition>),
    Workers(Box<[mpsc::Sender<Job>]>),
}

#[derive(Clone)]
struct Resources {
    limits: Arc<Semaphore>,
    ring: NonZeroUsize,
    directory: Option<Arc<Directory>>,
    access: Option<AccessFile>,
}

struct Database {
    store: Store,
    journal: Option<Box<Journal>>,
    _slot: OwnedSemaphorePermit,
}

struct Partition {
    stores: HashMap<u16, Database>,
    resources: Resources,
}

pub struct Workers {
    handles: Vec<thread::JoinHandle<()>>,
    stopped: Option<mpsc::UnboundedReceiver<usize>>,
}

struct ExitNotice(usize, mpsc::UnboundedSender<usize>);
impl Drop for ExitNotice {
    fn drop(&mut self) {
        let _ = self.1.send(self.0);
    }
}

impl Workers {
    pub fn start(plan: Plan, cfg: &Config) -> io::Result<(Router, Self)> {
        let (directory, existing) = match &cfg.directory {
            Some(path) => {
                let (directory, ids) = Directory::open(path, cfg.checkpoint)?;
                (Some(directory), ids)
            }
            None => (None, Vec::new()),
        };
        if existing.len() > cfg.databases {
            return Err(io::Error::other(
                "stored database count exceeds RIVET_NATIVE_DATABASES",
            ));
        }
        let resources = Resources {
            limits: Arc::new(Semaphore::new(cfg.databases)),
            directory,
            ring: cfg.ring,
            access: cfg.native_access.clone(),
        };
        if resources.directory.is_none() && plan.can_run_inline() {
            let bound = plan.workers[0].apply(cfg.policy)?;
            report(0, bound, cfg.policy, "inline");
            let partition = Partition::open(resources, Vec::new())?;
            return Ok((
                Router(Arc::new(Route::Inline(Mutex::new(partition)))),
                Self {
                    handles: Vec::new(),
                    stopped: None,
                },
            ));
        }
        let (exited, stopped) = mpsc::unbounded_channel();
        let mut handles = Vec::new();
        let mut queues = Vec::new();
        let workers = plan.workers.len();
        let mut owned = vec![Vec::new(); workers];
        for id in existing {
            owned[usize::from(id) % workers].push(id);
        }
        for (id, (placement, databases)) in plan.workers.into_iter().zip(owned).enumerate() {
            let (tx, rx) = mpsc::channel(cfg.queue);
            let resources = resources.clone();
            let (started, ready) = std::sync::mpsc::sync_channel(1);
            let exit_notice = ExitNotice(id, exited.clone());
            let (localize, policy) = (plan.localize, cfg.policy);
            let handle = thread::Builder::new()
                .name(format!("rivet-shard-{id}"))
                .spawn(move || {
                    let _notice = exit_notice;
                    let bound = placement.apply(policy).and_then(|bound| {
                        Partition::open(resources, databases).map(|part| (bound, part))
                    });
                    match bound {
                        Ok((placement, part)) => {
                            if started.send(Ok(placement)).is_ok() {
                                serve(rx, part, localize);
                            }
                        }
                        Err(error) => {
                            let _ = started.send(Err(error));
                        }
                    }
                })?;
            let actual = ready.recv().map_err(io::Error::other)??;
            report(id, actual, policy, "thread");
            handles.push(handle);
            queues.push(tx);
        }
        Ok((
            Router(Arc::new(Route::Workers(queues.into_boxed_slice()))),
            Self {
                handles,
                stopped: Some(stopped),
            },
        ))
    }
    pub async fn stopped(&mut self) -> Option<usize> {
        match &mut self.stopped {
            Some(stopped) => stopped.recv().await,
            None => std::future::pending().await,
        }
    }
    pub fn join(self) -> io::Result<()> {
        let mut failed = false;
        for handle in self.handles {
            failed |= handle.join().is_err();
        }
        if failed {
            Err(io::Error::other("partition worker failed"))
        } else {
            Ok(())
        }
    }
}

fn report(id: usize, bound: Placement, policy: Policy, mode: &str) {
    let display = |id: Option<usize>| id.map_or_else(|| "unbound".to_string(), |i| i.to_string());
    eprintln!(
        "worker={id} node={} cpu={} numa={policy:?} mode={mode}",
        display(bound.node),
        display(bound.cpu)
    );
}

impl Router {
    pub async fn execute(
        &self,
        id: u64,
        database: u16,
        frame: BytesMut,
        budget: OwnedSemaphorePermit,
        from: usize,
    ) -> io::Result<Response> {
        let queues = match self.0.as_ref() {
            Route::Inline(partition) => return partition.lock().execute(frame, from),
            Route::Workers(queues) => queues,
        };
        let (reply, receive) = oneshot::channel();
        let worker = usize::from(database) % queues.len();
        match queues[worker].try_send(Job {
            from,
            frame,
            reply,
            budget,
        }) {
            Ok(()) => receive
                .await
                .map_err(|_| io::Error::other("partition worker stopped"))?,
            Err(mpsc::error::TrySendError::Full(_)) => Ok(failure(id, Fault::Capacity)),
            Err(mpsc::error::TrySendError::Closed(_)) => Ok(failure(id, Fault::Unavailable)),
        }
    }
}

fn serve(mut jobs: mpsc::Receiver<Job>, mut partition: Partition, localize: bool) {
    while let Some(Job {
        from,
        frame,
        reply,
        budget,
    }) = jobs.blocking_recv()
    {
        let frame = if localize {
            BytesMut::from(frame.as_ref())
        } else {
            frame
        };
        let result = partition.execute(frame, from);
        drop(budget);
        let _ = reply.send(result);
    }
}

impl Partition {
    fn open(resources: Resources, ids: Vec<u16>) -> io::Result<Self> {
        let mut stores = HashMap::new();
        if let Some(directory) = &resources.directory {
            for id in ids {
                let slot = resources
                    .limits
                    .clone()
                    .try_acquire_owned()
                    .map_err(io::Error::other)?;
                let (store, journal) = directory.recover(id, resources.ring).map_err(|error| {
                    io::Error::other(format!("cannot recover native database {id}: {error}"))
                })?;
                stores.insert(
                    id,
                    Database {
                        store,
                        journal: Some(Box::new(journal)),
                        _slot: slot,
                    },
                );
            }
        }
        Ok(Self { stores, resources })
    }

    fn execute(&mut self, mut frame: BytesMut, from: usize) -> io::Result<Response> {
        let request =
            rvt2::decode(&mut frame)?.ok_or_else(|| io::Error::other("incomplete job frame"))?;
        let Command::Batch { epoch, items } = &request.command else {
            return Ok(failure(request.id, Fault::Unsupported));
        };
        if let Some(access) = &self.resources.access
            && let Err(error) = access.check(b"default", from, usize::from(request.database), items)
        {
            return Ok(Response {
                id: request.id,
                epoch: Bytes::new(),
                result: Err(error),
            });
        }
        let database = match self.stores.entry(request.database) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let Ok(slot) = self.resources.limits.clone().try_acquire_owned() else {
                    return Ok(failure(request.id, Fault::Capacity));
                };
                let mut bytes = [0; 16];
                if getrandom::fill(&mut bytes).is_err() {
                    return Ok(failure(request.id, Fault::Unavailable));
                }
                let store = Store::new(self.resources.ring, Bytes::copy_from_slice(&bytes));
                let journal = self
                    .resources
                    .directory
                    .as_ref()
                    .map(|directory| {
                        directory
                            .create(request.database, &store, self.resources.ring)
                            .map(Box::new)
                    })
                    .transpose()?;
                entry.insert(Database {
                    store,
                    journal,
                    _slot: slot,
                })
            }
        };
        let result = match &mut database.journal {
            Some(journal) => journal
                .execute(&mut database.store, &request)
                .inspect_err(|e| {
                    eprintln!(
                        "native database {} stopped serving after a storage error: {e}",
                        request.database
                    );
                })?,
            None => database.store.execute(epoch, items),
        };
        Ok(Response {
            id: request.id,
            epoch: database.store.epoch().clone(),
            result,
        })
    }
}
