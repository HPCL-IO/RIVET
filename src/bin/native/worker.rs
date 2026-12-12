use super::{
    config::Config,
    topology::{Placement, Plan, Policy},
};
use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use rivet_kv::{
    kernel::{Failure, Fault, Store},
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

struct Partition {
    stores: HashMap<u16, (Store, OwnedSemaphorePermit)>,
    limits: Arc<Semaphore>,
    ring: NonZeroUsize,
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
        let limits = Arc::new(Semaphore::new(cfg.databases));
        if plan.can_run_inline() {
            let bound = plan.workers[0].apply(cfg.policy)?;
            report(0, bound, cfg.policy, "inline");
            let partition = Partition::new(limits, cfg.ring);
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
        for (id, placement) in plan.workers.into_iter().enumerate() {
            let (tx, rx) = mpsc::channel(cfg.queue);
            let limits = Arc::clone(&limits);
            let (started, ready) = std::sync::mpsc::sync_channel(1);
            let exit_notice = ExitNotice(id, exited.clone());
            let (localize, policy, ring) = (plan.localize, cfg.policy, cfg.ring);
            let handle = thread::Builder::new()
                .name(format!("rivet-shard-{id}"))
                .spawn(move || {
                    let _notice = exit_notice;
                    let bound = placement.apply(policy);
                    let ok = bound.is_ok();
                    if started.send(bound).is_ok() && ok {
                        serve(rx, limits, ring, localize);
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
    ) -> io::Result<Response> {
        let queues = match self.0.as_ref() {
            Route::Inline(partition) => return partition.lock().execute(frame),
            Route::Workers(queues) => queues,
        };
        let (reply, receive) = oneshot::channel();
        let worker = usize::from(database) % queues.len();
        match queues[worker].try_send(Job {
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

fn serve(
    mut jobs: mpsc::Receiver<Job>,
    limits: Arc<Semaphore>,
    ring: NonZeroUsize,
    localize: bool,
) {
    let mut partition = Partition::new(limits, ring);
    while let Some(Job {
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
        let result = partition.execute(frame);
        drop(budget);
        let _ = reply.send(result);
    }
}

impl Partition {
    fn new(limits: Arc<Semaphore>, ring: NonZeroUsize) -> Self {
        Self {
            stores: HashMap::new(),
            limits,
            ring,
        }
    }

    fn execute(&mut self, mut frame: BytesMut) -> io::Result<Response> {
        let request =
            rvt2::decode(&mut frame)?.ok_or_else(|| io::Error::other("incomplete job frame"))?;
        let Command::Batch { epoch, items } = request.command else {
            return Err(io::Error::other("unexpected worker command"));
        };
        let store = match self.stores.entry(request.database) {
            Entry::Occupied(entry) => &mut entry.into_mut().0,
            Entry::Vacant(entry) => {
                let Ok(slot) = self.limits.clone().try_acquire_owned() else {
                    return Ok(failure(request.id, Fault::Capacity));
                };
                let mut bytes = [0; 16];
                if getrandom::fill(&mut bytes).is_err() {
                    return Ok(failure(request.id, Fault::Unavailable));
                }
                &mut entry
                    .insert((Store::new(self.ring, Bytes::copy_from_slice(&bytes)), slot))
                    .0
            }
        };
        Ok(Response {
            id: request.id,
            epoch: store.epoch().clone(),
            result: store.execute(&epoch, &items),
        })
    }
}
