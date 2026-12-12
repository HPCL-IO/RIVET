use super::{
    db::{
        Db, Object,
        pop::{PopRequest, Take},
        stream::read::ReadRequest,
    },
    wire::Reply,
};
use bytes::Bytes;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Instant,
};
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct PopEffects {
    pub revisions: u64,
    pub commands: Vec<Vec<Bytes>>,
}

struct Waiter {
    keys: Vec<Bytes>,
    take: Take,
    deadline: Option<Instant>,
    response: oneshot::Sender<(Reply, u64)>,
}

pub(super) struct Waiting {
    pub response: Option<oneshot::Receiver<(Reply, u64)>>,
    pub deadline: Option<Instant>,
    pub empty: Reply,
}

#[derive(Default)]
pub(super) struct Blocked {
    clients: HashMap<u64, Waiter>,
    queues: HashMap<Bytes, VecDeque<u64>>,
    ready: VecDeque<Bytes>,
    marked: HashSet<Bytes>,
}

impl Blocked {
    pub fn close(&mut self) {
        for (_, waiter) in self.clients.drain() {
            let _ = waiter
                .response
                .send((Reply::error("UNBLOCKED replication role changed"), 0));
        }
        self.queues.clear();
        self.ready.clear();
        self.marked.clear();
    }
    pub fn register_stream(
        &mut self,
        id: u64,
        request: ReadRequest,
        deadline: Option<Instant>,
    ) -> Waiting {
        let keys: Vec<_> = request.keys().cloned().collect();
        self.register(
            id,
            PopRequest {
                keys: &keys,
                take: Take::Streams(Box::new(request)),
                deadline,
            },
        )
    }
    pub fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }
    pub fn contains(&self, id: u64) -> bool {
        self.clients.contains_key(&id)
    }
    pub fn len(&self) -> usize {
        self.clients.len()
    }

    pub fn key_counts(&self) -> (usize, usize) {
        let on_deletion = self
            .queues
            .values()
            .filter(|queue| {
                queue.iter().any(|id| {
                    self.clients.get(id).is_some_and(
                        |w| matches!(&w.take, Take::Streams(r) if r.waits_on_deletion()),
                    )
                })
            })
            .count();
        (self.queues.len(), on_deletion)
    }

    pub fn register(&mut self, id: u64, request: PopRequest<'_>) -> Waiting {
        let (tx, rx) = oneshot::channel();
        let mut seen = HashSet::new();
        let mut keys = Vec::new();
        for key in request.keys {
            if seen.insert(key) {
                keys.push(key.clone());
                self.queues.entry(key.clone()).or_default().push_back(id);
            }
        }
        let empty = request.take.empty();
        self.clients.insert(
            id,
            Waiter {
                keys,
                take: request.take,
                deadline: request.deadline,
                response: tx,
            },
        );
        Waiting {
            response: Some(rx),
            deadline: request.deadline,
            empty,
        }
    }

    pub fn unblock(&mut self, id: u64, error: bool) -> bool {
        let Some(waiter) = self.clients.remove(&id) else {
            return false;
        };
        self.unlink(id, &waiter.keys);
        let reply = if error {
            Reply::error("UNBLOCKED client unblocked via CLIENT UNBLOCK")
        } else {
            waiter.take.empty()
        };
        waiter.response.send((reply, 0)).is_ok()
    }

    pub fn cancel(&mut self, id: u64) {
        if let Some(waiter) = self.clients.remove(&id) {
            self.unlink(id, &waiter.keys);
        }
    }

    fn unlink(&mut self, id: u64, keys: &[Bytes]) {
        for key in keys {
            if let Some(queue) = self.queues.get_mut(key) {
                if queue.front() == Some(&id) {
                    queue.pop_front();
                } else {
                    queue.retain(|&other| other != id);
                }
                if queue.is_empty() {
                    self.queues.remove(key);
                }
            }
        }
    }

    pub fn mark_ready(&mut self, key: &Bytes) {
        if self.queues.contains_key(key) && self.marked.insert(key.clone()) {
            self.ready.push_back(key.clone());
        }
    }
}

impl Db {
    pub fn serve_blocked(
        &mut self,
        now: i64,
        active_expire: bool,
        completed: &mut Vec<(oneshot::Sender<(Reply, u64)>, Reply)>,
        mut effects: Option<&mut PopEffects>,
    ) {
        while let Some(key) = self.blocked.ready.pop_front() {
            self.blocked.marked.remove(&key);
            if !active_expire && self.deadlines.get(&key).is_some_and(|at| *at <= now) {
                continue;
            }
            self.expire_key(&key, now);
            let queue = self.blocked.queues.get(&key).cloned().unwrap_or_default();
            for id in queue {
                let waiter = self.blocked.clients.remove(&id).unwrap();
                if waiter.response.is_closed() {
                    self.blocked.unlink(id, &waiter.keys);
                    continue;
                }
                let reply = if waiter.deadline.is_some_and(|end| Instant::now() >= end) {
                    Some(waiter.take.empty())
                } else if let Take::Streams(request) = &waiter.take {
                    match self.read_streams(request, now, false) {
                        Ok(reply) => reply,
                        Err(err) => Some(Reply::error(err)),
                    }
                } else {
                    let value = self.data.entries.get(&key).map(|e| &e.value);
                    let ready = match waiter.take {
                        Take::Sorted { .. } => matches!(value, Some(Object::Sorted(_))),
                        _ => matches!(value, Some(Object::List(_))),
                    };
                    if ready {
                        waiter
                            .keys
                            .iter()
                            .find_map(|k| {
                                let result = self.take_ready(k, &waiter.take, now).transpose()?;
                                if let (Some(log), Ok(reply)) = (effects.as_deref_mut(), &result) {
                                    waiter.take.record_pop(log, k, reply);
                                }
                                Some(result)
                            })
                            .map(|result| result.unwrap_or_else(Reply::error))
                    } else {
                        None
                    }
                };
                if let Some(reply) = reply {
                    self.blocked.unlink(id, &waiter.keys);
                    completed.push((waiter.response, reply));
                } else {
                    self.blocked.clients.insert(id, waiter);
                }
            }
        }
    }
}

pub(super) type Completed = Vec<(oneshot::Sender<(Reply, u64)>, Reply)>;
impl super::Engine {
    pub(super) fn wake_waiters(&mut self, all: bool, selected: usize, now: i64) -> Completed {
        self.wake_with_effects(all, selected, now, None)
    }
    pub(super) fn wake_with_effects(
        &mut self,
        all: bool,
        selected: usize,
        now: i64,
        mut effects: Option<&mut PopEffects>,
    ) -> Completed {
        let start = if all { 0 } else { selected };
        let end = if all { 16 } else { selected + 1 };
        let mut completed = Vec::new();
        let budget = self.admin.memory_limit().0 > 0;
        for i in start..end {
            if !self.dbs[i].blocked.has_ready() {
                continue;
            }
            let before = budget.then(|| self.live_bytes());
            if budget {
                for db in &mut self.dbs {
                    db.begin_transaction();
                }
            }
            let index = completed.len();
            self.dbs[i].serve_blocked(
                now,
                self.active_expire,
                &mut completed,
                effects.as_deref_mut(),
            );
            if let Some(before) = before {
                let result = self.enforce_memory(before);
                for db in &mut self.dbs {
                    db.end_transaction(result.is_ok());
                }
                if let Err(err) = result {
                    for (_, reply) in &mut completed[index..] {
                        *reply = Reply::error(err);
                    }
                }
            }
        }
        completed
    }
}
