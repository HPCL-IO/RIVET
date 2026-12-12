use super::{
    db::{
        Db, Object,
        list::{ListRequest, Take},
    },
    wire::Reply,
};
use bytes::Bytes;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Instant,
};
use tokio::sync::oneshot;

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
    pub fn len(&self) -> usize {
        self.clients.len()
    }

    pub fn register(&mut self, id: u64, request: ListRequest<'_>) -> Waiting {
        let (tx, rx) = oneshot::channel();
        let mut keys = HashSet::new();
        for key in request.keys {
            if keys.insert(key.clone()) {
                self.queues.entry(key.clone()).or_default().push_back(id);
            }
        }
        let empty = request.take.empty();
        self.clients.insert(
            id,
            Waiter {
                keys: keys.into_iter().collect(),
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
        completed: &mut Vec<(oneshot::Sender<(Reply, u64)>, Reply)>,
    ) {
        while let Some(key) = self.blocked.ready.pop_front() {
            self.blocked.marked.remove(&key);
            self.expire_key(&key, now);
            while matches!(
                self.data.entries.get(&key).map(|e| &e.value),
                Some(Object::List(_))
            ) {
                let Some(id) = self
                    .blocked
                    .queues
                    .get(&key)
                    .and_then(|q| q.front())
                    .copied()
                else {
                    break;
                };
                let waiter = self.blocked.clients.remove(&id).unwrap();
                self.blocked.unlink(id, &waiter.keys);
                if waiter.response.is_closed() {
                    continue;
                }
                let reply = if waiter.deadline.is_some_and(|end| Instant::now() >= end) {
                    waiter.take.empty()
                } else {
                    self.take_list(&key, &waiter.take, now)
                        .map(|v| v.unwrap_or_else(|| waiter.take.empty()))
                        .unwrap_or_else(Reply::error)
                };
                completed.push((waiter.response, reply));
            }
        }
    }
}
