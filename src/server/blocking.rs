use super::{
    db::{
        Db, Object,
        pop::{PopRequest, Take},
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
            let queue = self.blocked.queues.get(&key).cloned().unwrap_or_default();
            for id in queue {
                let Some(entry) = self.data.entries.get(&key) else {
                    break;
                };
                let sorted = matches!(&entry.value, Object::Sorted(_));
                if !(sorted || matches!(&entry.value, Object::List(_))) {
                    break;
                }
                if matches!(self.blocked.clients[&id].take, Take::Sorted { .. }) != sorted {
                    continue;
                }
                let waiter = self.blocked.clients.remove(&id).unwrap();
                self.blocked.unlink(id, &waiter.keys);
                if waiter.response.is_closed() {
                    continue;
                }
                let reply = if waiter.deadline.is_some_and(|end| Instant::now() >= end) {
                    waiter.take.empty()
                } else {
                    waiter
                        .keys
                        .iter()
                        .find_map(|k| self.take_ready(k, &waiter.take, now).transpose())
                        .map(|result| result.unwrap_or_else(Reply::error))
                        .unwrap_or_else(|| waiter.take.empty())
                };
                completed.push((waiter.response, reply));
            }
        }
    }
}
