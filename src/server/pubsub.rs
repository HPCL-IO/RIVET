use super::{
    db::{eq, glob},
    wire::{Op, Reply},
};
use bytes::Bytes;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};

pub(super) struct Delivery {
    pub value: Reply,
    _bytes: OwnedSemaphorePermit,
}
#[derive(Clone)]
pub(super) struct Peer {
    pub tx: mpsc::Sender<Delivery>,
    pub close: watch::Sender<bool>,
    pub budget: Arc<Semaphore>,
}
type Channels = HashMap<Bytes, HashMap<u64, Peer>>;
impl Peer {
    pub fn deliver(&self, reply: Reply, cost: usize) -> bool {
        if *self.close.borrow() {
            return false;
        }
        if let Ok(cost) = u32::try_from(cost)
            && let Ok(bytes) = self.budget.clone().try_acquire_many_owned(cost)
            && self
                .tx
                .try_send(Delivery {
                    value: reply,
                    _bytes: bytes,
                })
                .is_ok()
        {
            return true;
        }
        self.close.send_replace(true);
        false
    }
}
#[derive(Default)]
pub(super) struct Hub {
    channels: Channels,
    patterns: Channels,
}
#[derive(Default)]
pub(super) struct Membership {
    pub channels: HashSet<Bytes>,
    pub patterns: HashSet<Bytes>,
}
impl Membership {
    pub fn count(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }
}
impl Hub {
    fn drop_id(map: &mut Channels, k: &Bytes, id: u64) {
        if let Some(peers) = map.get_mut(k) {
            peers.remove(&id);
            if peers.is_empty() {
                map.remove(k);
            }
        }
    }
    pub fn cleanup(&mut self, m: &Membership, id: u64) {
        for k in &m.channels {
            Self::drop_id(&mut self.channels, k, id);
        }
        for k in &m.patterns {
            Self::drop_id(&mut self.patterns, k, id);
        }
    }
    pub fn membership(
        &mut self,
        op: Op,
        args: &[Bytes],
        id: u64,
        peer: &Peer,
        owned: &mut Membership,
    ) -> Vec<Reply> {
        let pattern = matches!(op, Op::Psubscribe | Op::Punsubscribe);
        let subscribe = matches!(op, Op::Subscribe | Op::Psubscribe);
        let map = if pattern {
            &mut self.patterns
        } else {
            &mut self.channels
        };
        let verb = match op {
            Op::Subscribe => "subscribe",
            Op::Unsubscribe => "unsubscribe",
            Op::Psubscribe => "psubscribe",
            _ => "punsubscribe",
        };
        let all;
        let names = if !subscribe && args.is_empty() {
            all = if pattern {
                &owned.patterns
            } else {
                &owned.channels
            }
            .iter()
            .cloned()
            .collect::<Vec<_>>();
            all.as_slice()
        } else {
            args
        };
        if names.is_empty() {
            return vec![Reply::Push(vec![
                Reply::text(verb),
                Reply::Null,
                Reply::Int(owned.count() as i64),
            ])];
        }
        let mut replies = Vec::new();
        for name in names {
            let set = if pattern {
                &mut owned.patterns
            } else {
                &mut owned.channels
            };
            if subscribe {
                set.insert(name.clone());
                map.entry(name.clone())
                    .or_default()
                    .insert(id, peer.clone());
            } else {
                set.remove(name);
                Self::drop_id(map, name, id);
            }
            replies.push(Reply::Push(vec![
                Reply::text(verb),
                Reply::Bulk(name.clone()),
                Reply::Int(owned.count() as i64),
            ]));
        }
        replies
    }
    pub fn publish(&self, channel: &Bytes, message: &Bytes) -> i64 {
        let mut delivered = 0;
        let mut send = |peers: &HashMap<u64, Peer>, pattern: Option<&Bytes>| {
            let cost = (channel.len() + message.len() + pattern.map_or(0, Bytes::len) + 128) as u32;
            for peer in peers.values() {
                if *peer.close.borrow() {
                    continue;
                }
                let Ok(bytes) = peer.budget.clone().try_acquire_many_owned(cost) else {
                    peer.close.send_replace(true);
                    continue;
                };
                let mut item = Vec::with_capacity(4);
                if let Some(p) = pattern {
                    item.extend([Reply::text("pmessage"), Reply::Bulk(p.clone())]);
                } else {
                    item.push(Reply::text("message"));
                }
                item.extend([Reply::Bulk(channel.clone()), Reply::Bulk(message.clone())]);
                if peer
                    .tx
                    .try_send(Delivery {
                        value: Reply::Push(item),
                        _bytes: bytes,
                    })
                    .is_ok()
                {
                    delivered += 1;
                } else {
                    peer.close.send_replace(true);
                }
            }
        };
        if let Some(peers) = self.channels.get(channel) {
            send(peers, None);
        }
        for (p, peers) in &self.patterns {
            if glob(p, channel) {
                send(peers, Some(p));
            }
        }
        delivered
    }
    pub fn info(&self, a: &[Bytes]) -> Reply {
        match a {
            [cmd, rest @ ..] if eq(cmd, b"NUMSUB") => Reply::Array(
                rest.iter()
                    .flat_map(|k| {
                        [
                            Reply::Bulk(k.clone()),
                            Reply::Int(self.channels.get(k).map_or(0, HashMap::len) as i64),
                        ]
                    })
                    .collect(),
            ),
            [cmd] if eq(cmd, b"NUMPAT") => Reply::Int(self.patterns.len() as i64),
            [cmd, rest @ ..] if eq(cmd, b"CHANNELS") && rest.len() <= 1 => Reply::Array(
                self.channels
                    .keys()
                    .filter(|k| rest.first().is_none_or(|p| glob(p, k)))
                    .cloned()
                    .map(Reply::Bulk)
                    .collect(),
            ),
            _ => Reply::error("ERR invalid PUBSUB subcommand"),
        }
    }
}
