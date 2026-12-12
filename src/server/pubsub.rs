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
    _queued: super::admin::output::Queued,
}
#[derive(Clone)]
pub(super) struct Peer {
    pub tx: mpsc::Sender<Delivery>,
    pub close: watch::Sender<bool>,
    pub budget: Arc<Semaphore>,
    pub pressure: Arc<super::admin::output::Pressure>,
}
type Channels = HashMap<Bytes, HashMap<u64, Peer>>;
impl Peer {
    pub fn deliver(&self, reply: Reply, cost: usize) -> bool {
        if *self.close.borrow() {
            return false;
        }
        if let Ok(cost) = u32::try_from(cost)
            && let Ok(bytes) = self.budget.clone().try_acquire_many_owned(cost)
        {
            let queued = self.pressure.queue(cost as usize, &self.close);
            let closed = *self.close.borrow();
            if !closed
                && self
                    .tx
                    .try_send(Delivery {
                        value: reply,
                        _bytes: bytes,
                        _queued: queued,
                    })
                    .is_ok()
            {
                return true;
            }
        }
        self.close.send_replace(true);
        false
    }
}
#[derive(Default)]
pub(super) struct Hub {
    channels: Channels,
    patterns: Channels,
    shards: Channels,
}
#[derive(Default, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Membership {
    pub channels: HashSet<Bytes>,
    pub patterns: HashSet<Bytes>,
    shards: HashSet<Bytes>,
}
impl Membership {
    #[cfg(unix)]
    pub fn reauthorize(&mut self, acl: &super::acl::Registry, user: &Bytes) {
        for (names, op) in [
            (&mut self.channels, Op::Subscribe),
            (&mut self.patterns, Op::Psubscribe),
            (&mut self.shards, Op::Ssubscribe),
        ] {
            names.retain(|name| acl.inspect(user, op, std::slice::from_ref(name)));
        }
    }
    pub fn count(&self) -> usize {
        self.channels.len() + self.patterns.len() + self.shards.len()
    }
}
impl Hub {
    pub(super) fn retire_slot(&mut self, slot: usize) {
        self.shards.retain(|channel, peers| {
            if super::cluster::slot(channel) != slot {
                return true;
            }
            for peer in peers.values() {
                peer.close.send_replace(true);
            }
            false
        });
    }
    #[cfg(unix)]
    pub fn restore_members(&mut self, m: &Membership, id: u64, peer: &Peer) {
        for (members, peers) in [
            (&m.channels, &mut self.channels),
            (&m.patterns, &mut self.patterns),
            (&m.shards, &mut self.shards),
        ] {
            for name in members {
                peers
                    .entry(name.clone())
                    .or_default()
                    .insert(id, peer.clone());
            }
        }
    }
    pub fn subscribed(&self, id: u64, name: &[u8]) -> bool {
        self.channels
            .get(name)
            .is_some_and(|peers| peers.contains_key(&id))
    }
    pub fn has_client(&self, id: u64) -> bool {
        self.channels
            .values()
            .chain(self.patterns.values())
            .chain(self.shards.values())
            .any(|peers| peers.contains_key(&id))
    }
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
        for k in &m.shards {
            Self::drop_id(&mut self.shards, k, id);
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
        let subscribe = matches!(op, Op::Subscribe | Op::Psubscribe | Op::Ssubscribe);
        let total = owned.count();
        let (verb, map, set) = match op {
            Op::Subscribe => ("subscribe", &mut self.channels, &mut owned.channels),
            Op::Unsubscribe => ("unsubscribe", &mut self.channels, &mut owned.channels),
            Op::Psubscribe => ("psubscribe", &mut self.patterns, &mut owned.patterns),
            Op::Punsubscribe => ("punsubscribe", &mut self.patterns, &mut owned.patterns),
            Op::Ssubscribe => ("ssubscribe", &mut self.shards, &mut owned.shards),
            _ => ("sunsubscribe", &mut self.shards, &mut owned.shards),
        };
        let other = total - set.len();
        let all;
        let names = if !subscribe && args.is_empty() {
            all = set.iter().cloned().collect::<Vec<_>>();
            all.as_slice()
        } else {
            args
        };
        if names.is_empty() {
            return vec![Reply::Push(vec![
                Reply::text(verb),
                Reply::Null,
                Reply::Int((other + set.len()) as i64),
            ])];
        }
        let mut replies = Vec::new();
        for name in names {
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
                Reply::Int((other + set.len()) as i64),
            ]));
        }
        replies
    }
    pub fn publish(&self, channel: &Bytes, message: &Bytes, shard: bool) -> i64 {
        let mut delivered = 0;
        let mut send = |peers: &HashMap<u64, Peer>, pattern: Option<&Bytes>| {
            let cost = channel.len() + message.len() + pattern.map_or(0, Bytes::len) + 128;
            let mut item = Vec::with_capacity(4);
            if let Some(p) = pattern {
                item.extend([Reply::text("pmessage"), Reply::Bulk(p.clone())]);
            } else {
                item.push(Reply::text(if shard { "smessage" } else { "message" }));
            }
            item.extend([Reply::Bulk(channel.clone()), Reply::Bulk(message.clone())]);
            let push = Reply::Push(item);
            for peer in peers.values() {
                delivered += i64::from(peer.deliver(push.clone(), cost));
            }
        };
        let channels = if shard { &self.shards } else { &self.channels };
        if let Some(peers) = channels.get(channel) {
            send(peers, None);
        }
        if !shard {
            for (p, peers) in &self.patterns {
                if glob(p, channel) {
                    send(peers, Some(p));
                }
            }
        }
        delivered
    }
    pub fn info(&self, a: &[Bytes]) -> Reply {
        let shards = a
            .first()
            .is_some_and(|cmd| eq(cmd, b"SHARDCHANNELS") || eq(cmd, b"SHARDNUMSUB"));
        let channels = if shards { &self.shards } else { &self.channels };
        match a {
            [cmd] if eq(cmd, b"HELP") => super::subcommand_help("pubsub"),
            [cmd, rest @ ..] if eq(cmd, b"NUMSUB") || eq(cmd, b"SHARDNUMSUB") => Reply::Array(
                rest.iter()
                    .flat_map(|k| {
                        [
                            Reply::Bulk(k.clone()),
                            Reply::Int(channels.get(k).map_or(0, HashMap::len) as i64),
                        ]
                    })
                    .collect(),
            ),
            [cmd] if eq(cmd, b"NUMPAT") => Reply::Int(self.patterns.len() as i64),
            [cmd, rest @ ..]
                if (eq(cmd, b"CHANNELS") || eq(cmd, b"SHARDCHANNELS")) && rest.len() <= 1 =>
            {
                Reply::Array(
                    channels
                        .keys()
                        .filter(|k| rest.first().is_none_or(|p| glob(p, k)))
                        .cloned()
                        .map(Reply::Bulk)
                        .collect(),
                )
            }
            _ => Reply::error("ERR invalid PUBSUB subcommand"),
        }
    }
}
