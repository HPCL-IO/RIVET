//! Legacy Redis SYNC readers. They have no offset or durability acknowledgement,
//! so they never contribute to WAIT, WAITAOF or native partial synchronization.
use super::{Change, Engine, Object, Replication, Session};
use crate::server::{Format, Peer, Reply, db::rdb};
use crate::server::{
    Op, Request,
    db::{
        list::End,
        pop::{self, Take},
    },
};
use bytes::Bytes;
use std::time::{Duration, Instant};

pub(super) struct Stream {
    peer: Peer,
    selected: Option<u8>,
    ping: Instant,
}

fn command(args: Vec<Bytes>) -> Reply {
    Reply::Array(args.into_iter().map(Reply::Bulk).collect())
}

impl Stream {
    fn send(&self, args: Vec<Bytes>) -> bool {
        let cost = args.iter().map(|b| b.len() + 64).sum::<usize>() + 64;
        self.peer.deliver(command(args), cost)
    }

    fn select(&mut self, db: u8) -> bool {
        if self.selected == Some(db) {
            return true;
        }
        self.selected = Some(db);
        self.send(vec!["SELECT".into(), db.to_string().into()])
    }
}

impl Engine {
    pub(in crate::server) fn redis_sync(
        &mut self,
        s: &Session,
        now: i64,
    ) -> Result<Reply, &'static str> {
        if self.replication.upstream.is_some()
            || self.cluster.is_some()
            || self.tenant_rate.is_some()
            || s.format != Format::Resp2
            || s.members.count() != 0
            || self.admin.monitors.contains_key(&s.id)
            || self.tracking.active(s.id)
            || self.replication.downstream(s.id)
        {
            return Err("ERR SYNC requires a standalone primary and a dedicated RESP2 connection");
        }
        let image = rdb::sync_image(self, now)
            .map_err(|_| "ERR dataset cannot be sent as a bounded Redis RDB")?;
        self.enable_history();
        self.replication.redis_peers.insert(
            s.id,
            Stream {
                peer: s.peer.clone(),
                selected: None,
                ping: Instant::now(),
            },
        );
        Ok(Reply::Bulk(image))
    }
}

// Propagate committed effects, including expiry and script writes. RESTORE
// preserves compound values without re-executing arbitrary client commands.
fn effect(change: &Change) -> Result<Vec<Bytes>, &'static str> {
    let key = change.key.clone();
    match &change.value {
        None => Ok(vec!["DEL".into(), key]),
        Some(Object::String(blob)) => {
            let mut parts = vec!["SET".into(), key, blob.read()?];
            if let Some(at) = change.expires {
                parts.extend([Bytes::from_static(b"PXAT"), at.to_string().into()]);
            }
            Ok(parts)
        }
        Some(value) => {
            let mut parts = vec![
                "RESTORE".into(),
                key,
                change.expires.unwrap_or(0).to_string().into(),
                rdb::payload(&change.key, value)?,
                "REPLACE".into(),
            ];
            if change.expires.is_some() {
                parts.push("ABSTTL".into())
            }
            Ok(parts)
        }
    }
}

// Reuse a deterministic command only for one successful change to the
// expected key. Transactions and calls with side effects use the final values.
pub(super) struct Hint {
    db: usize,
    key: Bytes,
    args: Vec<Bytes>,
}

impl Replication {
    pub(in crate::server) fn has_redis_readers(&self) -> bool {
        !self.redis_peers.is_empty()
    }

    pub(in crate::server) fn redis_hint(&mut self, db: usize, r: &Request, reply: &Reply) {
        use Op::*;
        let a = &r.args;
        let Some(key) = a.first() else { return };
        let mut args = Vec::<Bytes>::new();
        match r.op {
            Hset | Hdel | Sadd | Srem | Zadd | Zrem | Lpush | Rpush | Lpop | Rpop | Ltrim
            | Lset | Persist => {
                args.push(r.op.name().to_ascii_uppercase().into());
                args.extend_from_slice(a);
            }
            Hgetdel => {
                args.push("HDEL".into());
                args.push(key.clone());
                args.extend_from_slice(&a[3..]);
            }
            Expire | Expireat | Pexpire | Pexpireat | Getex => {
                args.push("PEXPIREAT".into());
                args.push(key.clone());
            }
            Restore => {
                args.push("RESTORE".into());
                args.extend_from_slice(a);
            }
            Lmpop | Blmpop | Zmpop | Bzmpop => {
                let Reply::Array(pair) = reply else { return };
                let [Reply::Bulk(actual), Reply::Array(rows)] = pair.as_slice() else {
                    return;
                };
                let Ok(request) = pop::request(r.op, a) else {
                    return;
                };
                let cmd = match request.take {
                    Take::Multiple(End::Left, _) => "LPOP",
                    Take::Multiple(End::Right, _) => "RPOP",
                    Take::Sorted { maximum: true, .. } => "ZPOPMAX",
                    Take::Sorted { maximum: false, .. } => "ZPOPMIN",
                    _ => return,
                };
                args.extend([cmd.into(), actual.clone(), rows.len().to_string().into()]);
            }
            _ => return,
        }
        self.redis_hint = Some(Box::new(Hint {
            db,
            key: args[1].clone(),
            args,
        }));
    }

    pub(super) fn redis_disconnect_all(&mut self) {
        for (_, stream) in self.redis_peers.drain() {
            stream.peer.close.send_replace(true);
        }
    }

    pub(super) fn redis_publish(&mut self, changes: &[Change], hint: Option<&Hint>) {
        if changes.is_empty() {
            return;
        }
        let multi = changes.len() > 1;
        if multi {
            self.redis_peers.retain(|_, s| s.send(vec!["MULTI".into()]));
        }
        for change in changes {
            // Private databases (e.g. the function catalog) are not valid
            // SELECT targets. Require a fresh snapshot after metadata changes.
            if change.db >= 16 {
                self.redis_disconnect_all();
                return;
            }
            let args = if let Some(h) =
                hint.filter(|h| !multi && usize::from(change.db) == h.db && change.key == h.key)
            {
                match h.args[0].as_ref() {
                    b"PEXPIREAT" => match (change.value.is_some(), change.expires) {
                        (true, Some(at)) => Ok(vec![
                            "PEXPIREAT".into(),
                            change.key.clone(),
                            at.to_string().into(),
                        ]),
                        (true, None) => Ok(vec!["PERSIST".into(), change.key.clone()]),
                        _ => effect(change),
                    },
                    b"RESTORE" if change.value.is_some() => {
                        let mut args = h.args.clone();
                        if let Some(at) = change.expires {
                            args[2] = at.to_string().into();
                            if !args[4..].iter().any(|a| a.eq_ignore_ascii_case(b"ABSTTL")) {
                                args.push("ABSTTL".into());
                            }
                        }
                        Ok(args)
                    }
                    b"RESTORE" => effect(change),
                    _ => Ok(h.args.clone()),
                }
            } else {
                effect(change)
            };
            let Ok(args) = args else {
                self.redis_disconnect_all();
                return;
            };
            self.redis_peers
                .retain(|_, s| s.select(change.db) && s.send(args.clone()));
            if self.redis_peers.is_empty() {
                return;
            }
        }
        if multi {
            self.redis_peers.retain(|_, s| s.send(vec!["EXEC".into()]));
        }
    }

    pub(in crate::server) fn redis_heartbeat(&mut self) {
        let period = Duration::from_secs(self.ping_period.into());
        self.redis_peers.retain(|_, s| {
            if s.ping.elapsed() < period {
                return true;
            }
            s.ping = Instant::now();
            s.send(vec!["PING".into()])
        });
    }
}
