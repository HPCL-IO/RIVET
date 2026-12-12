//! Legacy Redis SYNC readers. They have no offset or durability acknowledgement,
//! so they never contribute to WAIT, WAITAOF or native partial synchronization.
use super::{Change, Engine, Object, Replication, Session};
use crate::server::{Format, Peer, Reply, db::rdb};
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

impl Replication {
    pub(super) fn redis_disconnect_all(&mut self) {
        for (_, stream) in self.redis_peers.drain() {
            stream.peer.close.send_replace(true);
        }
    }

    pub(super) fn redis_publish(&mut self, changes: &[Change]) {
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
            let Ok(args) = effect(change) else {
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
