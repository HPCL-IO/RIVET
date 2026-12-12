mod stale;
pub(super) use stale::{MASTERDOWN, stale_control};

use super::db::cdc::{self, Source, Window};
use super::{
    Engine, Reply, Session,
    db::{Db, Object, eq, integer},
    persist,
};
use bincode::Options;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Write},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, watch};

mod embedded;
mod follower;
mod lineage;
pub use embedded::{EmbeddedReplica, ReplicaState, ReplicationCursor};
mod peer;
mod quorum;
mod redis;
mod transfer;
use lineage::Lineage;
use transfer::{Part, Transfer};

const HISTORY_LIMIT: usize = 32 * 1024 * 1024;
const HISTORY_BATCHES: usize = 8192;

#[derive(Clone, Default)]
pub struct ReplicaConfig {
    pub primary: Option<(String, u16)>,
    pub username: Option<Bytes>,
    pub password: Option<Bytes>,
    pub tls_ca: Option<std::path::PathBuf>,
    pub tls_name: Option<String>,
    pub identity: Option<crate::tls::Identity>,
}

pub(super) use follower::supervise;

#[derive(Serialize, Deserialize)]
struct Change {
    db: u8,
    key: Bytes,
    value: Option<Object>,
    expires: Option<i64>,
}

struct Batch {
    history: Bytes,
    revision: u64,
    changes: Vec<Change>,
    windows: Vec<Window>,
    size: usize,
}

impl Batch {
    fn write(&self, mut out: impl Write) -> io::Result<()> {
        out.write_all(&(self.changes.len() as u64).to_be_bytes())?;
        for change in &self.changes {
            persist::codec()
                .serialize_into(&mut out, change)
                .map_err(io::Error::other)?;
        }
        cdc::write_windows(&mut out, &self.windows)
    }
}

pub(super) struct Link {
    pub host: String,
    pub port: u16,
    pub connected: bool,
    pub epoch: Bytes,
    pub origin: Option<(Bytes, u64)>,
    pub applied: u64,
    pub durable: Option<u64>,
    pub journal_at: Option<u64>,
    pub ancestors: Vec<Bytes>,
    pub full_syncs: u64,
    pub partial_syncs: u64,
}

struct Downstream {
    addr: String,
    port: u16,
    applied: Option<u64>,
    durable: Option<u64>,
    offered: u64,
    acknowledged: Instant,
}

pub(super) struct Replication {
    progress: Option<Arc<embedded::Progress>>,
    quorum_owner: Option<u64>,
    pub id: Bytes,
    pub epoch: Bytes,
    pub revision: u64,
    pub upstream: Option<Link>,
    pub generation: u64,
    pub updates: watch::Sender<u64>,
    revisions: Vec<u64>,
    cdc_revisions: Vec<u64>,
    history: VecDeque<Arc<Batch>>,
    history_bytes: usize,
    lineage: Lineage,
    pub(super) ping_period: u32,
    redis_peers: HashMap<u64, redis::Stream>,
    redis_hint: Option<Box<redis::Hint>>,
    pub(super) allow_script_hint: bool,
    redis_batch: Option<Box<redis::Batch>>,
    redis_publications: Vec<(u8, Vec<Bytes>)>,
    peers: HashMap<u64, Downstream>,
    waits: Vec<Waiter>,
}

pub(super) struct SessionTransfer {
    stream: Transfer,
}

pub(super) enum Condition {
    Replicas {
        offset: u64,
        count: u64,
        durable: bool,
        local: i64,
    },
    CaughtUp {
        epoch: Bytes,
        offset: u64,
    },
}

struct Waiter {
    condition: Condition,
    until: Option<Instant>,
    tx: oneshot::Sender<(Reply, u64)>,
}

impl Replication {
    pub fn new(id: Bytes) -> Self {
        Self {
            progress: None,
            quorum_owner: None,
            epoch: id.clone(),
            id,
            revision: 0,
            upstream: None,
            generation: 0,
            updates: watch::channel(0).0,
            revisions: Vec::new(),
            cdc_revisions: Vec::new(),
            history: VecDeque::new(),
            history_bytes: 0,
            lineage: Lineage::default(),
            redis_peers: HashMap::new(),
            redis_hint: None,
            allow_script_hint: false,
            redis_batch: None,
            redis_publications: Vec::new(),
            ping_period: 10,
            peers: HashMap::new(),
            waits: Vec::new(),
        }
    }

    pub(super) fn can_skip_local_commit(&self, db: usize, revision: u64) -> bool {
        self.waits.is_empty() && self.revisions.get(db) == Some(&revision)
    }

    pub(super) fn record_local_revision(&mut self, db: usize, revision: u64) -> bool {
        let Some(previous) = self.revisions.get_mut(db) else {
            return false;
        };
        if std::mem::replace(previous, revision) != revision {
            self.advance_revision();
        }
        true
    }

    fn advance_revision(&mut self) {
        self.revision = self
            .revision
            .checked_add(1)
            .expect("replication revision exhausted");
    }

    pub fn record(&mut self, dbs: &mut [Db]) {
        let hint = self.redis_hint.take();
        let mut changes = Vec::new();
        let active = dbs[0].replica_keys.is_some();
        let mut changed = false;
        self.revisions.resize(dbs.len(), 0);
        for (i, db) in dbs.iter_mut().enumerate() {
            if i == super::cluster::RECEIPT_DB {
                if let Some(keys) = &mut db.replica_keys {
                    keys.clear();
                }
                continue;
            }
            changed |= self.revisions[i] != db.data.revision;
            self.revisions[i] = db.data.revision;
            if let Some(keys) = &mut db.replica_keys {
                changes.extend(keys.drain().map(|(key, effect)| Change {
                    db: i as u8,
                    key,
                    value: effect.value,
                    expires: effect.expires,
                }));
            }
        }
        let publications = std::mem::take(&mut self.redis_publications);
        if !self.redis_forward(&changes) && self.upstream.is_none() && !self.redis_peers.is_empty()
        {
            self.redis_publish(&changes, hint.as_deref(), &publications);
        }
        if self.upstream.is_some() || !changed || (active && changes.is_empty()) {
            return;
        }
        self.advance_revision();
        if !active {
            return;
        }
        let mut windows = Vec::new();
        self.cdc_revisions.resize(16, 0);
        for (i, db) in dbs.iter().take(16).enumerate() {
            let previous = std::mem::replace(&mut self.cdc_revisions[i], db.feed_position());
            if previous != db.feed_position() {
                windows.push(db.public_window(i as u8, previous));
            }
        }
        self.retain_batch(self.epoch.clone(), changes, windows);
    }

    fn retain_batch(&mut self, history: Bytes, changes: Vec<Change>, windows: Vec<Window>) {
        let overhead = persist::codec()
            .serialized_size(&windows)
            .ok()
            .and_then(|n| usize::try_from(n).ok())
            .and_then(|n| n.checked_add(8));
        let size = overhead.and_then(|base| {
            changes.iter().try_fold(base, |n, change| {
                let size = usize::try_from(persist::codec().serialized_size(change).ok()?).ok()?;
                n.checked_add(size)?
                    .checked_add(std::mem::size_of::<Change>())
            })
        });
        let Some(size) = size.filter(|n| *n <= HISTORY_LIMIT) else {
            self.history.clear();
            self.history_bytes = 0;
            return;
        };
        while self.history_bytes + size > HISTORY_LIMIT || self.history.len() >= HISTORY_BATCHES {
            self.history_bytes -= self.history.pop_front().unwrap().size;
        }
        self.history_bytes += size;
        self.history.push_back(Arc::new(Batch {
            history,
            revision: self.revision,
            changes,
            windows,
            size,
        }));
    }

    fn notify_readers(&self) {
        if let Some(progress) = &self.progress {
            progress.notify();
        }
    }
    pub(super) fn downstream(&self, id: u64) -> bool {
        self.peers.contains_key(&id) || self.redis_peers.contains_key(&id)
    }
    pub fn disconnect(&mut self, id: u64) {
        self.redis_peers.remove(&id);
        self.peers.remove(&id);
        if self.quorum_owner == Some(id) {
            self.quorum_owner = None;
        }
    }

    pub(super) fn count(&self, offset: u64, durable: bool) -> i64 {
        self.peers
            .values()
            .filter(|peer| {
                peer.port != 0
                    && (if durable { peer.durable } else { peer.applied })
                        .is_some_and(|n| n >= offset)
            })
            .count() as i64
    }

    pub(super) fn status(&self, condition: &Condition) -> (bool, Reply) {
        match condition {
            Condition::Replicas {
                offset,
                count,
                durable,
                local,
            } => {
                let n = self.count(*offset, *durable);
                (
                    n as u64 >= *count,
                    if *durable {
                        Reply::Array(vec![Reply::Int(*local), Reply::Int(n)])
                    } else {
                        Reply::Int(n)
                    },
                )
            }
            Condition::CaughtUp { epoch, offset } if self.lineage.accepts(epoch, *offset) => {
                let reached = self.revision >= *offset;
                (reached, Reply::Int(i64::from(reached)))
            }
            Condition::CaughtUp { epoch, offset } => match &self.upstream {
                Some(link) if link.origin.as_ref().is_some_and(|(id, _)| id == epoch) => {
                    let reached = link.origin.as_ref().unwrap().1 >= *offset;
                    (reached, Reply::Int(i64::from(reached)))
                }
                Some(link) if link.epoch.is_empty() || link.epoch == epoch => {
                    let reached = !link.epoch.is_empty() && link.applied >= *offset;
                    (reached, Reply::Int(i64::from(reached)))
                }
                None if self.epoch == epoch => {
                    let reached = self.revision >= *offset;
                    (reached, Reply::Int(i64::from(reached)))
                }
                _ => (true, Reply::error("ERR replication history changed")),
            },
        }
    }

    pub fn wake(&mut self) {
        if self.waits.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut pending = std::mem::take(&mut self.waits);
        pending.retain_mut(|waiter| !waiter.tx.is_closed());
        for waiter in pending {
            let (ready, reply) = self.status(&waiter.condition);
            if ready || waiter.until.is_some_and(|time| time <= now) {
                let _ = waiter.tx.send((reply, 0));
            } else {
                self.waits.push(waiter);
            }
        }
    }

    pub(super) fn wait(
        &mut self,
        condition: Condition,
        until: Option<Instant>,
    ) -> (super::Replies, Option<super::blocking::Waiting>) {
        let (ready, reply) = self.status(&condition);
        if ready {
            return (smallvec::smallvec![reply], None);
        }
        let (tx, rx) = oneshot::channel();
        self.waits.push(Waiter {
            condition,
            until,
            tx,
        });
        (
            super::Replies::new(),
            Some(super::blocking::Waiting {
                response: Some(rx),
                deadline: None,
                empty: Reply::Null,
            }),
        )
    }
}

impl Engine {
    pub(super) fn replication_request(&mut self, session: &mut Session, args: &[Bytes]) -> Reply {
        self.replication_rpc(session, args)
            .unwrap_or_else(|error| Reply::Error(format!("ERR replication: {error}")))
    }

    fn replication_rpc(&mut self, s: &mut Session, args: &[Bytes]) -> io::Result<Reply> {
        if args.first().is_some_and(|op| {
            [
                b"PLAN".as_slice(),
                b"PATCH",
                b"ATTACH",
                b"RESET",
                b"VIEW",
                b"STAGE",
            ]
            .iter()
            .any(|name| eq(op, name))
        }) {
            return self.quorum(s.id, args);
        }
        if args.first().is_some_and(|op| eq(op, b"JOURNAL")) {
            self.enable_history();
            return self.replication.journal(&args[1..]);
        }
        if let [op] = args
            && eq(op, b"CHUNK")
        {
            let transfer = s
                .replication_stream
                .as_mut()
                .ok_or_else(|| io::Error::other("no active transfer"))?;
            return match transfer.stream.0.try_recv() {
                Ok(Part::Data(data)) => Ok(Reply::Bulk(data)),
                Ok(Part::End(result)) => {
                    s.replication_stream = None;
                    result?;
                    Ok(Reply::Simple("END"))
                }
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => Ok(Reply::Null),
                Err(_) => {
                    s.replication_stream = None;
                    Err(io::Error::other("transfer interrupted"))
                }
            };
        }
        let [op, node, port, epoch, offset, durable] = args else {
            return Err(io::Error::other(
                "expected PULL node port epoch revision durable-revision",
            ));
        };
        let resume = eq(op, b"RESUME");
        if !(resume || eq(op, b"PULL"))
            || node.is_empty()
            || node.len() > 64
            || s.replication_stream.is_some()
        {
            return Err(io::Error::other("unexpected replication request"));
        }
        let number = |raw: &[u8]| integer(raw).map_err(io::Error::other);
        let port = u16::try_from(number(port)?).map_err(io::Error::other)?;
        let offset = u64::try_from(number(offset)?).map_err(io::Error::other)?;
        let durable = match number(durable)? {
            -1 => None,
            n => Some(u64::try_from(n).map_err(io::Error::other)?),
        };
        self.enable_history();
        let feed = &mut self.replication;
        if feed.upstream.as_ref().is_some_and(|l| l.origin.is_none()) {
            return Err(io::Error::other("initial replication in progress"));
        }
        let mut ancestors = feed
            .upstream
            .as_ref()
            .map(|link| link.ancestors.clone())
            .unwrap_or_default();
        ancestors.push(feed.id.clone());
        if ancestors.contains(node) || ancestors.len() > 32 || durable.is_some_and(|n| n > offset) {
            return Err(io::Error::other(
                "invalid replication topology or acknowledgement",
            ));
        }
        let valid = offset <= feed.revision
            && (epoch == &feed.epoch || feed.lineage.accepts(epoch, offset));
        let retained = offset == feed.revision
            || feed
                .history
                .front()
                .is_some_and(|first| offset.saturating_add(1) >= first.revision);
        if valid && retained && (resume || epoch != &feed.epoch) {
            return Ok(Reply::Array(vec![
                Reply::text("CONTINUE"),
                Reply::Bulk(feed.epoch.clone()),
                Reply::Int(offset as i64),
                Reply::Bulk(feed.epoch.clone()),
                Reply::Int(offset as i64),
                Reply::Array(ancestors.into_iter().map(Reply::Bulk).collect()),
                feed.lineage.reply(),
                Reply::Bulk(database_sources(&self.dbs)?),
            ]));
        }
        let peer = feed.peers.entry(s.id).or_insert_with(|| Downstream {
            addr: s.addr.ip().to_string(),
            port,
            applied: None,
            durable: None,
            offered: 0,
            acknowledged: Instant::now(),
        });
        if epoch == &feed.epoch && offset <= feed.revision {
            if offset <= peer.offered {
                peer.applied = Some(offset);
                peer.acknowledged = Instant::now();
                peer.durable = durable;
            }
            if offset == feed.revision {
                peer.offered = offset;
                return Ok(Reply::Array(vec![
                    Reply::text("IDLE"),
                    Reply::Bulk(feed.epoch.clone()),
                    Reply::Int(offset as i64),
                    Reply::Bulk(feed.epoch.clone()),
                    Reply::Int(feed.revision as i64),
                ]));
            }
            if let Some(first) = feed.history.front()
                && offset + 1 >= first.revision
            {
                let index = (offset + 1 - first.revision) as usize;
                if let Some(batch) = feed.history.get(index).cloned() {
                    peer.offered = batch.revision;
                    let mut reply = vec![
                        Reply::text("DELTA"),
                        Reply::Bulk(feed.epoch.clone()),
                        Reply::Int(batch.revision as i64),
                        Reply::Bulk(feed.epoch.clone()),
                        Reply::Int(batch.revision as i64),
                        Reply::Bulk(batch.history.clone()),
                    ];
                    if batch.size <= 64 * 1024 {
                        let mut data = Vec::new();
                        batch.write(&mut data)?;
                        reply.push(Reply::Bulk(data.into()));
                    } else {
                        s.replication_stream = Some(SessionTransfer {
                            stream: Transfer::start(move |w| batch.write(w))?,
                        });
                    }
                    return Ok(Reply::Array(reply));
                }
            }
        }
        peer.offered = feed.revision;
        let reply = Reply::Array(vec![
            Reply::text("FULL"),
            Reply::Bulk(feed.epoch.clone()),
            Reply::Int(feed.revision as i64),
            Reply::Bulk(feed.epoch.clone()),
            Reply::Int(feed.revision as i64),
            Reply::Array(ancestors.into_iter().map(Reply::Bulk).collect()),
            feed.lineage.reply(),
            Reply::Bulk(database_sources(&self.dbs)?),
        ]);
        let windows = self
            .dbs
            .iter()
            .take(16)
            .enumerate()
            .map(|(i, db)| db.public_window(i as u8, 0))
            .collect::<Vec<_>>();
        let snapshot = persist::Snapshot::for_replication(self, self.now());
        s.replication_stream = Some(SessionTransfer {
            stream: Transfer::start(move |mut w| {
                cdc::write_windows(&mut w, &windows)?;
                snapshot.write_rows(w)
            })?,
        });
        Ok(reply)
    }
}

fn database_sources(dbs: &[Db]) -> io::Result<Bytes> {
    let sources: Vec<Source> = dbs.iter().take(16).map(Db::feed_source).collect();
    persist::codec()
        .serialize(&sources)
        .map(Bytes::from)
        .map_err(io::Error::other)
}
fn timeout(arg: &[u8]) -> Result<Option<Instant>, &'static str> {
    let ms = u64::try_from(integer(arg)?).map_err(|_| "ERR negative timeout")?;
    if ms == 0 {
        Ok(None)
    } else {
        Instant::now()
            .checked_add(Duration::from_millis(ms))
            .map(Some)
            .ok_or("ERR timeout exceeds clock range")
    }
}

impl Engine {
    pub(super) fn replicaof(&mut self, args: &[Bytes]) -> Reply {
        let [host, port] = args else {
            return Reply::error(super::db::ARITY);
        };
        if eq(host, b"NO") && eq(port, b"ONE") {
            if self.replication.upstream.is_none() {
                return Reply::ok();
            }
            let mut nonce = [0u8; 16];
            if getrandom::fill(&mut nonce).is_err() {
                return Reply::error("ERR random source unavailable");
            }
            let feed = &mut self.replication;
            if feed
                .upstream
                .as_ref()
                .is_some_and(|link| link.origin.is_some())
            {
                feed.lineage.promote(feed.epoch.clone(), feed.revision);
            }
            feed.epoch = format!("{:032x}00000000", u128::from_be_bytes(nonce)).into();
            for (i, db) in self.dbs.iter_mut().take(16).enumerate() {
                db.promote_feed(format!("{}-{i}", String::from_utf8_lossy(&feed.epoch)).into());
            }
            feed.cdc_revisions = self.dbs.iter().take(16).map(Db::feed_position).collect();
            feed.upstream = None;
            feed.peers.clear();
            self.enable_history();
        } else {
            let Ok(port) =
                integer(port).and_then(|n| u16::try_from(n).map_err(|_| "ERR invalid port"))
            else {
                return Reply::error("ERR invalid primary port");
            };
            let Ok(host) = std::str::from_utf8(host) else {
                return Reply::error("ERR invalid primary host");
            };
            if host.is_empty()
                || host.len() > 255
                || !host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".:-_%".contains(&b))
            {
                return Reply::error("ERR invalid primary address");
            }
            if self
                .replication
                .upstream
                .as_ref()
                .is_some_and(|r| r.host == host && r.port == port)
            {
                return Reply::ok();
            }
            self.replication.redis_disconnect_all();
            if let Some(link) = &mut self.replication.upstream {
                link.host = host.into();
                link.port = port;
                link.connected = false;
            } else {
                self.replication.upstream = Some(Link {
                    host: host.into(),
                    port,
                    connected: false,
                    epoch: Bytes::new(),
                    origin: None,
                    applied: 0,
                    durable: None,
                    journal_at: None,
                    ancestors: Vec::new(),
                    full_syncs: 0,
                    partial_syncs: 0,
                });
            }
            for db in &mut self.dbs {
                db.blocked.close();
            }
        }
        self.replication.generation = self.replication.generation.wrapping_add(1);
        self.replication
            .updates
            .send_replace(self.replication.generation);
        self.replication.wake();
        Reply::ok()
    }

    pub(super) fn role(&self) -> Reply {
        let feed = &self.replication;
        if let Some(link) = &feed.upstream {
            return Reply::Array(vec![
                Reply::text("slave"),
                Reply::Bulk(link.host.clone().into()),
                Reply::Int(i64::from(link.port)),
                Reply::text(if link.connected {
                    "connected"
                } else {
                    "connect"
                }),
                Reply::Int(if link.epoch.is_empty() {
                    -1
                } else {
                    link.applied as i64
                }),
            ]);
        }
        Reply::Array(vec![
            Reply::text("master"),
            Reply::Int(feed.revision as i64),
            Reply::Array(
                feed.peers
                    .values()
                    .filter(|p| p.port != 0)
                    .filter_map(|p| {
                        Some(Reply::Array(vec![
                            Reply::Bulk(p.addr.clone().into()),
                            Reply::Bulk(p.port.to_string().into()),
                            Reply::Bulk(p.applied?.to_string().into()),
                        ]))
                    })
                    .collect(),
            ),
        ])
    }

    pub(super) fn repl_info(&self, out: &mut String) {
        use std::fmt::Write;
        out.push_str("# Replication\r\n");
        let feed = &self.replication;
        if let Some(link) = &feed.upstream {
            write!(out, "role:slave\r\nmaster_host:{}\r\nmaster_port:{}\r\nmaster_link_status:{}\r\nslave_repl_offset:{}\r\nslave_priority:100\r\nslave_read_only:1\r\nrivet_full_syncs:{}\r\nrivet_partial_syncs:{}\r\n",link.host,link.port,if link.connected {"up"} else {"down"}, link.applied,link.full_syncs,link.partial_syncs).unwrap();
        } else {
            out.push_str("role:master\r\n")
        }
        write!(
            out,
            "master_replid:{}\r\nmaster_repl_offset:{}\r\nconnected_slaves:{}\r\n",
            String::from_utf8_lossy(&feed.epoch),
            feed.revision,
            feed.count(0, false)
        )
        .unwrap();
        for (i, peer) in feed
            .peers
            .values()
            .filter(|p| p.port != 0 && p.applied.is_some())
            .enumerate()
        {
            write!(
                out,
                "slave{i}:ip={},port={},state=online,offset={},lag={}\r\n",
                peer.addr,
                peer.port,
                peer.applied.unwrap(),
                peer.acknowledged.elapsed().as_secs()
            )
            .unwrap();
        }
    }

    fn enable_history(&mut self) {
        if self.replication.upstream.is_none() {
            for db in &mut self.dbs {
                db.replica_keys.get_or_insert_with(Default::default);
            }
        }
    }
    pub(super) fn replrev(&mut self) -> Reply {
        self.enable_history();
        let (epoch, offset) = match &self.replication.upstream {
            Some(link) => link
                .origin
                .as_ref()
                .map(|(id, n)| (id, *n))
                .unwrap_or((&link.epoch, link.applied)),
            None => (&self.replication.epoch, self.replication.revision),
        };
        Reply::Array(vec![Reply::Bulk(epoch.clone()), Reply::Int(offset as i64)])
    }

    pub(super) fn wait_condition(
        s: &Session,
        op: super::Op,
        args: &[Bytes],
    ) -> Result<(Condition, Option<Instant>), &'static str> {
        match (op, args) {
            (super::Op::Wait, [count, ms]) => Ok((
                Condition::Replicas {
                    offset: s.last_replication,
                    count: u64::try_from(integer(count)?)
                        .map_err(|_| "ERR negative replica count")?,
                    durable: false,
                    local: 0,
                },
                timeout(ms)?,
            )),
            (super::Op::Rvwaitrev, [epoch, offset, ms]) => Ok((
                Condition::CaughtUp {
                    epoch: epoch.clone(),
                    offset: u64::try_from(integer(offset)?)
                        .map_err(|_| "ERR negative replication revision")?,
                },
                timeout(ms)?,
            )),
            _ => Err(super::db::ARITY),
        }
    }

    pub(super) fn can_accept_writes(&self) -> bool {
        let (required, lag) = self.admin.replica_guard();
        required == 0
            || lag == 0
            || self
                .replication
                .peers
                .values()
                .filter(|p| {
                    p.port != 0 && p.applied.is_some() && p.acknowledged.elapsed().as_secs() <= lag
                })
                .take(required)
                .count()
                == required
    }

    pub(super) fn readonly_replica(&self, op: super::Op, args: &[Bytes]) -> bool {
        self.replication.upstream.is_some() && self.requires_writable_db(op, args)
    }

    pub(super) fn requires_writable_db(&self, op: super::Op, args: &[Bytes]) -> bool {
        use super::Op::*;
        match op {
            Rvtrigger => !args
                .first()
                .is_some_and(|v| eq(v, b"LIST") || eq(v, b"STATUS")),
            Rvwasm => !args.first().is_some_and(|v| eq(v, b"LIST")),
            Function => args.first().is_some_and(|v| {
                [b"LOAD".as_slice(), b"FLUSH", b"DELETE", b"RESTORE"]
                    .iter()
                    .any(|n| eq(v, n))
            }),
            Fcall => !args
                .first()
                .and_then(|name| self.functions.flags(name))
                .is_some_and(|flags| flags.contains("no-writes")),
            Eval | Evalsha => {
                let source = args.first().and_then(|value| {
                    if op == Eval {
                        Some(value)
                    } else {
                        self.scripts.get(value.to_ascii_lowercase().as_slice())
                    }
                });
                // Without a shebang the operation is known only at redis.call.
                source.is_some_and(|src| matches!(super::scripts::eval_body(src), Ok((_, Some(flags))) if !flags.readonly))
            }
            Swapdb | Flushall | Flushdb | Rvcas | Rvlease => true,
            _ => super::transactions::data_command(op) && !super::read_only(op),
        }
    }
}
