use super::{Admin, Bytes, Engine, Peer, Reply, SYNTAX, Session, SocketAddr, eq, integer};
use crate::server::wire::{Format, Op};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use std::{
    collections::HashSet,
    fmt::Write,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(in crate::server) struct Buffers {
    pub(in crate::server) changed: tokio::sync::Notify,
    trim: AtomicUsize,
    input: AtomicUsize,
    free: AtomicUsize,
    output: AtomicUsize,
    capacity: AtomicUsize,
    peak: AtomicUsize,
    argv: AtomicUsize,
}
impl Buffers {
    pub(in crate::server) fn trim(&self) -> (bool, bool) {
        let flags = self.trim.swap(0, Relaxed);
        (flags & 1 != 0, flags & 2 != 0)
    }
    pub(in crate::server) fn observe(
        &self,
        input: &bytes::BytesMut,
        output: &Vec<u8>,
        argv: usize,
    ) {
        self.input.store(input.len(), Relaxed);
        self.free.store(input.capacity() - input.len(), Relaxed);
        self.output.store(output.len(), Relaxed);
        self.capacity.store(output.capacity(), Relaxed);
        if output.len() > self.peak.load(Relaxed) {
            self.peak.store(output.len(), Relaxed);
        }
        self.argv.store(argv, Relaxed);
    }
}

pub(super) struct Details {
    subcommand: Option<String>,
    opened: Instant,
    active: Instant,
    name: Bytes,
    user: Bytes,
    library: Bytes,
    version: Bytes,
    db: usize,
    subscriptions: [usize; 3],
    multi: Option<usize>,
    watched: usize,
    format: Format,
    operation: Op,
    local: Option<SocketAddr>,
    descriptor: i64,
    io: Option<Arc<Buffers>>,
    resp_transport: bool,
    no_evict: bool,
    multi_bytes: usize,
}

impl Admin {
    pub(in crate::server) fn cron(&mut self) -> (Duration, bool) {
        let period = Duration::from_nanos(1_000_000_000 / u64::from(self.settings.hz));
        let elapsed = self.last_cron.elapsed();
        if elapsed < period {
            return (period, false);
        }
        self.last_cron +=
            elapsed - Duration::from_nanos((elapsed.as_nanos() % period.as_nanos()) as u64);
        (period, true)
    }

    pub(in crate::server) fn maintain_buffers(&mut self) {
        let now = Instant::now();
        if now.duration_since(self.last_buffer_tick) < Duration::from_millis(100) {
            return;
        }
        self.last_buffer_tick = now;
        for (id, d) in &self.details {
            if let Some((_, peer)) = self.clients.get(id) {
                peer.pressure.check(&peer.close);
            }
            let Some(b) = &d.io else {
                continue;
            };
            let pending = b.input.load(Relaxed);
            let free = b.free.load(Relaxed);
            let idle = now.duration_since(d.active);
            let trim_input = free > 0
                && (pending == 0 && idle >= Duration::from_secs(2)
                    || free > 32768
                        && (pending == 0 || idle >= Duration::from_secs(2))
                        && pending.saturating_mul(2) < free);
            let trim_output = self
                .reply_peak_interval
                .is_some_and(|period| idle >= period)
                && b.capacity.load(Relaxed) > 1024;
            if self
                .reply_peak_interval
                .is_some_and(|period| idle >= period)
            {
                b.peak.store(b.output.load(Relaxed), Relaxed);
            }
            let flags = usize::from(trim_input) | usize::from(trim_output) << 1;
            if flags != 0 && b.trim.fetch_or(flags, Relaxed) == 0 {
                b.changed.notify_one();
            }
        }
    }
    pub(in crate::server) fn reply_peak_interval(
        &mut self,
        value: &Bytes,
    ) -> Result<Reply, &'static str> {
        self.reply_peak_interval = if eq(value, b"never") {
            None
        } else if eq(value, b"reset") {
            Some(Duration::from_secs(5))
        } else {
            Some(Duration::from_millis(
                u64::try_from(integer(value)?)
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or(SYNTAX)?,
            ))
        };
        Ok(Reply::ok())
    }
    pub(super) fn update_output_limits(&self, limits: super::output::Limits) {
        for (id, d) in &self.details {
            if d.resp_transport
                && let Some((_, peer)) = self.clients.get(id)
            {
                peer.pressure.configure(limits, &peer.close);
            }
        }
    }
    pub(in crate::server) fn open_client(
        &mut self,
        id: u64,
        addr: SocketAddr,
        peer: Peer,
        native: bool,
    ) {
        let now = Instant::now();
        if !native {
            peer.pressure.configure(
                self.settings
                    .output_limits
                    .for_backlog(self.settings.backlog),
                &peer.close,
            );
        }
        self.clients.insert(id, (addr, peer));
        self.details.insert(
            id,
            Details {
                subcommand: None,
                opened: now,
                active: now,
                name: Bytes::new(),
                user: Bytes::from_static(b"default"),
                library: Bytes::new(),
                version: Bytes::new(),
                db: 0,
                subscriptions: [0; 3],
                multi: None,
                watched: 0,
                format: if native {
                    Format::Native
                } else {
                    Format::Resp2
                },
                operation: Op::Unknown,
                local: None,
                descriptor: -1,
                io: None,
                resp_transport: !native,
                no_evict: false,
                multi_bytes: 0,
            },
        );
    }
    pub(in crate::server) fn close_client(&mut self, id: u64) {
        self.blocked_slow.remove(&id);
        self.clients.remove(&id);
        self.details.remove(&id);
    }
    pub(in crate::server) fn attach_socket(
        &mut self,
        id: u64,
        local: Option<SocketAddr>,
        fd: i64,
        buffers: Arc<Buffers>,
    ) {
        if let Some(details) = self.details.get_mut(&id) {
            details.local = local;
            details.descriptor = fd;
            details.io = Some(buffers);
        }
    }
    pub(in crate::server) fn observe_client(
        &mut self,
        s: &Session,
        r: &crate::server::Request,
        now: Instant,
    ) {
        let op = r.op;
        self.observe(
            s,
            op,
            now,
            super::super::transactions::single_db_operation(op),
        );
        if crate::server::acl::has_subcommand(op)
            && let Some(d) = self.details.get_mut(&s.id)
        {
            d.subcommand = Some(crate::server::acl::name(op, &r.args));
        }
    }

    pub(in crate::server) fn observe(
        &mut self,
        s: &Session,
        op: Op,
        now: Instant,
        single_db: bool,
    ) {
        if let Some(d) = self.details.get_mut(&s.id) {
            d.active = now;
            let previous = std::mem::replace(&mut d.operation, op);
            d.subcommand = None;
            d.multi = s.queue.as_ref().map(Vec::len);
            d.multi_bytes = s.queued_bytes;
            if previous != Op::Unknown && single_db {
                return;
            }
            d.name = s.name.clone().unwrap_or_default();
            d.user = s.user.clone();
            d.no_evict = s.no_evict;
            d.db = s.db;
            let sub = s.members.channels.len();
            let psub = s.members.patterns.len();
            d.subscriptions = [sub, psub, s.members.count() - sub - psub];
            if d.resp_transport {
                let class = if s.redis_reader.psync.is_some() || s.redis_reader.snapshot.is_some() {
                    super::output::Class::Replica
                } else if s.members.count() != 0 {
                    super::output::Class::Pubsub
                } else {
                    super::output::Class::Normal
                };
                s.peer.pressure.classify(class, &s.peer.close);
            }
            d.watched = s.watches.len();
            d.format = s.format;
        }
    }
    pub(in crate::server) fn client_library(
        &mut self,
        id: u64,
        field: &[u8],
        value: &Bytes,
    ) -> Result<Reply, &'static str> {
        if !value.iter().all(u8::is_ascii_graphic) {
            return Err(
                "ERR Library name and version cannot contain spaces, newlines or control characters",
            );
        }
        if let Some(d) = self.details.get_mut(&id) {
            if eq(field, b"LIB-NAME") {
                d.library = value.clone();
            } else {
                d.version = value.clone();
            }
        }
        Ok(Reply::ok())
    }
}

fn field(value: &[u8]) -> String {
    let mut out = String::new();
    for &b in value {
        if b.is_ascii_graphic() && b != b'\\' {
            out.push(char::from(b));
        } else {
            write!(out, "\\x{b:02x}").unwrap();
        }
    }
    out
}

impl Engine {
    pub(in crate::server) fn maintain_client_buffers(&mut self) {
        self.admin.maintain_buffers();
        let (amount, percent) = self.admin.settings.clients_memory;
        let limit = if percent {
            self.admin.settings.memory.saturating_mul(amount) / 100
        } else {
            amount
        };
        if limit == 0 {
            return;
        }
        let mut total = 0u64;
        let mut candidates = Vec::new();
        for (id, detail) in &self.admin.details {
            if self.replication.downstream(*id) || detail.no_evict {
                continue;
            }
            let Some((_, peer)) = self.admin.clients.get(id) else {
                continue;
            };
            if *peer.close.borrow() {
                continue;
            }
            let bytes = size_of::<Session>()
                + detail.multi_bytes
                + peer
                    .pressure
                    .memory(detail.io.as_ref().map_or(0, |b| b.capacity.load(Relaxed)))
                    .1
                + detail.io.as_ref().map_or(0, |b| {
                    b.input.load(Relaxed) + b.free.load(Relaxed) + b.argv.load(Relaxed)
                });
            total = total.saturating_add(bytes as u64);
            candidates.push((bytes, *id));
        }
        let limit = limit.max(128 * 1024);
        if total > limit {
            candidates.sort_unstable();
            for (bytes, id) in candidates.into_iter().rev() {
                self.admin.clients[&id].1.close.send_replace(true);
                total = total.saturating_sub(bytes as u64);
                if total <= limit {
                    break;
                }
            }
        }
    }
    pub(super) fn kill_clients(
        &mut self,
        s: &mut Session,
        args: &[Bytes],
    ) -> Result<Reply, &'static str> {
        if args.is_empty() {
            return Err("ERR wrong number of arguments for 'client|kill' command");
        }
        let legacy = args.len() == 1;
        let mut skip = !legacy;
        let (mut id, mut remote, mut local, mut kind, mut user, mut age) =
            (None, None, None, None, None, None);
        if legacy {
            remote = Some(&args[0]);
        } else {
            let pairs = args.chunks_exact(2);
            if !pairs.remainder().is_empty() {
                return Err(SYNTAX);
            }
            for p in pairs {
                if eq(&p[0], b"ID") {
                    id = Some(
                        integer(&p[1])
                            .ok()
                            .filter(|v| *v > 0)
                            .ok_or("ERR client-id should be greater than 0")?
                            as u64,
                    );
                } else if eq(&p[0], b"ADDR") {
                    remote = Some(&p[1]);
                } else if eq(&p[0], b"LADDR") {
                    local = Some(&p[1]);
                } else if eq(&p[0], b"USER") {
                    if !self.acl.has_user(&p[1]) {
                        return Err("ERR No such user");
                    }
                    user = Some(&p[1]);
                } else if eq(&p[0], b"MAXAGE") {
                    let value = integer(&p[1])?;
                    if value < 0 {
                        return Err("ERR MAXAGE should be greater than 0");
                    }
                    age = Some(value as u64);
                } else if eq(&p[0], b"TYPE") {
                    kind = Some(client_type(&p[1]).ok_or("ERR Unknown client type")?);
                } else if eq(&p[0], b"SKIPME") {
                    if eq(&p[1], b"YES") {
                        skip = true;
                    } else if eq(&p[1], b"NO") {
                        skip = false;
                    } else {
                        return Err(SYNTAX);
                    }
                } else {
                    return Err(SYNTAX);
                }
            }
        }
        let mut count = 0;
        for (&cid, (addr, peer)) in &self.admin.clients {
            let Some(d) = self.admin.details.get(&cid) else {
                continue;
            };
            let class = if self.replication.downstream(cid) {
                &b"replica"[..]
            } else if d.subscriptions.iter().sum::<usize>() > 0 {
                b"pubsub"
            } else {
                b"normal"
            };
            if skip && cid == s.id
                || id.is_some_and(|v| v != cid)
                || remote.is_some_and(|v| v.as_ref() != addr.to_string().as_bytes())
                || local.is_some_and(|v| {
                    d.local
                        .is_none_or(|a| v.as_ref() != a.to_string().as_bytes())
                })
                || kind.is_some_and(|k| k != class)
                || user.is_some_and(|u| *u != d.user)
                || age.is_some_and(|v| d.opened.elapsed().as_secs() < v)
            {
                continue;
            }
            if cid == s.id {
                s.quit = true;
            } else {
                peer.close.send_replace(true);
            }
            count += 1;
        }
        if legacy && count == 0 {
            return Err("ERR No such client");
        }
        Ok(if legacy {
            Reply::ok()
        } else {
            Reply::Int(count)
        })
    }
    pub(super) fn client_list(
        &self,
        s: &Session,
        args: &[Bytes],
        own: bool,
    ) -> Result<Reply, &'static str> {
        let mut kind = None;
        let mut ids = HashSet::new();
        let mut rest = args;
        if let [opt, value, tail @ ..] = rest
            && eq(opt, b"TYPE")
        {
            kind = Some(client_type(value).ok_or(SYNTAX)?);
            rest = tail;
        }
        if !rest.is_empty() {
            if rest.len() < 2 || !eq(&rest[0], b"ID") {
                return Err(SYNTAX);
            }
            for id in &rest[1..] {
                ids.insert(u64::try_from(integer(id)?).map_err(|_| SYNTAX)?);
            }
        }
        let mut output = String::new();
        for (&id, (addr, peer)) in &self.admin.clients {
            if own && id != s.id || !ids.is_empty() && !ids.contains(&id) {
                continue;
            }
            let Some(d) = self.admin.details.get(&id) else {
                continue;
            };
            let [sub, psub, ssub] = d.subscriptions;
            let (class, mut flags) = if self.replication.downstream(id) {
                (b"replica".as_slice(), "S".to_string())
            } else if sub + psub + ssub > 0 {
                (b"pubsub".as_slice(), "P".to_string())
            } else {
                (b"normal".as_slice(), String::new())
            };
            if kind.is_some_and(|k| k != class) {
                continue;
            }
            if d.multi.is_some() {
                flags.push('x');
            }
            if d.no_evict {
                flags.push('e');
            }
            if self.dbs[d.db].blocked.contains(id) {
                flags.push('b');
            }
            if flags.is_empty() {
                flags.push('N');
            }
            let cmd = if id == s.id {
                if own {
                    "client|info".into()
                } else {
                    "client|list".into()
                }
            } else {
                d.subcommand
                    .clone()
                    .unwrap_or_else(|| d.operation.name().to_ascii_lowercase())
            };
            let resp = match d.format {
                Format::Resp2 => "2",
                Format::Resp3 => "3",
                Format::Native => "rvt1",
            };
            let counters = d.io.as_deref();
            let (qbuf, free, obl, rbs, rbp, argv) = counters.map_or((0, 0, 0, 0, 0, 0), |v| {
                (
                    v.input.load(Relaxed),
                    v.free.load(Relaxed),
                    v.output.load(Relaxed),
                    v.capacity.load(Relaxed),
                    v.peak.load(Relaxed),
                    v.argv.load(Relaxed),
                )
            });
            let oll = peer.tx.max_capacity() - peer.tx.capacity();
            let (omem, output_memory) = peer.pressure.memory(rbs);
            let total =
                std::mem::size_of::<Session>() + qbuf + free + output_memory + d.multi_bytes + argv;
            let events = if obl > 0 || oll > 0 { "rw" } else { "r" };
            let local = d.local.map(|v| v.to_string()).unwrap_or_default();
            writeln!(output, "id={id} addr={addr} laddr={local} fd={} name={} age={} idle={} flags={flags} db={} sub={sub} psub={psub} ssub={ssub} multi={} watch={} qbuf={qbuf} qbuf-free={free} argv-mem={argv} multi-mem={} rbs={rbs} rbp={rbp} obl={obl} oll={oll} omem={omem} tot-mem={total} events={events} cmd={cmd} user={} redir={} resp={resp} lib-name={} lib-ver={}",
                d.descriptor,
                field(&d.name), d.opened.elapsed().as_secs(), if id == s.id {0} else {d.active.elapsed().as_secs()},
                d.db, d.multi.map_or(-1, |n| n as i64), d.watched, d.multi_bytes, field(&d.user), self.tracking.redirect_id(id), field(&d.library), field(&d.version)).unwrap();
        }
        Ok(Reply::Bulk(output.into()))
    }
}
fn client_type(value: &[u8]) -> Option<&'static [u8]> {
    [b"normal".as_slice(), b"pubsub", b"replica", b"master"]
        .into_iter()
        .find(|k| eq(value, k))
        .or_else(|| eq(value, b"slave").then_some(&b"replica"[..]))
}
