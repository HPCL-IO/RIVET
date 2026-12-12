use super::{Admin, Bytes, Engine, Peer, Reply, SYNTAX, Session, SocketAddr, eq, integer};
use crate::server::wire::{Format, Op};
use std::{collections::HashSet, fmt::Write, time::Instant};

pub(super) struct Details {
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
}

impl Admin {
    pub(in crate::server) fn open_client(
        &mut self,
        id: u64,
        addr: SocketAddr,
        peer: Peer,
        native: bool,
    ) {
        let now = Instant::now();
        self.clients.insert(id, (addr, peer));
        self.details.insert(
            id,
            Details {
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
            },
        );
    }
    pub(in crate::server) fn close_client(&mut self, id: u64) {
        self.clients.remove(&id);
        self.details.remove(&id);
    }
    pub(in crate::server) fn observe_client(&mut self, s: &Session, op: Op, now: Instant) {
        self.observe(
            s,
            op,
            now,
            super::super::transactions::single_db_operation(op),
        );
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
            d.multi = s.queue.as_ref().map(Vec::len);
            if previous != Op::Unknown && single_db {
                return;
            }
            d.name = s.name.clone().unwrap_or_default();
            d.user = s.user.clone();
            d.db = s.db;
            let sub = s.members.channels.len();
            let psub = s.members.patterns.len();
            d.subscriptions = [sub, psub, s.members.count() - sub - psub];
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
                "ERR Library name and version must contain printable characters without spaces",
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
            kind = Some(
                [b"normal".as_slice(), b"pubsub", b"replica", b"master"]
                    .into_iter()
                    .find(|k| eq(value, k))
                    .or_else(|| eq(value, b"slave").then_some(b"replica".as_slice()))
                    .ok_or(SYNTAX)?,
            );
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
        for (&id, (addr, _)) in &self.admin.clients {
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
                d.operation.name().to_ascii_lowercase()
            };
            let resp = match d.format {
                Format::Resp2 => "2",
                Format::Resp3 => "3",
                Format::Native => "rvt1",
            };
            writeln!(output, "id={id} addr={addr} name={} age={} idle={} flags={flags} db={} sub={sub} psub={psub} ssub={ssub} multi={} watch={} cmd={cmd} user={} resp={resp} lib-name={} lib-ver={}",
                field(&d.name), d.opened.elapsed().as_secs(), if id == s.id {0} else {d.active.elapsed().as_secs()},
                d.db, d.multi.map_or(-1, |n| n as i64), d.watched, field(&d.user), field(&d.library), field(&d.version)).unwrap();
        }
        Ok(Reply::Bulk(output.into()))
    }
}
