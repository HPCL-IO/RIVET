use super::{
    Engine, Session, acl,
    db::{ARITY, SYNTAX, eq, integer},
    wire::{Format, Op, Reply, Request},
};
use bytes::Bytes;
use std::collections::{BTreeSet, HashMap, HashSet};

const CHANNEL: &[u8] = b"__redis__:invalidate";
const MAX_READS: usize = 65536;

#[derive(Default)]
struct Options {
    redirect: Option<u64>,
    broadcast: bool,
    prefixes: BTreeSet<Bytes>,
    noloop: bool,
    optin: bool,
    optout: bool,
    next: Option<bool>,
    broken: bool,
    keys: HashSet<Bytes>,
}

#[derive(Default)]
pub(super) struct Tracking {
    clients: HashMap<u64, Options>,
    readers: HashMap<Bytes, HashSet<u64>>,
    formats: HashMap<u64, Format>,
}

impl Tracking {
    pub fn enabled(&self) -> bool {
        !self.clients.is_empty()
    }

    pub fn active(&self, id: u64) -> bool {
        self.clients.contains_key(&id)
    }

    pub fn format(&mut self, id: u64, format: Format) {
        self.formats.insert(id, format);
    }

    fn remove(&mut self, id: u64) {
        if let Some(options) = self.clients.remove(&id) {
            for key in options.keys {
                if let Some(readers) = self.readers.get_mut(&key) {
                    readers.remove(&id);
                    if readers.is_empty() {
                        self.readers.remove(&key);
                    }
                }
            }
        }
    }
}

impl Options {
    fn info(&self, active: bool) -> Reply {
        let mut flags = vec![Reply::text(if active { "on" } else { "off" })];
        for (value, name) in [
            (self.broadcast, "bcast"),
            (self.optin, "optin"),
            (self.optout, "optout"),
            (self.noloop, "noloop"),
            (self.broken, "broken_redirect"),
            (self.next == Some(true), "caching-yes"),
            (self.next == Some(false), "caching-no"),
        ] {
            if value {
                flags.push(Reply::text(name));
            }
        }
        Reply::Map(vec![
            (Reply::text("flags"), Reply::Set(flags)),
            (
                Reply::text("redirect"),
                Reply::Int(if active {
                    self.redirect.unwrap_or(0) as i64
                } else {
                    -1
                }),
            ),
            (
                Reply::text("prefixes"),
                Reply::Array(self.prefixes.iter().cloned().map(Reply::Bulk).collect()),
            ),
        ])
    }
}

impl Engine {
    pub(super) fn forget_tracking(&mut self, id: u64) {
        self.tracking.remove(id);
        if !self.tracking.enabled() {
            for db in &mut self.dbs {
                db.invalidations = None;
            }
        }
    }

    pub(super) fn disconnect_tracking(&mut self, id: u64) {
        self.forget_tracking(id);
        self.tracking.formats.remove(&id);
        for (source, options) in &mut self.tracking.clients {
            if options.redirect == Some(id) {
                options.broken = true;
                if self.tracking.formats.get(source) == Some(&Format::Resp3)
                    && let Some((_, peer)) = self.admin.clients.get(source)
                {
                    peer.deliver(
                        Reply::Push(vec![
                            Reply::text("tracking-redir-broken"),
                            Reply::Int(id as i64),
                        ]),
                        128,
                    );
                }
            }
        }
    }

    pub(super) fn tracking_command(
        &mut self,
        session: &Session,
        args: &[Bytes],
    ) -> Result<Reply, &'static str> {
        let (sub, a) = args.split_first().ok_or(ARITY)?;
        let id = session.id;
        if eq(sub, b"GETREDIR") && a.is_empty() {
            return Ok(Reply::Int(
                self.tracking
                    .clients
                    .get(&id)
                    .map_or(-1, |s| s.redirect.unwrap_or(0) as i64),
            ));
        }
        if eq(sub, b"TRACKINGINFO") && a.is_empty() {
            return Ok(self
                .tracking
                .clients
                .get(&id)
                .map_or_else(|| Options::default().info(false), |s| s.info(true)));
        }
        if eq(sub, b"CACHING") && a.len() == 1 {
            let options = self
                .tracking
                .clients
                .get_mut(&id)
                .ok_or("ERR CLIENT CACHING can be called only when tracking is enabled")?;
            options.next = if eq(&a[0], b"YES") && options.optin {
                Some(true)
            } else if eq(&a[0], b"NO") && options.optout {
                Some(false)
            } else {
                return Err("ERR CLIENT CACHING requires matching OPTIN or OPTOUT mode");
            };
            return Ok(Reply::ok());
        }
        if !eq(sub, b"TRACKING") || a.is_empty() {
            return Err(SYNTAX);
        }
        if a.len() == 1 && eq(&a[0], b"OFF") {
            self.forget_tracking(id);
            return Ok(Reply::ok());
        }
        if !eq(&a[0], b"ON") {
            return Err(SYNTAX);
        }
        let mut next = Options::default();
        let mut words = a[1..].iter();
        while let Some(flag) = words.next() {
            if eq(flag, b"BCAST") {
                next.broadcast = true;
            } else if eq(flag, b"NOLOOP") {
                next.noloop = true;
            } else if eq(flag, b"OPTIN") {
                next.optin = true;
            } else if eq(flag, b"OPTOUT") {
                next.optout = true;
            } else if eq(flag, b"PREFIX") {
                next.prefixes.insert(words.next().ok_or(SYNTAX)?.clone());
            } else if eq(flag, b"REDIRECT") && next.redirect.is_none() {
                let target =
                    u64::try_from(integer(words.next().ok_or(SYNTAX)?)?).map_err(|_| SYNTAX)?;
                if !self.admin.clients.contains_key(&target) {
                    return Err("ERR The client ID you want redirect to does not exist");
                }
                next.redirect = Some(target);
            } else {
                return Err(SYNTAX);
            }
        }
        if !next.broadcast && !next.prefixes.is_empty() {
            return Err("ERR PREFIX option requires BCAST mode to be enabled");
        }
        if next.broadcast && (next.optin || next.optout) {
            return Err("ERR OPTIN and OPTOUT are not compatible with BCAST");
        }
        if next.optin && next.optout {
            return Err("ERR OPTIN and OPTOUT are mutually exclusive");
        }
        if let Some(previous) = self.tracking.clients.get_mut(&id) {
            if previous.broadcast != next.broadcast
                || previous.optin != next.optin
                || previous.optout != next.optout
            {
                return Err("ERR Disable tracking before switching tracking modes");
            }
            next.prefixes.extend(previous.prefixes.iter().cloned());
        }
        if next.broadcast && next.prefixes.is_empty() {
            next.prefixes.insert(Bytes::new());
        }
        if next
            .prefixes
            .iter()
            .zip(next.prefixes.iter().skip(1))
            .any(|(a, b)| b.starts_with(a))
        {
            return Err("ERR Prefixes overlap");
        }
        if let Some(prev) = self.tracking.clients.remove(&id) {
            next.keys = prev.keys;
        }
        let first = !self.tracking.enabled();
        self.tracking.clients.insert(id, next);
        if first {
            for db in &mut self.dbs {
                db.invalidations.get_or_insert_with(Vec::new);
            }
        }
        Ok(Reply::ok())
    }

    pub(super) fn track_read(
        &mut self,
        s: &Session,
        r: &Request,
        reply: &Reply,
        script: Option<HashSet<Bytes>>,
    ) {
        let Some(options) = self.tracking.clients.get_mut(&s.id) else {
            return;
        };
        if r.op == Op::Client && r.args.first().is_some_and(|a| eq(a, b"CACHING")) {
            return;
        }
        let allowed = options.next.take().unwrap_or(!options.optin);
        if options.broadcast
            || !allowed
            || reply.error_message().is_some()
            || script.is_none() && !super::read_only(r.op)
        {
            return;
        }
        let keys = if let Some(keys) = script {
            keys.into_iter().collect::<Vec<_>>()
        } else {
            let Ok(targets) = acl::keys::targets(r.op, &acl::name(r.op, &r.args), &r.args) else {
                return;
            };
            targets
                .keys
                .into_iter()
                .filter(|(_, mode)| *mode != acl::keys::Access::Write)
                .map(|(key, _)| key.clone())
                .collect()
        };
        if self.tracking.readers.len() + keys.len() > MAX_READS {
            self.invalidate_all();
        }
        let options = self.tracking.clients.get_mut(&s.id).unwrap();
        for key in keys {
            if options.keys.insert(key.clone()) {
                self.tracking.readers.entry(key).or_default().insert(s.id);
            }
        }
    }

    fn send_invalidations(&self, id: u64, keys: Option<Vec<Bytes>>) {
        let Some(options) = self.tracking.clients.get(&id) else {
            return;
        };
        let target = options.redirect.unwrap_or(id);
        let Some((_, peer)) = self.admin.clients.get(&target) else {
            return;
        };
        let payload = match keys {
            None => Reply::Null,
            Some(keys) => {
                let available: Vec<_> = keys
                    .into_iter()
                    .filter(|k| {
                        self.acl.client_reads_key(id, k)
                            && (target == id || self.acl.client_reads_key(target, k))
                    })
                    .map(Reply::Bulk)
                    .collect();
                if available.is_empty() {
                    return;
                }
                Reply::Array(available)
            }
        };
        let cost = match &payload {
            Reply::Array(a) => {
                a.iter()
                    .map(|k| match k {
                        Reply::Bulk(v) => v.len() + 24,
                        _ => 0,
                    })
                    .sum::<usize>()
                    + 128
            }
            _ => 128,
        };
        let reply = if self
            .tracking
            .formats
            .get(&target)
            .copied()
            .unwrap_or(Format::Resp2)
            == Format::Resp2
        {
            if options.redirect.is_none() || !self.hub.subscribed(target, CHANNEL) {
                return;
            }
            Reply::Push(vec![
                Reply::text("message"),
                Reply::Bulk(Bytes::from_static(CHANNEL)),
                payload,
            ])
        } else {
            Reply::Push(vec![Reply::text("invalidate"), payload])
        };
        peer.deliver(reply, cost);
    }

    pub(super) fn invalidate_all(&mut self) {
        self.tracking.readers.clear();
        for options in self.tracking.clients.values_mut() {
            options.keys.clear();
        }
        for id in self.tracking.clients.keys() {
            self.send_invalidations(*id, None);
        }
    }

    pub(super) fn publish_invalidations(&mut self, writer: Option<u64>) {
        if !self.tracking.enabled() {
            return;
        }
        let mut keys = BTreeSet::new();
        let mut flush = false;
        for db in &mut self.dbs[..16] {
            if let Some(changed) = &mut db.invalidations {
                for k in changed.drain(..) {
                    if let Some(k) = k {
                        keys.insert(k);
                    } else {
                        flush = true;
                    }
                }
            }
        }
        if flush {
            self.invalidate_all();
            return;
        }
        let mut recipients: HashMap<u64, Vec<Bytes>> = HashMap::new();
        for k in keys {
            if let Some(ids) = self.tracking.readers.remove(&k) {
                for id in ids {
                    if let Some(options) = self.tracking.clients.get_mut(&id) {
                        options.keys.remove(&k);
                        if !options.noloop || writer != Some(id) {
                            recipients.entry(id).or_default().push(k.clone());
                        }
                    }
                }
            }
            for (&id, o) in &self.tracking.clients {
                if o.broadcast
                    && (!o.noloop || writer != Some(id))
                    && o.prefixes.iter().any(|p| k.starts_with(p))
                {
                    recipients.entry(id).or_default().push(k.clone());
                }
            }
        }
        for (id, keys) in recipients {
            self.send_invalidations(id, Some(keys));
        }
    }
}
