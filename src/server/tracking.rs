use super::{
    Engine, Session, acl,
    db::{ARITY, SYNTAX, eq, integer},
    wire::{Format, NamedRequest as Request, Op, Reply},
};
use bytes::Bytes;
use std::collections::{BTreeSet, HashMap, HashSet};

const CHANNEL: &[u8] = b"__redis__:invalidate";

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
    pub(super) fn counts(&self) -> (usize, usize, usize, usize) {
        let items = self.readers.values().map(HashSet::len).sum();
        let prefixes = self
            .clients
            .values()
            .flat_map(|o| &o.prefixes)
            .collect::<HashSet<_>>()
            .len();
        (self.clients.len(), items, self.readers.len(), prefixes)
    }

    pub fn enabled(&self) -> bool {
        !self.clients.is_empty()
    }

    pub fn active(&self, id: u64) -> bool {
        self.clients.contains_key(&id)
    }
    pub(super) fn redirect_id(&self, id: u64) -> i64 {
        self.clients
            .get(&id)
            .map_or(-1, |s| s.redirect.unwrap_or(0) as i64)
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
                db.invalidations_seen = 0;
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
            return Ok(Reply::Int(self.tracking.redirect_id(id)));
        }
        if eq(sub, b"TRACKINGINFO") && a.is_empty() {
            return Ok(self
                .tracking
                .clients
                .get(&id)
                .map_or_else(|| Options::default().info(false), |s| s.info(true)));
        }
        if eq(sub, b"CACHING") {
            if a.len() != 1 {
                return Err("ERR wrong number of arguments for 'client|caching' command");
            }
            let options = self
                .tracking
                .clients
                .get_mut(&id)
                .ok_or("ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled")?;
            options.next = if eq(&a[0], b"YES") {
                if !options.optin {
                    return Err(
                        "ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
                    );
                }
                Some(true)
            } else if eq(&a[0], b"NO") {
                if !options.optout {
                    return Err(
                        "ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
                    );
                }
                Some(false)
            } else {
                return Err(SYNTAX);
            };
            return Ok(Reply::ok());
        }
        if !eq(sub, b"TRACKING") || a.is_empty() {
            return Err(SYNTAX);
        }
        let off = eq(&a[0], b"OFF");
        if !off && !eq(&a[0], b"ON") {
            return Err(SYNTAX);
        }
        let mut next = Options::default();
        let mut prefixes = Vec::new();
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
                prefixes.push(words.next().ok_or(SYNTAX)?.clone());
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
        if off {
            self.forget_tracking(id);
            return Ok(Reply::ok());
        }
        if !next.broadcast && !prefixes.is_empty() {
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
                || previous.optin && next.optout
                || previous.optout && next.optin
            {
                return Err("ERR Disable tracking before switching tracking modes");
            }
            next.prefixes.extend(previous.prefixes.iter().cloned());
        }
        if next.broadcast && prefixes.is_empty() && next.prefixes.is_empty() {
            prefixes.push(Bytes::new());
        }
        for (position, prefix) in prefixes.iter().enumerate() {
            if let Some(other) = next
                .prefixes
                .iter()
                .chain(prefixes[position + 1..].iter())
                .find(|other| other.starts_with(prefix) || prefix.starts_with(other))
            {
                return Ok(Reply::Error(format!(
                    "ERR Prefix '{}' overlaps with '{}'",
                    String::from_utf8_lossy(prefix),
                    String::from_utf8_lossy(other)
                )));
            }
        }
        next.prefixes.extend(prefixes);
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
        let options = self.tracking.clients.get_mut(&s.id).unwrap();
        for key in keys {
            if options.keys.insert(key.clone()) {
                self.tracking.readers.entry(key).or_default().insert(s.id);
            }
        }
        self.limit_tracking_table();
    }

    pub(super) fn limit_tracking_table(&mut self) {
        let limit = self.tracking_limit();
        if limit == 0 || self.tracking.readers.len() <= limit {
            return;
        }
        let victims: Vec<_> = self
            .tracking
            .readers
            .keys()
            .take(self.tracking.readers.len() - limit)
            .cloned()
            .collect();
        for key in victims {
            if let Some(readers) = self.tracking.readers.remove(&key) {
                for id in readers {
                    if let Some(options) = self.tracking.clients.get_mut(&id) {
                        options.keys.remove(&key);
                        self.send_invalidations(id, Some(vec![key.clone()]));
                    }
                }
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

    pub(super) fn invalidate_reads(&mut self, writer: Option<u64>) {
        let mut changed = std::collections::BTreeMap::new();
        let mut flush = false;
        for db in &mut self.dbs[..16] {
            if db.in_transaction() {
                continue;
            }
            if let Some(events) = &db.invalidations {
                for event in &events[db.invalidations_seen..] {
                    if let Some((key, autonomous)) = event {
                        *changed.entry(key.clone()).or_insert(false) |= autonomous;
                    } else {
                        flush = true;
                    }
                }
                db.invalidations_seen = events.len();
            }
        }
        if flush {
            self.tracking.readers.clear();
            for options in self.tracking.clients.values_mut() {
                options.keys.clear();
            }
            for (&id, options) in &self.tracking.clients {
                if !options.broadcast {
                    self.send_invalidations(id, None);
                }
            }
            return;
        }
        let mut recipients: HashMap<u64, Vec<Bytes>> = HashMap::new();
        for (key, autonomous) in changed {
            if let Some(readers) = self.tracking.readers.remove(&key) {
                for id in readers {
                    if let Some(o) = self.tracking.clients.get_mut(&id) {
                        o.keys.remove(&key);
                        if autonomous || !o.noloop || Some(id) != writer {
                            recipients.entry(id).or_default().push(key.clone());
                        }
                    }
                }
            }
        }
        for (id, keys) in recipients {
            self.send_invalidations(id, Some(keys));
        }
    }

    pub(super) fn publish_invalidations(&mut self, writer: Option<u64>) {
        if !self.tracking.enabled() {
            return;
        }
        self.invalidate_reads(writer);
        let mut keys = std::collections::BTreeMap::new();
        let mut flush = false;
        for db in &mut self.dbs[..16] {
            db.invalidations_seen = 0;
            if let Some(changed) = &mut db.invalidations {
                for k in changed.drain(..) {
                    if let Some((key, autonomous)) = k {
                        *keys.entry(key).or_insert(false) |= autonomous;
                    } else {
                        flush = true;
                    }
                }
            }
        }
        if flush {
            for (&id, options) in &self.tracking.clients {
                if options.broadcast {
                    self.send_invalidations(id, None);
                }
            }
            return;
        }
        let mut recipients: std::collections::BTreeMap<(u64, Bytes), Vec<Bytes>> =
            Default::default();
        for (k, autonomous) in keys {
            let writer = if autonomous { None } else { writer };
            for (&id, o) in &self.tracking.clients {
                if o.broadcast
                    && (!o.noloop || writer != Some(id))
                    && let Some(prefix) = o.prefixes.iter().find(|p| k.starts_with(p))
                {
                    recipients
                        .entry((id, prefix.clone()))
                        .or_default()
                        .push(k.clone());
                }
            }
        }
        for ((id, _), keys) in recipients {
            self.send_invalidations(id, Some(keys));
        }
    }
}
