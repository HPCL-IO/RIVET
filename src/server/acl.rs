mod file;
pub(super) mod key_flags;
pub(super) mod keys;
pub(super) mod metadata;
mod native;
mod rules;
use super::{
    Engine, Session,
    db::{eq, integer},
    wire::{Op, Reply},
};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use rules::{Selector, User};
pub(super) fn password_hash(bytes: &[u8]) -> String {
    rules::hash(bytes)
}
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{File, OpenOptions},
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) fn known(name: &str) -> bool {
    let root = name.split('|').next().unwrap_or("");
    Op::parse(root.as_bytes()) != Op::Unknown
        && (!name.contains('|')
            || metadata::NAMES.binary_search(&name).is_ok()
            || super::extensions::acl_name(name))
}

fn fields(entries: Vec<(&'static str, Reply)>) -> Reply {
    Reply::Map(
        entries
            .into_iter()
            .map(|(k, v)| (Reply::text(k), v))
            .collect(),
    )
}
fn selector_fields(s: &Selector) -> Vec<(&'static str, Reply)> {
    vec![
        ("commands", Reply::Bulk(s.commands().into())),
        ("keys", Reply::Bulk(file::join(&s.key_rules()))),
        ("channels", Reply::Bulk(file::join(&s.channel_rules()))),
    ]
}
impl Engine {
    pub(super) fn authenticate(&mut self, s: &mut Session, args: &[Bytes]) -> Reply {
        let previous = s.user.clone();
        let result = self.acl.authenticate(s, args);
        if s.user != previous {
            self.forget_tracking(s.id);
            self.admin.monitors.remove(&s.id);
            self.hub.cleanup(&s.members, s.id);
            s.members = Default::default();
            self.unwatch(s);
        }
        result
    }
    fn refresh_user(&mut self, name: &Bytes, deleted: bool) {
        let ids: Vec<_> = self
            .acl
            .sessions
            .lock()
            .iter()
            .filter_map(|(id, user)| (user == name).then_some(*id))
            .collect();
        for id in ids {
            let subscribed = self.hub.has_client(id);
            let monitored =
                self.admin.monitors.contains_key(&id) || self.replication.downstream(id);
            let waiting = self.dbs.iter().any(|d| d.blocked.contains(id));
            if !(deleted || subscribed || monitored || waiting || self.tracking.active(id)) {
                continue;
            }
            for db in &mut self.dbs {
                db.blocked.cancel(id);
            }
            self.admin.monitors.remove(&id);
            if let Some((_, peer)) = self.admin.clients.get(&id) {
                peer.close.send_replace(true);
            }
        }
    }
    pub(super) fn acl_command(&mut self, s: &Session, args: &[Bytes]) -> Result<Reply, String> {
        let Some((sub, a)) = args.split_first() else {
            return Err(super::db::ARITY.into());
        };
        match sub.to_ascii_uppercase().as_slice() {
            b"WHOAMI" if a.is_empty() => Ok(Reply::Bulk(s.user.clone())),
            b"USERS" if a.is_empty() => Ok(Reply::Array(
                self.acl
                    .users
                    .read()
                    .keys()
                    .cloned()
                    .map(Reply::Bulk)
                    .collect(),
            )),
            b"LIST" if a.is_empty() => Ok(Reply::Array(
                self.acl
                    .users
                    .read()
                    .iter()
                    .map(|(n, u)| Reply::Bulk(file::line(n, u)))
                    .collect(),
            )),
            b"SETUSER" if !a.is_empty() => {
                if !Registry::valid_name(&a[0]) {
                    return Err("ERR Invalid user name".into());
                }
                let mut users = self.acl.users.write();
                let mut next = users
                    .get(&a[0])
                    .map(|u| u.as_ref().clone())
                    .unwrap_or_default();
                next.apply(&a[1..])?;
                let changed = users.get(&a[0]).is_some_and(|old| **old != next);
                users.insert(a[0].clone(), Arc::new(next));
                if a[0].as_ref() == b"default" {
                    self.acl.unrestricted_default.store(
                        Registry::unrestricted_default_rules(&users),
                        Ordering::Release,
                    );
                }
                drop(users);
                if changed {
                    self.refresh_user(&a[0], false);
                }
                Ok(Reply::ok())
            }
            b"DELUSER" if !a.is_empty() => {
                if a.iter().any(|n| n.as_ref() == b"default") {
                    return Err("ERR The default user cannot be removed".into());
                }
                let mut count = 0;
                for n in a {
                    if self.acl.users.write().remove(n).is_some() {
                        count += 1;
                        self.refresh_user(n, true);
                    }
                }
                Ok(Reply::Int(count))
            }
            b"GETUSER" if a.len() == 1 => {
                let users = self.acl.users.read();
                let Some(user) = users.get(&a[0]) else {
                    return Ok(Reply::Null);
                };
                let mut flags = vec![Reply::text(if user.on { "on" } else { "off" })];
                if user.nopass {
                    flags.push(Reply::text("nopass"));
                }
                flags.push(Reply::text(if user.skip_sanitize {
                    "skip-sanitize-payload"
                } else {
                    "sanitize-payload"
                }));
                let mut info = vec![
                    ("flags", Reply::Array(flags)),
                    (
                        "passwords",
                        Reply::Array(
                            user.passwords
                                .iter()
                                .map(|p| Reply::Bulk(p.clone().into()))
                                .collect(),
                        ),
                    ),
                ];
                info.extend(selector_fields(&user.main));
                info.push((
                    "selectors",
                    Reply::Array(
                        user.selectors
                            .iter()
                            .map(|sel| fields(selector_fields(sel)))
                            .collect(),
                    ),
                ));
                Ok(fields(info))
            }
            b"CAT" if a.len() <= 1 => {
                let cats: std::collections::BTreeSet<_> = metadata::NAMES
                    .iter()
                    .filter(|n| known(n))
                    .flat_map(|n| metadata::categories(n))
                    .copied()
                    .collect();
                let entries = if let Some(cat) = a.first() {
                    let cat = String::from_utf8_lossy(cat).to_ascii_lowercase();
                    if !cats.contains(cat.as_str()) {
                        return Err("ERR Unknown ACL category".into());
                    }
                    metadata::NAMES
                        .iter()
                        .copied()
                        .filter(|n| known(n) && metadata::categories(n).contains(&cat.as_str()))
                        .collect()
                } else {
                    cats
                };
                Ok(Reply::Array(entries.into_iter().map(Reply::text).collect()))
            }
            b"DRYRUN" if a.len() >= 2 => {
                let op = Op::parse(&a[1]);
                if !super::arity(op, a.len() - 2) || op == Op::Unknown {
                    return Err("ERR Invalid command".into());
                }
                let users = self.acl.users.read();
                let u = users.get(&a[0]).ok_or("ERR User not found")?;
                Ok(match Registry::permission(u, op, &a[2..]) {
                    Ok(()) => Reply::ok(),
                    Err(d) => Reply::Bulk(
                        format!(
                            "User {} has no permissions to {} the '{}' {}",
                            String::from_utf8_lossy(&a[0]),
                            if d.reason == "command" {
                                "run"
                            } else {
                                "access"
                            },
                            String::from_utf8_lossy(&d.object),
                            d.reason
                        )
                        .into(),
                    ),
                })
            }
            b"GENPASS" if a.len() <= 1 => {
                let bits = match a.first() {
                    Some(n) => integer(n)?,
                    None => 256,
                };
                if !(1..=4096).contains(&bits) {
                    return Err("ERR Password length must be 1 to 4096 bits".into());
                }
                let mut bytes = vec![0; (bits as usize).div_ceil(8)];
                getrandom::fill(&mut bytes).map_err(|_| "ERR Random generator failed")?;
                let mut output: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                output.truncate((bits as usize).div_ceil(4));
                Ok(Reply::Bulk(output.into()))
            }
            b"SAVE" if a.is_empty() => {
                let path = self.acl.path.as_ref().ok_or("ERR No ACL file configured")?;
                file::save(path, &self.acl.users.read())
                    .map_err(|e| format!("ERR ACL SAVE: {e}"))?;
                Ok(Reply::ok())
            }
            b"LOAD" if a.is_empty() => {
                let path = self.acl.path.as_ref().ok_or("ERR No ACL file configured")?;
                let next = file::load(path)?;
                let previous = self.acl.replace_users(next);
                for (n, old) in previous {
                    let user = self.acl.users.read().get(&n).cloned();
                    if user.as_ref() != Some(&old) {
                        self.refresh_user(&n, user.is_none());
                    }
                }
                Ok(Reply::ok())
            }
            b"LOG" if a.len() <= 1 => {
                let mut log = self.acl.log.lock();
                if a.first().is_some_and(|v| eq(v, b"RESET")) {
                    log.1.clear();
                    return Ok(Reply::ok());
                }
                let n = match a.first() {
                    None => 10,
                    Some(n) => usize::try_from(integer(n)?).map_err(|_| super::db::SYNTAX)?,
                };
                let now = millis();
                Ok(Reply::Array(
                    log.1
                        .iter()
                        .take(n)
                        .map(|e| {
                            fields(vec![
                                ("count", Reply::Int(1)),
                                ("reason", Reply::text(e.reason)),
                                ("context", Reply::text(e.context)),
                                ("object", Reply::Bulk(e.object.clone())),
                                ("username", Reply::Bulk(e.user.clone())),
                                (
                                    "age-seconds",
                                    Reply::Double(now.saturating_sub(e.at) as f64 / 1000.0),
                                ),
                                (
                                    "client-info",
                                    Reply::Bulk(format!("addr={}", e.addr).into()),
                                ),
                                ("entry-id", Reply::Int(e.id)),
                                ("timestamp-created", Reply::Int(e.at as i64)),
                                ("timestamp-last-updated", Reply::Int(e.at as i64)),
                            ])
                        })
                        .collect(),
                ))
            }
            _ => Err("ERR Unknown ACL subcommand or wrong argument count".into()),
        }
    }
}
pub(super) fn name(op: Op, args: &[Bytes]) -> String {
    let mut name = op.name().to_ascii_lowercase();
    if has_subcommand(op)
        && let Some(sub) = args.first()
    {
        name.push('|');
        if sub.len() <= 96
            && sub
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            name.push_str(&String::from_utf8_lossy(sub).to_ascii_lowercase());
        } else {
            name.push('?');
        }
    }
    name
}
pub(super) fn has_subcommand(op: Op) -> bool {
    matches!(
        op,
        Op::Acl
            | Op::Cluster
            | Op::Rvcluster
            | Op::Rvext
            | Op::RvextRo
            | Op::Rvtrigger
            | Op::Rvwasm
            | Op::Function
            | Op::Script
            | Op::Pubsub
            | Op::Client
            | Op::Command
            | Op::Config
            | Op::Slowlog
            | Op::Latency
            | Op::Xgroup
            | Op::Xinfo
            | Op::Memory
            | Op::Module
            | Op::ObjectInfo
    )
}

pub(super) fn categories(name: &str) -> &'static [&'static str] {
    metadata::categories(name)
}

pub(super) const STAT_NAMES: &[&str] = metadata::NAMES;

pub(super) fn stats_index(op: Op, args: &[Bytes]) -> Option<usize> {
    static ROOTS: std::sync::LazyLock<Vec<Option<usize>>> = std::sync::LazyLock::new(|| {
        std::iter::once(&Op::Unknown)
            .chain(Op::ALL)
            .map(|op| {
                STAT_NAMES
                    .binary_search(&op.name().to_ascii_lowercase().as_str())
                    .ok()
            })
            .collect()
    });
    if !args.is_empty() && has_subcommand(op) {
        STAT_NAMES.binary_search(&name(op, args).as_str()).ok()
    } else {
        ROOTS[op as usize]
    }
}

fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

struct Denial {
    reason: &'static str,
    object: Bytes,
}
struct Event {
    at: u64,
    id: i64,
    user: Bytes,
    reason: &'static str,
    object: Bytes,
    context: &'static str,
    addr: SocketAddr,
}
struct Audit {
    file: Mutex<File>,
    _lock: File,
}
pub(super) struct Registry {
    public_listener: bool,
    native_access: Option<crate::kernel::access::AccessFile>,
    users: RwLock<BTreeMap<Bytes, Arc<User>>>,
    unrestricted_default: AtomicBool,
    sessions: Mutex<BTreeMap<u64, Bytes>>,
    log: Mutex<(i64, VecDeque<Event>)>,
    path: Option<PathBuf>,
    audit: Option<Audit>,
}
impl Registry {
    pub fn new(cfg: &super::Config) -> io::Result<Self> {
        let users = if let Some(path) = &cfg.acl_file {
            file::load(path).map_err(io::Error::other)?
        } else {
            BTreeMap::from([(
                Bytes::from_static(b"default"),
                Arc::new(User::initial(cfg.password.as_ref())),
            )])
        };
        if ((cfg.resp_enabled && !cfg.redis_bind.ip().is_loopback())
            || !cfg.native_bind.ip().is_loopback())
            && users
                .get(b"default".as_slice())
                .is_some_and(|u| u.on && u.nopass)
        {
            return Err(io::Error::other(
                "public listeners require a password or a disabled default user",
            ));
        }
        let audit = cfg
            .audit_log
            .as_ref()
            .map(|path| {
                let mut opts = OpenOptions::new();
                opts.append(true).create(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    opts.mode(0o600);
                }
                let lock = super::persist::lock(path)?;
                Ok::<_, io::Error>(Audit {
                    file: Mutex::new(opts.open(path)?),
                    _lock: lock,
                })
            })
            .transpose()?;
        Ok(Self {
            public_listener: (cfg.resp_enabled && !cfg.redis_bind.ip().is_loopback())
                || !cfg.native_bind.ip().is_loopback(),
            native_access: cfg
                .native_access_file
                .as_deref()
                .map(crate::kernel::access::AccessFile::load)
                .transpose()?,
            unrestricted_default: AtomicBool::new(Self::unrestricted_default_rules(&users)),
            users: RwLock::new(users),
            sessions: Default::default(),
            log: Default::default(),
            path: cfg.acl_file.clone(),
            audit,
        })
    }
    fn valid_name(name: &[u8]) -> bool {
        !name.is_empty() && name.len() <= 512 && name.iter().all(u8::is_ascii_graphic)
    }
    pub(super) fn full_admin(&self, name: &[u8]) -> bool {
        self.users
            .read()
            .get(name)
            .is_some_and(|u| u.on && Self::unrestricted(u))
    }
    pub(super) fn validate_default_password(&self, hash: &[u8]) -> Result<(), &'static str> {
        if self.path.is_some() {
            return Err("ERR an ACL file manages the default user");
        }
        if hash.is_empty() && self.public_listener {
            return Err("ERR public listeners require a password");
        }
        Ok(())
    }
    pub(super) fn default_password(&self, hash: &[u8]) {
        let mut users = self.users.write();
        if let Some(user) = users.get_mut(b"default".as_slice()) {
            let user = Arc::make_mut(user);
            user.passwords.clear();
            user.nopass = hash.is_empty();
            if !hash.is_empty() {
                user.passwords
                    .insert(String::from_utf8_lossy(hash).into_owned());
            }
        }
    }
    pub fn credentials(&self, user: &Bytes, password: &[u8], addr: SocketAddr) -> bool {
        if self
            .users
            .read()
            .get(user)
            .is_some_and(|u| u.accepts(password))
        {
            return true;
        }
        self.denied(
            user,
            "toplevel",
            addr,
            Denial {
                reason: "auth",
                object: Bytes::from_static(b"AUTH"),
            },
        );
        false
    }
    pub fn default_open(&self) -> bool {
        self.users
            .read()
            .get(b"default".as_slice())
            .is_some_and(|u| u.on && u.nopass)
    }
    pub fn bind(&self, id: u64, user: &Bytes) {
        self.sessions.lock().insert(id, user.clone());
    }
    pub fn unbind(&self, id: u64) {
        self.sessions.lock().remove(&id);
    }
    fn denied(&self, user: &Bytes, context: &'static str, addr: SocketAddr, d: Denial) -> String {
        let error = format!(
            "NOPERM User {} has no permissions for this {}.",
            String::from_utf8_lossy(user),
            d.reason
        );
        let mut log = self.log.lock();
        let id = log.0;
        log.0 = log.0.saturating_add(1);
        log.1.push_front(Event {
            at: millis(),
            id,
            user: user.clone(),
            context,
            addr,
            reason: d.reason,
            object: d.object,
        });
        log.1.truncate(128);
        error
    }
    pub fn authenticate(&self, s: &mut Session, args: &[Bytes]) -> Reply {
        let (name, pass) = match args {
            [p] => (Bytes::from_static(b"default"), p),
            [u, p] => (u.clone(), p),
            _ => return Reply::error(super::db::ARITY),
        };
        let users = self.users.read();
        let user = users.get(&name);
        if args.len() == 1 && user.is_some_and(|u| u.nopass) {
            return Reply::error("ERR AUTH called without a configured password");
        }
        if user.is_some_and(|u| u.accepts(pass)) {
            s.user = name;
            s.authed = true;
            self.bind(s.id, &s.user);
            Reply::ok()
        } else {
            self.denied(
                &name,
                "toplevel",
                s.addr,
                Denial {
                    reason: "auth",
                    object: Bytes::from_static(b"AUTH"),
                },
            );
            Reply::error("WRONGPASS invalid username-password pair or user is disabled")
        }
    }
    fn replace_users(&self, next: BTreeMap<Bytes, Arc<User>>) -> BTreeMap<Bytes, Arc<User>> {
        let mut users = self.users.write();
        let previous = std::mem::replace(&mut *users, next);
        self.unrestricted_default
            .store(Self::unrestricted_default_rules(&users), Ordering::Release);
        previous
    }
    fn unrestricted_default_rules(users: &BTreeMap<Bytes, Arc<User>>) -> bool {
        users
            .get(b"default".as_slice())
            .is_some_and(|user| user.on && Self::unrestricted(user))
    }
    pub(super) fn unrestricted_default(&self, user: &Bytes) -> bool {
        self.audit.is_none()
            && user.as_ref() == b"default"
            && self.unrestricted_default.load(Ordering::Acquire)
    }
    fn unrestricted(user: &User) -> bool {
        user.main.commands.len() == 1
            && user.main.commands[0].0
            && user.main.commands[0].1 == "@all"
            && user
                .main
                .keys
                .iter()
                .any(|(m, p)| *m == keys::Access::Both && p.as_ref() == b"*")
            && user.main.channels.iter().any(|p| p.as_ref() == b"*")
    }
    fn permission(user: &User, op: Op, args: &[Bytes]) -> Result<(), Denial> {
        if Self::unrestricted(user) {
            return Ok(());
        }
        let cmd = name(op, args);
        let invalid = || Denial {
            reason: "command",
            object: cmd.clone().into(),
        };
        let mut denial = invalid();
        for sel in std::iter::once(&user.main).chain(&user.selectors) {
            if !sel.allows(&cmd) {
                continue;
            }
            let unrestricted = sel
                .keys
                .iter()
                .any(|(m, p)| *m == keys::Access::Both && p.as_ref() == b"*");
            if matches!(
                op,
                Op::Rvbackup
                    | Op::Rvrepl
                    | Op::Replicaof
                    | Op::Rvtrigger
                    | Op::Sync
                    | Op::Psync
                    | Op::Replconf
                    | Op::Debug
                    | Op::Pfdebug
                    | Op::Bgrewriteaof
                    | Op::Shutdown
                    | Op::Pfselftest
            ) && !unrestricted
            {
                denial = Denial {
                    reason: "key",
                    object: Bytes::from_static(b"*"),
                };
                continue;
            }
            if matches!(op, Op::Sync | Op::Psync)
                && !sel.channels.iter().any(|p| p.as_ref() == b"*")
            {
                denial = Denial {
                    reason: "channel",
                    object: Bytes::from_static(b"*"),
                };
                continue;
            }
            if (!unrestricted || !sel.channels.iter().any(|p| p.as_ref() == b"*"))
                && metadata::NAMES.binary_search(&cmd.as_str()).is_err()
                && !super::extensions::acl_name(&cmd)
            {
                continue;
            }
            if !unrestricted {
                let targets = keys::targets(op, &cmd, args).map_err(|_| invalid())?;
                if let Some(object) = sel.denied_key(&targets) {
                    denial = Denial {
                        reason: "key",
                        object,
                    };
                    continue;
                }
            }
            let channels = match op {
                Op::Subscribe | Op::Psubscribe | Op::Ssubscribe => args,
                Op::Publish | Op::Spublish => &args[..args.len().min(1)],
                Op::Pubsub
                    if args
                        .first()
                        .is_some_and(|a| eq(a, b"NUMSUB") || eq(a, b"SHARDNUMSUB")) =>
                {
                    &args[1..]
                }
                Op::Pubsub
                    if args.first().is_some_and(|a| {
                        eq(a, b"CHANNELS") || eq(a, b"SHARDCHANNELS") || eq(a, b"NUMPAT")
                    }) && !sel.channels.iter().any(|p| p.as_ref() == b"*") =>
                {
                    denial = Denial {
                        reason: "channel",
                        object: Bytes::from_static(b"*"),
                    };
                    continue;
                }
                _ => &[],
            };
            if let Some(ch) = channels
                .iter()
                .find(|ch| !sel.channel(ch, op == Op::Psubscribe))
            {
                denial = Denial {
                    reason: "channel",
                    object: ch.clone(),
                };
                continue;
            }
            if op == Op::Rvcas {
                let count = args
                    .get(1)
                    .and_then(|a| integer(a).ok())
                    .and_then(|a| usize::try_from(a).ok())
                    .ok_or_else(invalid)?;
                let index = count
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(2))
                    .ok_or_else(invalid)?;
                let nested = args.get(index).map(|n| Op::parse(n)).ok_or_else(invalid)?;
                if nested == Op::Rvcas || nested == Op::Unknown {
                    return Err(invalid());
                }
                Self::permission(user, nested, &args[index + 1..])?;
            }
            return Ok(());
        }
        Err(denial)
    }
    pub fn check(
        &self,
        user: &Bytes,
        op: Op,
        args: &[Bytes],
        context: &'static str,
        addr: SocketAddr,
    ) -> Result<(), String> {
        let users = self.users.read();
        let Some(rules) = users.get(user) else {
            return Err("NOAUTH User no longer exists".into());
        };
        Self::permission(rules, op, args).map_err(|d| self.denied(user, context, addr, d))
    }
    #[cfg(unix)]
    pub(super) fn transfer(&self, path: &std::path::Path, restore: bool) -> io::Result<()> {
        if restore {
            self.replace_users(file::load(path).map_err(io::Error::other)?);
            Ok(())
        } else {
            file::save(path, &self.users.read())
        }
    }
    pub fn enabled(&self, user: &Bytes) -> bool {
        self.users.read().get(user).is_some_and(|r| r.on)
    }
    pub fn has_user(&self, user: &Bytes) -> bool {
        self.users.read().contains_key(user)
    }
    pub(super) fn document_access(
        &self,
        user: &Bytes,
        op: Op,
        write: bool,
    ) -> impl Fn(&Bytes) -> bool + use<> {
        let rules = self.users.read().get(user).cloned();
        let command = op.name().to_ascii_lowercase();
        move |key| {
            rules.as_ref().is_some_and(|user| {
                std::iter::once(&user.main).chain(&user.selectors).any(|s| {
                    s.allows(&command)
                        && s.key(
                            key,
                            if write {
                                keys::Access::Write
                            } else {
                                keys::Access::Read
                            },
                        )
                })
            })
        }
    }
    pub fn inspect(&self, user: &Bytes, op: Op, args: &[Bytes]) -> bool {
        self.users
            .read()
            .get(user)
            .is_some_and(|u| Self::permission(u, op, args).is_ok())
    }
    pub fn same_user(&self, other: &Self, user: &Bytes) -> bool {
        if std::ptr::eq(self, other) {
            return true;
        }
        let left = self.users.read().get(user).cloned();
        left.as_ref()
            .is_some_and(|rules| rules.on && other.users.read().get(user) == Some(rules))
    }
    pub fn client_reads_key(&self, id: u64, key: &Bytes) -> bool {
        let Some(name) = self.sessions.lock().get(&id).cloned() else {
            return false;
        };
        self.users.read().get(&name).is_some_and(|u| {
            u.on && std::iter::once(&u.main)
                .chain(&u.selectors)
                .any(|s| s.key(key, keys::Access::Read))
        })
    }
    pub fn audit(&self, s: &Session, op: Op, args: &[Bytes], outcome: &str) -> io::Result<()> {
        let Some(file) = &self.audit else {
            return Ok(());
        };
        let cmd = name(op, args);
        let categories = metadata::categories(&cmd);
        if !(categories.contains(&"admin")
            || matches!(op, Op::Flushdb | Op::Flushall | Op::Swapdb | Op::Rvbackup)
            || op == Op::Script
                && args
                    .first()
                    .is_some_and(|v| eq(v, b"KILL") || eq(v, b"FLUSH"))
            || op == Op::Function
                && args.first().is_some_and(|v| {
                    [b"LOAD".as_slice(), b"RESTORE", b"FLUSH", b"DELETE", b"KILL"]
                        .iter()
                        .any(|k| eq(v, k))
                }))
        {
            return Ok(());
        }
        let mut output = file.file.lock();
        serde_json::to_writer(
            &mut *output,
            &serde_json::json!({"timestamp_ms":millis(),"user":String::from_utf8_lossy(&s.user),"command":cmd,"client_id":s.id,"address":s.addr.to_string(),"outcome":outcome}),
        )?;
        output.write_all(b"\n")?;
        output.sync_data()
    }
}
