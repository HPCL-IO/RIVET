use super::{
    Engine,
    db::{Db, Object},
    wire::Op,
};
use bytes::Bytes;

const CLASSES: &[u8] = b"g$lshztdxe";
const FLAGS: &[u8] = b"Ag$lshzxtedmnocKE";

pub(super) fn flags(value: &[u8]) -> Result<String, &'static str> {
    if !value.iter().all(|c| FLAGS.contains(c)) {
        return Err("ERR invalid keyspace event class");
    }
    Ok(FLAGS
        .iter()
        .filter(|c| value.contains(c))
        .map(|c| *c as char)
        .collect())
}

#[derive(Default, Clone, Copy)]
pub(super) enum Cause {
    #[default]
    Update,
    Command(Op),
    Put,
    Add,
    Delete,
    Expired,
    FieldExpired,
    HashFields {
        write: bool,
        change: Option<&'static str>,
    },
    Stream(Option<&'static str>),
    Evicted,
}

pub(super) struct Event {
    key: Bytes,
    class: u8,
    name: Bytes,
}

fn category(kind: &str) -> u8 {
    match kind {
        "string" => b'$',
        "hash" => b'h',
        "list" => b'l',
        "set" => b's',
        "zset" => b'z',
        "stream" => b't',
        _ => b'd',
    }
}

impl Db {
    pub(super) fn suppress_transient_hash_delete(&mut self, key: &Bytes, from: usize) {
        if self.data.entries.contains_key(key)
            && let Some(events) = &mut self.key_events
        {
            let index = events[from..].windows(2).position(|pair| {
                pair[0].key == *key
                    && pair[0].name == b"hexpired"[..]
                    && pair[1].key == *key
                    && pair[1].name == b"del"[..]
            });
            if let Some(index) = index {
                events.remove(from + index + 1);
            }
        }
    }

    pub(super) fn key_miss(&mut self, key: &Bytes) {
        if let Some(log) = &mut self.key_events
            && !self.data.entries.contains_key(key)
        {
            log.push(Event {
                key: key.clone(),
                class: b'm',
                name: Bytes::from_static(b"keymiss"),
            });
        }
    }
    pub(super) fn delete_because(&mut self, key: &Bytes, why: Cause) -> bool {
        let previous = std::mem::replace(&mut self.notice_cause, why);
        let removed = self.delete(key);
        self.notice_cause = previous;
        if removed && matches!(why, Cause::Expired) {
            self.expired_keys = self.expired_keys.saturating_add(1);
        }
        removed
    }
    pub(super) fn notice(&mut self, key: &Bytes, new: Option<&Object>, deadline: Option<i64>) {
        let Some(log) = &mut self.key_events else {
            return;
        };
        let previous = self.data.entries.get(key).map(|entry| entry.value.name());
        let kind = new.map(Object::name).or(previous);
        let Some(kind) = kind else { return };
        let removed = new.is_none();
        let mut push = |class, name: Bytes| {
            log.push(Event {
                key: key.clone(),
                class,
                name,
            })
        };
        let mut event =
            |class, name: &'static str| push(class, Bytes::from_static(name.as_bytes()));
        if !removed {
            match previous {
                None => event(b'n', "new"),
                Some(old) => {
                    event(b'o', "overwritten");
                    if old != kind {
                        event(b'c', "type_changed");
                    }
                }
            }
        }
        use Op::*;
        let cmd = match self.notice_cause {
            Cause::Expired => {
                event(b'x', "expired");
                return;
            }
            Cause::Evicted => {
                event(b'e', "evicted");
                return;
            }
            Cause::Stream(name) => {
                if let Some(name) = name {
                    event(b't', name);
                }
                return;
            }
            Cause::HashFields { write, change } => {
                if write {
                    event(b'h', "hset");
                }
                if let Some(name) = change {
                    event(b'h', name);
                }
                if removed {
                    event(b'g', "del");
                }
                return;
            }
            Cause::FieldExpired => {
                event(b'h', "hexpired");
                if removed {
                    event(b'g', "del");
                }
                return;
            }
            Cause::Update => {
                event(
                    if removed { b'g' } else { category(kind) },
                    if removed { "del" } else { "restore" },
                );
                return;
            }
            Cause::Put => Set,
            Cause::Add => Incrby,
            Cause::Delete => Del,
            Cause::Command(cmd) => cmd,
        };
        match cmd {
            Flushdb | Flushall => (),
            Del | Unlink | Getdel => event(b'g', "del"),
            Rename | Renamenx => event(b'g', if removed { "rename_from" } else { "rename_to" }),
            Copy => event(b'g', "copy_to"),
            Persist => event(b'g', "persist"),
            Expire | Pexpire | Expireat | Pexpireat | Getex => event(
                b'g',
                if removed {
                    "del"
                } else if deadline.is_some() {
                    "expire"
                } else {
                    "persist"
                },
            ),
            Restore | RestoreAsking => event(b'g', "restore"),
            Set | Setnx | Setex | Psetex | Mset | Msetnx | Getset => {
                if removed {
                    event(b'g', "del");
                } else {
                    event(b'$', "set");
                    if deadline.is_some() && self.deadlines.get(key).copied() != deadline {
                        event(b'g', "expire");
                    }
                }
            }
            Incr | Incrby | Decr | Decrby => event(b'$', "incrby"),
            Hset | Hmset | Hsetnx => event(b'h', "hset"),
            Lpushx => event(b'l', "lpush"),
            Rpushx => event(b'l', "rpush"),
            Hexpire | Hpexpire | Hexpireat | Hpexpireat => {
                event(b'h', "hexpire");
                if removed {
                    event(b'g', "del");
                }
            }
            _ => {
                let name = match cmd {
                    Zremrangebyrank => "zrembyrank",
                    Zremrangebyscore => "zrembyscore",
                    Zremrangebylex => "zrembylex",
                    _ => cmd.name(),
                };
                push(category(kind), Bytes::from(name.to_ascii_lowercase()));
                if removed {
                    push(b'g', Bytes::from_static(b"del"));
                }
            }
        }
    }
}

impl Engine {
    pub(super) fn update_notifications(&mut self) {
        let enabled = !self.admin.notification_flags().is_empty();
        for db in &mut self.dbs {
            if enabled {
                db.key_events.get_or_insert_with(Vec::new);
            } else {
                db.key_events = None;
            }
        }
    }

    pub(super) fn publish_key_events(&mut self) {
        let flags = self.admin.notification_flags().as_bytes();
        if flags.is_empty() {
            return;
        }
        for (i, db) in self.dbs.iter_mut().take(16).enumerate() {
            let Some(events) = &mut db.key_events else {
                continue;
            };
            for event in events.drain(..) {
                if !(flags.contains(&event.class)
                    || flags.contains(&b'A') && CLASSES.contains(&event.class))
                {
                    continue;
                }
                if flags.contains(&b'K') {
                    let mut ch = format!("__keyspace@{i}__:").into_bytes();
                    ch.extend_from_slice(&event.key);
                    self.hub.publish(&ch.into(), &event.name, false);
                }
                if flags.contains(&b'E') {
                    let mut ch = format!("__keyevent@{i}__:").into_bytes();
                    ch.extend_from_slice(&event.name);
                    self.hub.publish(&ch.into(), &event.key, false);
                }
            }
        }
    }
}
