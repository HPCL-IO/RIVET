use super::{
    Engine, Session,
    db::{Db, Object, SYNTAX, WRONG, integer},
    wire::{MAX_ARGS, MAX_FRAME, NamedRequest as Request, Op, Reply},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Read,
    Write,
}
pub type Result<T> = std::result::Result<T, String>;
type Handler = dyn Fn(&mut Context<'_>, &[Bytes]) -> Result<Reply> + Send + Sync;
type Validate = dyn Fn(&[u8]) -> Result<()> + Send + Sync;

#[derive(Clone)]
struct Command {
    access: Access,
    keys: usize,
    handler: Arc<Handler>,
}
#[derive(Clone)]
struct Codec {
    version: u32,
    validate: Arc<Validate>,
}

#[derive(Default, Clone)]
pub struct Extensions {
    commands: BTreeMap<String, Command>,
    types: BTreeMap<String, Codec>,
}

fn valid(name: &str) -> bool {
    name.len() <= 96
        && name.contains('.')
        && name.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        })
}
pub(super) fn acl_name(name: &str) -> bool {
    name.split_once('|')
        .is_some_and(|(op, cmd)| matches!(op, "rvext" | "rvext_ro") && valid(cmd))
}
impl Extensions {
    pub fn register_type(
        &mut self,
        name: &str,
        version: u32,
        validate: impl Fn(&[u8]) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let name = name.to_ascii_lowercase();
        if !valid(&name) || version == 0 || self.types.contains_key(&name) {
            return Err("invalid or duplicate extension type registration".into());
        }
        self.types.insert(
            name,
            Codec {
                version,
                validate: Arc::new(validate),
            },
        );
        Ok(())
    }
    pub fn register_command(
        &mut self,
        name: &str,
        access: Access,
        keys: usize,
        handler: impl Fn(&mut Context<'_>, &[Bytes]) -> Result<Reply> + Send + Sync + 'static,
    ) -> Result<()> {
        let name = name.to_ascii_lowercase();
        if !valid(&name)
            || Op::parse(name.as_bytes()) != Op::Unknown
            || keys > MAX_ARGS - 2
            || self.commands.contains_key(&name)
        {
            return Err("invalid or duplicate extension command registration".into());
        }
        self.commands.insert(
            name,
            Command {
                access,
                keys,
                handler: Arc::new(handler),
            },
        );
        Ok(())
    }
    fn find(&self, name: &[u8]) -> Option<&Command> {
        if name.len() > 96 {
            return None;
        }
        self.commands
            .get(&std::str::from_utf8(name).ok()?.to_ascii_lowercase())
    }
    pub(super) fn resolve(&self, r: &mut Request) {
        if r.op == Op::Rvextension {
            if let Some(c) = r.args.first().and_then(|n| self.find(n)) {
                r.op = if c.access == Access::Read {
                    Op::RvextRo
                } else {
                    Op::Rvext
                };
                r.args.insert(1, c.keys.to_string().into());
            } else {
                r.op = Op::Unknown;
            }
        }
    }
    pub(super) fn info(&self, name: &[u8]) -> Reply {
        let Some(c) = self.find(name) else {
            return Reply::Null;
        };
        Reply::Array(vec![
            Reply::Bulk(name.to_ascii_lowercase().into()),
            Reply::Int(-((c.keys + 1) as i64)),
            Reply::Array(vec![Reply::text(if c.access == Access::Read {
                "readonly"
            } else {
                "write"
            })]),
            Reply::Int(i64::from(c.keys > 0)),
            Reply::Int(c.keys as i64),
            Reply::Int(i64::from(c.keys > 0)),
            Reply::Array(vec![]),
            Reply::Array(vec![]),
            Reply::Array(vec![]),
            Reply::Array(vec![]),
        ])
    }
    pub(super) fn command_list(&self, args: &[Bytes]) -> Reply {
        let mut names = std::collections::BTreeSet::new();
        for op in Op::ALL {
            names.insert(op.name().to_ascii_lowercase());
        }
        names.extend(
            super::acl::STAT_NAMES
                .iter()
                .filter(|n| n.contains('|') && super::acl::known(n))
                .map(|n| n.to_string()),
        );
        names.extend(self.commands.keys().cloned());
        match args {
            [] => {}
            [filter, kind, value] if filter.eq_ignore_ascii_case(b"FILTERBY") => {
                let value = value.to_ascii_lowercase();
                if kind.eq_ignore_ascii_case(b"PATTERN") {
                    names.retain(|name| super::db::glob(&value, name.as_bytes()));
                } else if kind.eq_ignore_ascii_case(b"ACLCAT") {
                    names.retain(|name| {
                        super::acl::categories(name)
                            .iter()
                            .any(|category| category.as_bytes() == value)
                    });
                } else if kind.eq_ignore_ascii_case(b"MODULE") {
                    names.retain(|name| {
                        self.commands.contains_key(name)
                            && name
                                .split_once('.')
                                .is_some_and(|(module, _)| module.as_bytes() == value)
                    });
                } else {
                    return Reply::error(super::db::SYNTAX);
                }
            }
            _ => return Reply::error(super::db::SYNTAX),
        }
        Reply::Array(
            names
                .into_iter()
                .map(|name| Reply::Bulk(name.into()))
                .collect(),
        )
    }

    pub(super) fn all_info(&self) -> Vec<Reply> {
        Op::ALL
            .iter()
            .copied()
            .map(super::command_info)
            .chain(self.commands.keys().map(|n| self.info(n.as_bytes())))
            .collect()
    }
    pub(super) fn count(&self) -> usize {
        self.commands.len() + Op::ALL.len()
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(try_from = "Encoded")]
pub(super) struct Stored {
    pub name: String,
    version: u32,
    pub(super) payload: super::tier::Blob,
}
#[derive(Deserialize)]
struct Encoded {
    name: String,
    version: u32,
    payload: Bytes,
}
impl TryFrom<Encoded> for Stored {
    type Error = &'static str;
    fn try_from(e: Encoded) -> std::result::Result<Self, Self::Error> {
        if !valid(&e.name)
            || e.name != e.name.to_ascii_lowercase()
            || e.version == 0
            || e.payload.len() > MAX_FRAME
        {
            return Err("invalid extension value");
        }
        Ok(Self {
            name: e.name,
            version: e.version,
            payload: e.payload.into(),
        })
    }
}
impl Stored {
    pub(super) fn reply(&self) -> Reply {
        Reply::Array(vec![
            Reply::Bulk(self.name.clone().into()),
            Reply::Int(self.version.into()),
            self.payload.reply(),
        ])
    }
}

pub struct Context<'a> {
    db: &'a mut Db,
    keys: &'a [Bytes],
    types: &'a BTreeMap<String, Codec>,
    access: Access,
    now: i64,
    pending: HashMap<Bytes, Option<Stored>>,
    effects: Vec<(Bytes, Option<Stored>)>,
    remaining: usize,
}
impl Context<'_> {
    pub fn key(&self, index: usize) -> Result<&Bytes> {
        self.keys
            .get(index)
            .ok_or_else(|| "ERR undeclared extension key".into())
    }
    fn value(&mut self, index: usize) -> Result<Option<&Stored>> {
        let key = self.key(index)?.clone();
        if let Some(value) = self.pending.get(&key) {
            return Ok(value.as_ref());
        }
        self.db.expire_key(&key, self.now);
        match self.db.data.entries.get(&key).map(|e| &e.value) {
            None => Ok(None),
            Some(Object::Custom(v)) => Ok(Some(v)),
            Some(_) => Err(WRONG.into()),
        }
    }
    pub fn get(&mut self, index: usize, type_name: &str) -> Result<Option<(u32, Bytes)>> {
        if !self.types.contains_key(type_name) {
            return Err("ERR unregistered extension type".into());
        }
        match self.value(index)? {
            Some(v) if v.name == type_name => Ok(Some((v.version, v.payload.read()?))),
            Some(_) => Err(WRONG.into()),
            None => Ok(None),
        }
    }
    fn stage(&mut self, index: usize, value: Option<Stored>) -> Result<()> {
        if self.access == Access::Read {
            return Err("ERR read-only extension command".into());
        }
        let key = self.key(index)?.clone();
        if self.effects.len() >= MAX_ARGS {
            return Err("ERR too many extension effects".into());
        }
        self.remaining = self
            .remaining
            .checked_sub(value.as_ref().map_or(0, |v| v.payload.len()))
            .ok_or("ERR extension effect byte limit exceeded")?;
        self.pending.insert(key.clone(), value.clone());
        self.effects.push((key, value));
        Ok(())
    }
    pub fn put(&mut self, index: usize, type_name: &str, payload: Bytes) -> Result<()> {
        if self.access == Access::Read {
            return Err("ERR read-only extension command".into());
        }
        let codec = self
            .types
            .get(type_name)
            .ok_or("ERR unregistered extension type")?
            .clone();
        if payload.len() > self.remaining {
            return Err("ERR extension effect byte limit exceeded".into());
        }
        if self.value(index)?.is_some_and(|v| v.name != type_name) {
            return Err(WRONG.into());
        }
        (codec.validate)(&payload)?;
        self.stage(
            index,
            Some(Stored {
                name: type_name.into(),
                version: codec.version,
                payload: payload.into(),
            }),
        )
    }
    pub fn delete(&mut self, index: usize) -> Result<()> {
        self.stage(index, None)
    }
}

impl Engine {
    pub(super) fn extension_call(&mut self, s: &Session, r: &Request, now: i64) -> Result<Reply> {
        let c = self
            .extensions
            .find(&r.args[0])
            .ok_or("ERR unknown extension command")?;
        if r.op == Op::RvextRo && c.access == Access::Write {
            return Err("ERR write extension called in read-only mode".into());
        }
        let n = usize::try_from(integer(&r.args[1])?).map_err(|_| SYNTAX)?;
        if n != c.keys {
            return Err("ERR extension key count mismatch".into());
        }
        let (keys, args) = r.args[2..].split_at_checked(n).ok_or(SYNTAX)?;
        let remaining = self
            .tenant_remaining()
            .unwrap_or(MAX_FRAME as u64)
            .min(MAX_FRAME as u64) as usize;
        let mut context = Context {
            db: &mut self.dbs[s.db],
            keys,
            types: &self.extensions.types,
            access: c.access,
            now,
            pending: HashMap::new(),
            effects: Vec::new(),
            remaining,
        };
        let result = catch_unwind(AssertUnwindSafe(|| (c.handler)(&mut context, args)))
            .map_err(|_| "ERR extension handler panicked")??;
        if result.error_message().is_some() {
            return Ok(result);
        }
        for (key, value) in context.effects {
            match value {
                Some(v) => context.db.store(&key, Object::Custom(v.into()), None),
                None => {
                    context.db.delete(&key);
                }
            }
        }
        Ok(result)
    }
}
