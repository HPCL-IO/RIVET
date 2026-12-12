use super::{
    Engine,
    db::{Db, Object, eq, glob},
    scripts::{Call, Vm, validate_flag},
    wire::{Op, Reply},
};
use bytes::Bytes;
use mlua::{Function, MultiValue, Table, Value};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
mod dump;

pub(super) const CATALOG_DB: usize = 16;
const MAX_LIBRARIES: usize = 128;
const MAX_CODE: usize = 8 * 1024 * 1024;

fn name(s: &[u8]) -> mlua::Result<String> {
    if s.is_empty() || !s.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_') {
        return Err(mlua::Error::runtime(
            "Library names can only contain letters, numbers, or underscores(_) and must be at least one character long",
        ));
    }
    Ok(String::from_utf8(s.to_vec()).unwrap())
}

struct Registered {
    name: String,
    callback: Function,
    flags: BTreeSet<String>,
    description: Option<Bytes>,
}

impl Registered {
    fn parse(args: MultiValue) -> mlua::Result<Self> {
        let mut flags = BTreeSet::new();
        let mut description = None;
        let args = args.into_vec();
        let (n, callback) = match args.as_slice() {
            [Value::String(n), Value::Function(callback)] => (n.clone(), callback.clone()),
            [Value::Table(t)] => {
                for entry in t.clone().pairs::<String, Value>() {
                    let (k, _) = entry?;
                    if !matches!(
                        k.as_str(),
                        "function_name" | "callback" | "flags" | "description"
                    ) {
                        return Err(mlua::Error::runtime(format!(
                            "unknown registration argument {k}"
                        )));
                    }
                }
                if let Some(desc) = t.raw_get::<Option<mlua::String>>("description")? {
                    description = Some(Bytes::copy_from_slice(&desc.as_bytes()));
                }
                if let Some(options) = t.raw_get::<Option<Table>>("flags")? {
                    for flag in options.sequence_values::<String>() {
                        let flag = flag?;
                        validate_flag(&flag)?;
                        flags.insert(flag);
                    }
                }
                (t.raw_get("function_name")?, t.raw_get("callback")?)
            }
            _ => {
                return Err(mlua::Error::runtime(
                    "wrong number or type of arguments to redis.register_function",
                ));
            }
        };
        Ok(Self {
            name: name(&n.as_bytes())?,
            callback,
            flags,
            description,
        })
    }
    fn info(&self) -> Reply {
        Reply::Map(vec![
            (Reply::text("name"), Reply::Bulk(self.name.clone().into())),
            (
                Reply::text("description"),
                self.description
                    .clone()
                    .map(Reply::Bulk)
                    .unwrap_or(Reply::Null),
            ),
            (
                Reply::text("flags"),
                Reply::Array(
                    self.flags
                        .iter()
                        .map(|f| Reply::Bulk(f.clone().into()))
                        .collect(),
                ),
            ),
        ])
    }
}

struct Library {
    name: String,
    source: Bytes,
    vm: Vm,
    functions: BTreeMap<String, Registered>,
}
impl Library {
    fn load(source: Bytes) -> Result<Self, String> {
        if source.len() > MAX_CODE {
            return Err("ERR Library code too large".into());
        }
        let end = source
            .iter()
            .position(|b| *b == b'\n')
            .ok_or("ERR Missing library metadata")?;
        let mut words = std::str::from_utf8(&source[..end])
            .map_err(|_| "ERR Invalid library metadata")?
            .split_ascii_whitespace();
        if !words
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("#!lua"))
        {
            return Err("ERR Unknown engine or missing library metadata".into());
        }
        let n = words
            .next()
            .and_then(|w| w.strip_prefix("name="))
            .ok_or("ERR Library name was not given")?;
        let n = name(n.as_bytes()).map_err(|e| format!("ERR {e}"))?;
        if words.next().is_some() {
            return Err("ERR Invalid library metadata".into());
        }
        let vm = Vm::new().map_err(|e| format!("ERR {e}"))?;
        let chunk = vm
            .compile(&source[end..])
            .map_err(|e| format!("ERR Error compiling function: {e}"))?;
        let functions = RefCell::new(BTreeMap::new());
        vm.lua
            .scope(|scope| {
                let api = vm.load_api()?;
                api.set(
                    "register_function",
                    scope.create_function(|_, args: MultiValue| {
                        let f = Registered::parse(args)?;
                        let mut map = functions.borrow_mut();
                        if map.len() >= 4096 || map.insert(f.name.to_ascii_lowercase(), f).is_some()
                        {
                            return Err(mlua::Error::runtime(
                                "function already exists or function limit reached",
                            ));
                        }
                        Ok(())
                    })?,
                )?;
                vm.globals.raw_set("redis", api)?;
                chunk.call::<()>(())
            })
            .map_err(|e| format!("ERR Error registering functions: {e}"))?;
        let functions = functions.into_inner();
        if functions.is_empty() {
            return Err("ERR No functions registered".into());
        }
        Ok(Self {
            name: n,
            vm,
            source,
            functions,
        })
    }
    fn info(&self, code: bool) -> Reply {
        let mut values = vec![
            (
                Reply::text("library_name"),
                Reply::Bulk(self.name.clone().into()),
            ),
            (Reply::text("engine"), Reply::text("LUA")),
            (
                Reply::text("functions"),
                Reply::Array(self.functions.values().map(Registered::info).collect()),
            ),
        ];
        if code {
            values.push((
                Reply::text("library_code"),
                Reply::Bulk(self.source.clone()),
            ));
        }
        Reply::Map(values)
    }
}

#[derive(Default, Clone)]
pub(super) struct Catalog(BTreeMap<String, Arc<Library>>);
impl Catalog {
    pub fn memory_bytes(&self) -> u64 {
        self.0
            .values()
            .map(|lib| (lib.vm.lua.used_memory() as u64).saturating_add(lib.source.len() as u64))
            .fold(0, u64::saturating_add)
    }
    pub fn publish_counts(&self, running: &super::scripts::Running) {
        running.catalog(
            self.0.len(),
            self.0.values().map(|l| l.functions.len()).sum(),
        );
    }
    pub fn recover(db: &Db) -> Result<Self, String> {
        let mut catalog = Self::default();
        for (key, entry) in &db.data.entries {
            let Object::String(source) = &entry.value else {
                return Err("invalid function catalog record".into());
            };
            let lib = Library::load(source.clone())?;
            if key.as_ref() != lib.name.as_bytes() || db.deadlines.contains_key(key) {
                return Err("invalid library name or expiration in catalog".into());
            }
            catalog.insert(Arc::new(lib), false)?;
        }
        Ok(catalog)
    }
    fn insert(&mut self, lib: Arc<Library>, replace: bool) -> Result<(), String> {
        let key = lib.name.clone();
        if self.0.contains_key(&key) && !replace {
            return Err(format!("ERR Library '{}' already exists", lib.name));
        }
        let mut size = lib.source.len();
        for (name, existing) in &self.0 {
            if *name == key {
                continue;
            }
            size += existing.source.len();
            if let Some(collision) = lib
                .functions
                .keys()
                .find(|f| existing.functions.contains_key(*f))
            {
                return Err(format!("ERR Function {collision} already exists"));
            }
        }
        if size > MAX_CODE || self.0.len() >= MAX_LIBRARIES && !self.0.contains_key(&key) {
            return Err("ERR library limit reached".into());
        }
        self.0.insert(key, lib);
        Ok(())
    }
    pub fn invoke(&self, mut call: Call<'_>) -> Result<Reply, String> {
        let key = name(&call.argv[0])
            .map_err(|_| "ERR Function not found")?
            .to_ascii_lowercase();
        for lib in self.0.values() {
            if let Some(f) = lib.functions.get(&key) {
                if call.readonly && !f.flags.contains("no-writes") {
                    return Err(
                        "ERR Can not execute a script with write flag using *_ro command.".into(),
                    );
                }
                call.readonly |= f.flags.contains("no-writes");
                return lib
                    .vm
                    .invoke(call, &f.callback)
                    .map_err(|e| format!("ERR {e}"));
            }
        }
        Err("ERR Function not found".into())
    }
}

impl Engine {
    fn install_catalog(&mut self, next: Catalog) -> Result<(), String> {
        if let Some(free) = self.tenant_remaining()
            && next.memory_bytes() > free.saturating_add(self.functions.memory_bytes())
        {
            return Err("OOM function catalog exceeds the tenant memory quota".into());
        }
        let db = &mut self.dbs[CATALOG_DB];
        for name in self.functions.0.keys().filter(|k| !next.0.contains_key(*k)) {
            db.delete(&Bytes::copy_from_slice(name.as_bytes()));
        }
        for (name, lib) in &next.0 {
            if self
                .functions
                .0
                .get(name)
                .is_none_or(|old| old.source != lib.source)
            {
                db.store(
                    &Bytes::copy_from_slice(name.as_bytes()),
                    Object::String(lib.source.clone()),
                    None,
                );
            }
        }
        next.publish_counts(&self.running);
        self.functions = next;
        Ok(())
    }
    pub(super) fn function_command(&mut self, a: &[Bytes]) -> Result<Reply, String> {
        match a {
            [cmd, rest @ ..] if eq(cmd, b"LOAD") => {
                let (source, replace) = match rest {
                    [s] => (s, false),
                    [flag, s] if eq(flag, b"REPLACE") => (s, true),
                    _ => return Err("ERR Unknown option given".into()),
                };
                let lib = Library::load(source.clone())?;
                let reply = Reply::Bulk(lib.name.clone().into());
                let mut next = self.functions.clone();
                next.insert(Arc::new(lib), replace)?;
                self.install_catalog(next)?;
                Ok(reply)
            }
            [cmd, n] if eq(cmd, b"DELETE") => {
                let key = name(n).map_err(|_| "ERR Library not found")?;
                let mut next = self.functions.clone();
                next.0.remove(&key).ok_or("ERR Library not found")?;
                self.install_catalog(next)?;
                Ok(Reply::ok())
            }
            [cmd, opts @ ..]
                if eq(cmd, b"FLUSH")
                    && (opts.is_empty()
                        || opts.len() == 1
                            && (eq(&opts[0], b"SYNC") || eq(&opts[0], b"ASYNC"))) =>
            {
                self.install_catalog(Catalog::default())?;
                Ok(Reply::ok())
            }
            [cmd] if eq(cmd, b"DUMP") => Ok(Reply::Bulk(dump::encode(
                self.functions.0.values().map(|l| &l.source),
            ))),
            [cmd, payload, opts @ ..] if eq(cmd, b"RESTORE") => {
                let mode = match opts {
                    [] => b"APPEND".as_slice(),
                    [opt] => opt.as_ref(),
                    _ => return Err("ERR syntax error".into()),
                };
                let flush = eq(mode, b"FLUSH");
                let replace = eq(mode, b"REPLACE");
                if !flush && !replace && !eq(mode, b"APPEND") {
                    return Err("ERR Wrong restore policy".into());
                }
                let mut incoming = Catalog::default();
                for source in dump::decode(payload)? {
                    incoming.insert(Arc::new(Library::load(source)?), false)?;
                }
                let mut next = if flush {
                    Catalog::default()
                } else {
                    self.functions.clone()
                };
                if replace {
                    next.0.retain(|name, _| !incoming.0.contains_key(name));
                }
                for (_, lib) in incoming.0 {
                    next.insert(lib, false)?;
                }
                self.install_catalog(next)?;
                Ok(Reply::ok())
            }
            [cmd, opts @ ..] if eq(cmd, b"LIST") => {
                let mut opts = opts.iter();
                let mut pattern = None;
                let mut code = false;
                while let Some(opt) = opts.next() {
                    if eq(opt, b"LIBRARYNAME") && pattern.is_none() {
                        pattern = Some(
                            opts.next()
                                .ok_or("ERR missing library pattern")?
                                .to_ascii_lowercase(),
                        );
                    } else if eq(opt, b"WITHCODE") && !code {
                        code = true;
                    } else {
                        return Err("ERR syntax error".into());
                    }
                }
                Ok(Reply::Array(
                    self.functions
                        .0
                        .values()
                        .filter(|l| {
                            pattern
                                .as_ref()
                                .is_none_or(|p| glob(p, l.name.to_ascii_lowercase().as_bytes()))
                        })
                        .map(|l| l.info(code))
                        .collect(),
                ))
            }
            [cmd] if eq(cmd, b"KILL") => Ok(self.running.kill(Op::Function)),
            [cmd] if eq(cmd, b"STATS") => Ok(self.running.stats()),
            _ => Err("ERR unknown subcommand or wrong arguments for FUNCTION".into()),
        }
    }
}
