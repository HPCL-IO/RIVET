use super::{
    Engine,
    db::{Db, Object, eq, glob},
    scripts::{Call, Vm, validate_flag},
    wire::{Op, Reply},
};
use bytes::Bytes;
use mlua::{Function, MultiValue, Value};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
mod dump;

pub(super) const CATALOG_DB: usize = 16;
const MAX_LIBRARIES: usize = 4096;
const MAX_CATALOG_BYTES: u64 = 64 * 1024 * 1024;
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
        let error = mlua::Error::runtime;
        let mut flags = BTreeSet::new();
        let mut description = None;
        let args = args.into_vec();
        let (n, callback) = match args.as_slice() {
            [n, callback] => {
                let Value::String(n) = n else {
                    return Err(error(
                        "first argument to redis.register_function must be a string",
                    ));
                };
                let Value::Function(callback) = callback else {
                    return Err(error(
                        "second argument to redis.register_function must be a function",
                    ));
                };
                (n.clone(), callback.clone())
            }
            [Value::Table(t)] => {
                let mut name = None;
                let mut callback = None;
                for entry in t.clone().pairs::<Value, Value>() {
                    let (Value::String(k), value) = entry? else {
                        return Err(error(
                            "named argument key given to redis.register_function is not a string",
                        ));
                    };
                    match k.as_bytes().to_ascii_lowercase().as_slice() {
                        b"function_name" => {
                            let Value::String(text) = value else {
                                return Err(error(
                                    "function_name argument given to redis.register_function must be a string",
                                ));
                            };
                            name = Some(text);
                        }
                        b"callback" => {
                            let Value::Function(f) = value else {
                                return Err(error(
                                    "callback argument given to redis.register_function must be a function",
                                ));
                            };
                            callback = Some(f);
                        }
                        b"description" => {
                            let Value::String(text) = value else {
                                return Err(error(
                                    "description argument given to redis.register_function must be a string",
                                ));
                            };
                            description = Some(Bytes::copy_from_slice(&text.as_bytes()));
                        }
                        b"flags" => {
                            let Value::Table(options) = value else {
                                return Err(error(
                                    "flags argument to redis.register_function must be a table representing function flags",
                                ));
                            };
                            for flag in options.sequence_values::<Value>() {
                                let Value::String(text) = flag? else {
                                    return Err(error("unknown flag given"));
                                };
                                let flag = text.to_string_lossy().to_ascii_lowercase();
                                validate_flag(&flag).map_err(|_| error("unknown flag given"))?;
                                flags.insert(flag);
                            }
                        }
                        _ => {
                            return Err(error("unknown argument given to redis.register_function"));
                        }
                    }
                }
                (
                    name.ok_or_else(|| {
                        error("redis.register_function must get a function name argument")
                    })?,
                    callback.ok_or_else(|| {
                        error("redis.register_function must get a callback argument")
                    })?,
                )
            }
            [_] => {
                return Err(error(
                    "calling redis.register_function with a single argument is only applicable to Lua table",
                ));
            }
            _ => {
                return Err(error(
                    "wrong number of arguments to redis.register_function",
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
        if !source.starts_with(b"#!") {
            return Err("ERR Missing library metadata".into());
        }
        let end = source
            .iter()
            .position(|b| *b == b'\n')
            .ok_or("ERR Invalid library metadata")?;
        let words = super::wire::split_arguments(source.slice(..end))
            .map_err(|_| "ERR Invalid library metadata")?;
        let (engine, metadata) = words.split_first().ok_or("ERR Invalid library metadata")?;
        let mut library_name = None;
        for word in metadata {
            if !word
                .get(..5)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"name="))
            {
                return Err(format!(
                    "ERR Invalid metadata value given: {}",
                    String::from_utf8_lossy(word)
                ));
            }
            if library_name.replace(&word[5..]).is_some() {
                return Err(
                    "ERR Invalid metadata value, name argument was given multiple times".into(),
                );
            }
        }
        let n = name(library_name.ok_or("ERR Library name was not given")?)
            .map_err(|e| format!("ERR {e}"))?;
        let engine = engine
            .strip_prefix(b"#!")
            .ok_or("ERR Invalid library metadata")?;
        if !engine.eq_ignore_ascii_case(b"lua") {
            return Err(format!(
                "ERR Engine '{}' not found",
                String::from_utf8_lossy(engine)
            ));
        }
        let vm = Vm::new().map_err(|e| format!("ERR {e}"))?;
        let chunk = vm
            .compile(&source[end..])
            .map_err(|e| format!("ERR Error compiling function: {e}"))?;
        let functions = RefCell::new(BTreeMap::new());
        let loading = Arc::new(std::sync::atomic::AtomicBool::new(true));
        vm.lua
            .scope(|scope| {
                let api = vm.load_api()?;
                let register = scope.create_function(|_, args: MultiValue| {
                        let f = Registered::parse(args)?;
                        let mut map = functions.borrow_mut();
                        let name = f.name.to_ascii_lowercase();
                        if map.contains_key(&name) {
                            return Err(mlua::Error::runtime(
                                "Function already exists in the library",
                            ));
                        }
                        if map.len() >= 4096 {
                            return Err(mlua::Error::runtime("function limit reached"));
                        }
                        map.insert(name, f);
                        Ok(())
                    })?;
                let active = loading.clone();
                api.raw_set("register_function", vm.lua.create_function(move |_, args: MultiValue| {
                    if !active.load(Ordering::Acquire) {
                        return Err(mlua::Error::runtime("redis.register_function can only be called on FUNCTION LOAD command"));
                    }
                    register.call::<()>(args)
                })?)?;
                vm.globals.raw_set("redis", vm.readonly(api, true)?)?;
                chunk.call::<()>(())
            })
            .map_err(|e| format!("ERR Error registering functions: {e}"))?;
        loading.store(false, Ordering::Release);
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
    pub(super) fn vm_bytes(&self) -> usize {
        self.0.values().map(|l| l.vm.lua.used_memory()).sum()
    }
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
            let lib = Library::load(source.read()?)?;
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
        let mut vm_bytes = lib.vm.lua.used_memory() as u64;
        for (name, existing) in &self.0 {
            if *name == key {
                continue;
            }
            size += existing.source.len();
            vm_bytes = vm_bytes.saturating_add(existing.vm.lua.used_memory() as u64);
            if let Some(collision) = lib
                .functions
                .keys()
                .find(|f| existing.functions.contains_key(*f))
            {
                return Err(format!("ERR Function {collision} already exists"));
            }
        }
        if size > MAX_CODE
            || vm_bytes.saturating_add(size as u64) > MAX_CATALOG_BYTES
            || self.0.len() >= MAX_LIBRARIES && !self.0.contains_key(&key)
        {
            return Err("ERR library limit reached".into());
        }
        self.0.insert(key, lib);
        Ok(())
    }
    pub(super) fn flags(&self, name: &[u8]) -> Option<&BTreeSet<String>> {
        let name = std::str::from_utf8(name).ok()?.to_ascii_lowercase();
        self.0
            .values()
            .find_map(|lib| lib.functions.get(&name))
            .map(|f| &f.flags)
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

#[derive(Default)]
pub(super) struct Released {
    pending: AtomicU64,
    bytes: AtomicU64,
    completed: AtomicU64,
}

impl Released {
    pub(super) fn retained_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Acquire)
    }
    pub(super) fn counters(&self) -> (u64, u64) {
        (
            self.pending.load(Ordering::Relaxed),
            self.completed.load(Ordering::Relaxed),
        )
    }
    pub(super) fn reset_stats(&self) {
        self.completed.store(0, Ordering::Relaxed);
    }
    fn defer(self: &Arc<Self>, catalog: Catalog) {
        let weight = 1 + catalog.0.len() as u64;
        if weight < 64
            || self
                .pending
                .compare_exchange(0, weight, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        self.bytes.store(catalog.memory_bytes(), Ordering::Release);
        let metrics = self.clone();
        if std::thread::Builder::new()
            .name("function-cleanup".into())
            .spawn(move || {
                drop(catalog);
                metrics.completed.fetch_add(weight, Ordering::Relaxed);
                metrics.bytes.store(0, Ordering::Release);
                metrics.pending.store(0, Ordering::Release);
            })
            .is_err()
        {
            self.bytes.store(0, Ordering::Release);
            self.pending.store(0, Ordering::Release);
        }
    }
}

impl Engine {
    fn catalog_headroom(&self) -> u64 {
        MAX_CATALOG_BYTES.saturating_sub(self.released_functions.retained_bytes())
    }
    pub(super) fn script_headroom(&self) -> u64 {
        self.catalog_headroom()
            .saturating_sub(self.functions.memory_bytes())
    }
    fn install_catalog(&mut self, next: Catalog) -> Result<(), String> {
        let previous = self.functions.memory_bytes();
        let size = next.memory_bytes();
        let limit = self.admin.memory_limit().0;
        if limit > 0 && size > previous && self.live_bytes().saturating_add(size - previous) > limit
        {
            return Err("OOM command not allowed when used memory > 'maxmemory'.".into());
        }
        if size > self.catalog_headroom() {
            return Err("OOM function catalog exceeds its memory budget".into());
        }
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
                    Object::string(lib.source.clone()),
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
                let old = (opts.first().is_some_and(|opt| eq(opt, b"ASYNC"))
                    && self.functions.0.len() >= 64)
                    .then(|| self.functions.clone());
                self.install_catalog(Catalog::default())?;
                if let Some(catalog) = old {
                    self.released_functions.defer(catalog);
                }
                Ok(Reply::ok())
            }
            [cmd, _] if eq(cmd, b"FLUSH") => {
                Err("ERR FUNCTION FLUSH only supports SYNC|ASYNC".into())
            }
            [cmd, ..] if eq(cmd, b"FLUSH") => Err("ERR unknown subcommand or wrong number of arguments for 'flush'. Try FUNCTION HELP.".into()),
            [cmd] if eq(cmd, b"DUMP") => Ok(Reply::Bulk(dump::encode(
                self.functions.0.values().map(|l| &l.source),
            ))),
            [cmd, payload, opts @ ..] if eq(cmd, b"RESTORE") => {
                let mode = match opts {
                    [] => b"APPEND".as_slice(),
                    [opt] => opt.as_ref(),
                    _ => return Err("ERR unknown subcommand or wrong number of arguments for 'restore'. Try FUNCTION HELP.".into()),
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
                    if next.0.contains_key(&lib.name) {
                        return Err(format!("ERR Library {} already exists", lib.name));
                    }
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
                                .ok_or("ERR library name argument was not given")?
                                .to_ascii_lowercase(),
                        );
                    } else if eq(opt, b"WITHCODE") && !code {
                        code = true;
                    } else {
                        return Err(format!(
                            "ERR Unknown argument {}",
                            String::from_utf8_lossy(opt)
                        ));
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
