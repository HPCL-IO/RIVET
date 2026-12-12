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
const MAX_LIBRARIES: usize = 65_536;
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
    callback: Option<Function>,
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
            callback: Some(callback),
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
    vm: Option<Vm>,
    functions: BTreeMap<String, Registered>,
}
impl Library {
    fn vm_bytes(&self) -> u64 {
        self.vm.as_ref().map_or(0, |vm| vm.memory_bytes() as u64)
    }
    fn index_bytes(&self) -> u64 {
        let mut size = size_of::<Library>() + self.name.len() * 2;
        for (name, registration) in &self.functions {
            size += size_of::<Registered>()
                + size_of::<String>() * 3
                + name.len() * 3
                + self.name.len()
                + registration.description.as_ref().map_or(0, Bytes::len)
                + registration
                    .flags
                    .iter()
                    .map(|f| size_of::<String>() + f.len())
                    .sum::<usize>();
        }
        size as u64
    }
    fn memory_bytes(&self) -> u64 {
        self.source.len() as u64 + self.index_bytes() + self.vm_bytes()
    }
    fn matches_registration(&self, active: &Self) -> bool {
        active.name == self.name
            && self.functions.len() == active.functions.len()
            && self.functions.iter().all(|(key, f)| {
                active.functions.get(key).is_some_and(|g| {
                    g.name == f.name && g.flags == f.flags && g.description == f.description
                })
            })
    }
    fn load(source: Bytes, warm: bool) -> Result<Self, String> {
        // Keep a bounded set of ready VMs for small catalogs. Validate larger
        // catalogs just as eagerly, retaining source and signatures until use.
        let mut lib = Self::compile(source, None)?;
        if warm && lib.vm_bytes() <= 64 * 1024 {
            return Ok(lib);
        }
        for f in lib.functions.values_mut() {
            f.callback = None;
        }
        lib.vm = None;
        Ok(lib)
    }
    fn compile(source: Bytes, activation_budget: Option<u64>) -> Result<Self, String> {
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
        if let Some(free) = activation_budget {
            let limit = free.min(16 * 1024 * 1024) as usize;
            if vm.memory_bytes() >= limit {
                return Err("OOM function catalog exceeds its memory budget".into());
            }
            vm.lua
                .set_memory_limit(limit)
                .map_err(|e| format!("OOM {e}"))?;
        }
        let chunk = vm
            .compile(&source[end..])
            .map_err(|e| format!("ERR Error compiling function: {e}"))?;
        let functions = RefCell::new(BTreeMap::new());
        let loading = Arc::new(std::sync::atomic::AtomicBool::new(true));
        vm.lua
            .scope(|scope| {
                let api = vm.load_api(activation_budget.is_none())?;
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
            vm: Some(vm),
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
pub(super) struct Catalog {
    libraries: BTreeMap<String, Arc<Library>>,
    owners: BTreeMap<String, String>,
    source_bytes: usize,
    index_bytes: u64,
    vm_bytes: u64,
}
impl Catalog {
    fn prewarm(&self) -> bool {
        self.libraries.len() < 32 && self.vm_bytes < 2 * 1024 * 1024
    }
    pub(super) fn vm_bytes(&self) -> u64 {
        self.vm_bytes
    }
    pub fn memory_bytes(&self) -> u64 {
        self.vm_bytes + self.source_bytes as u64 + self.index_bytes
    }
    pub fn publish_counts(&self, running: &super::scripts::Running) {
        running.catalog(self.libraries.len(), self.owners.len());
    }
    pub fn recover(db: &Db) -> Result<Self, String> {
        let mut catalog = Self::default();
        for (key, entry) in &db.data.entries {
            let Object::String(source) = &entry.value else {
                return Err("invalid function catalog record".into());
            };
            // Recovery must not depend on hash iteration order or the size of
            // an optional VM cache. Admit the persisted signatures first.
            let lib = Library::load(source.read()?, false)?;
            if key.as_ref() != lib.name.as_bytes() || db.deadlines.contains_key(key) {
                return Err("invalid library name or expiration in catalog".into());
            }
            catalog.insert(lib, false)?;
        }
        Ok(catalog)
    }

    fn check_insert(&self, lib: &Library, replace: bool) -> Result<u64, String> {
        let previous = self.libraries.get(&lib.name);
        if previous.is_some() && !replace {
            return Err(format!("ERR Library '{}' already exists", lib.name));
        }
        for name in lib.functions.keys() {
            if self
                .owners
                .get(name)
                .is_some_and(|owner| owner != &lib.name)
            {
                return Err(format!("ERR Function {name} already exists"));
            }
        }
        let size = self.source_bytes + lib.source.len() - previous.map_or(0, |l| l.source.len());
        let total =
            self.memory_bytes() + lib.memory_bytes() - previous.map_or(0, |l| l.memory_bytes());
        if size > MAX_CODE
            || total > MAX_CATALOG_BYTES
            || (self.libraries.len() >= MAX_LIBRARIES && previous.is_none())
        {
            return Err("ERR library limit reached".into());
        }
        Ok(total)
    }
    fn remove(&mut self, key: &str) -> Option<Arc<Library>> {
        let old = self.libraries.remove(key)?;
        for name in old.functions.keys() {
            self.owners.remove(name);
        }
        self.source_bytes -= old.source.len();
        self.vm_bytes -= old.vm_bytes();
        self.index_bytes -= old.index_bytes();
        Some(old)
    }
    fn register(&mut self, lib: Arc<Library>) {
        self.remove(&lib.name);
        for name in lib.functions.keys() {
            self.owners.insert(name.clone(), lib.name.clone());
        }
        self.source_bytes += lib.source.len();
        self.vm_bytes += lib.vm_bytes();
        self.index_bytes += lib.index_bytes();
        self.libraries.insert(lib.name.clone(), lib);
    }
    fn insert(&mut self, lib: Library, replace: bool) -> Result<(), String> {
        self.check_insert(&lib, replace)?;
        self.register(Arc::new(lib));
        Ok(())
    }
    pub(super) fn flags(&self, name: &[u8]) -> Option<&BTreeSet<String>> {
        let key = std::str::from_utf8(name).ok()?.to_ascii_lowercase();
        let owner = self.owners.get(&key)?;
        Some(&self.libraries[owner].functions[&key].flags)
    }
    pub fn invoke(&mut self, mut call: Call<'_>, available: u64) -> Result<Reply, String> {
        let key = name(&call.argv[0])
            .map_err(|_| "ERR Function not found")?
            .to_ascii_lowercase();
        let owner = self.owners.get(&key).ok_or("ERR Function not found")?;
        let lib = self.libraries.get_mut(owner).expect("indexed library");
        let readonly = lib.functions[&key].flags.contains("no-writes");
        if call.readonly && !readonly {
            return Err("ERR Can not execute a script with write flag using *_ro command.".into());
        }
        call.readonly |= readonly;
        if lib.vm.is_none() {
            let remaining = call.free.unwrap_or(0).min(available);
            call.free = Some(remaining);
            let active = Library::compile(lib.source.clone(), Some(remaining))?;
            if !lib.matches_registration(&active) {
                return Err("ERR library registration changed".into());
            }
            let bytes = active.vm_bytes();
            if let Some(free) = &mut call.free {
                *free = free
                    .checked_sub(bytes)
                    .ok_or("OOM function catalog exceeds its memory budget")?;
            }
            self.vm_bytes += bytes;
            *lib = Arc::new(active);
        }
        let vm = lib.vm.as_ref().expect("active library");
        let callback = lib.functions[&key]
            .callback
            .as_ref()
            .expect("active function");
        let before = lib.vm_bytes();
        let result = vm
            .invoke(call, callback)
            .map_err(|e| super::scripts::invocation_error(e, key.as_bytes()));
        self.vm_bytes = self.vm_bytes - before + lib.vm_bytes();
        result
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
        let weight = 1 + catalog.libraries.len() as u64;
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
    fn check_catalog_size(&self, size: u64) -> Result<(), String> {
        let previous = self.functions.memory_bytes();
        let limit = self.admin.memory_limit().0;
        if limit > 0 && size > previous && self.live_bytes().saturating_add(size - previous) > limit
        {
            return Err("OOM command not allowed when used memory > 'maxmemory'.".into());
        }
        if size > self.catalog_headroom() {
            return Err("OOM function catalog exceeds its memory budget".into());
        }
        if let Some(free) = self.tenant_remaining()
            && size > free.saturating_add(previous)
        {
            return Err("OOM function catalog exceeds the tenant memory quota".into());
        }
        Ok(())
    }
    fn install_catalog(&mut self, next: Catalog) -> Result<(), String> {
        self.check_catalog_size(next.memory_bytes())?;
        let db = &mut self.dbs[CATALOG_DB];
        for name in self
            .functions
            .libraries
            .keys()
            .filter(|k| !next.libraries.contains_key(*k))
        {
            db.delete(&Bytes::copy_from_slice(name.as_bytes()));
        }
        for (name, lib) in &next.libraries {
            if self
                .functions
                .libraries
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
                let lib = Library::load(Bytes::copy_from_slice(source), self.functions.prewarm())?;
                self.check_catalog_size(self.functions.check_insert(&lib, replace)?)?;
                let name = Bytes::copy_from_slice(lib.name.as_bytes());
                if self.functions.libraries.get(&lib.name).is_none_or(|l| l.source != lib.source) {
                    self.dbs[CATALOG_DB].store(&name, Object::string(lib.source.clone()),None);
                }
                self.functions.register(Arc::new(lib));
                self.functions.publish_counts(&self.running);
                Ok(Reply::Bulk(name))
            }
            [cmd, n] if eq(cmd, b"DELETE") => {
                let key = name(n).map_err(|_| "ERR Library not found")?;
                self.functions.remove(&key).ok_or("ERR Library not found")?;
                self.dbs[CATALOG_DB].delete(&Bytes::copy_from_slice(key.as_bytes()));
                self.functions.publish_counts(&self.running);
                Ok(Reply::ok())
            }
            [cmd, opts @ ..]
                if eq(cmd, b"FLUSH")
                    && (opts.is_empty()
                        || opts.len() == 1
                            && (eq(&opts[0], b"SYNC") || eq(&opts[0], b"ASYNC"))) =>
            {
                let old = (opts.first().is_some_and(|opt| eq(opt, b"ASYNC"))
                    && self.functions.libraries.len() >= 64)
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
                self.functions.libraries.values().map(|l| &l.source),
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
                    incoming.insert(Library::load(source, false)?, false)?;
                }
                let mut next = if flush {
                    Catalog::default()
                } else {
                    self.functions.clone()
                };
                if replace {
                    for name in incoming.libraries.keys() {
                        next.remove(name);
                    }
                }
                for (_, lib) in incoming.libraries {
                    if next.libraries.contains_key(&lib.name) {
                        return Err(format!("ERR Library {} already exists", lib.name));
                    }
                    next.check_insert(&lib, false)?;
                    next.register(lib);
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
                        .libraries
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
