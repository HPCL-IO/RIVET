use super::{
    Engine, Session,
    db::{Db, Object, SYNTAX, eq, integer},
    wire::{Op, Reply},
};
use bytes::{BufMut, Bytes, BytesMut};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};
use wasmi::{
    CompilationMode, Config, EnforcedLimits, Error, Linker, Module, Store, TypedResumableCall,
};
use wasmparser::{Parser, Payload};
mod host;
use host::Host;

pub(super) const PROGRAM_DB: usize = 17;
const PREFIX: &[u8] = b"wasm:";
const MAX_SOURCE: usize = 256 * 1024;
const MAX_CATALOG: usize = 4 * 1024 * 1024;
const MAX_MODULES: usize = 128;
const MAX_MEMORY: usize = 16 * 1024 * 1024;
const MAX_WORKING: usize = MAX_MEMORY + 4 * 1024 * 1024;
const FUEL: u64 = 1_000_000;
const SLICE: u64 = 4096;
const TIME: Duration = Duration::from_millis(100);

pub(super) fn catalog_key(name: &[u8]) -> Result<Bytes, String> {
    if name.is_empty()
        || name.len() > 128
        || !name.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err("ERR invalid WebAssembly function name".into());
    }
    Ok([PREFIX, name].concat().into())
}

fn record(obj: &Object) -> Result<(bool, Bytes), String> {
    if let Object::String(record) = obj
        && let record = record.read()?
        && matches!(record.first(), Some(0 | 1))
        && record.len() <= MAX_SOURCE + 1
    {
        return Ok((record[0] == 1, record.slice(1..)));
    }
    Err("ERR invalid WebAssembly catalog record".into())
}

pub(super) struct Runtime {
    engine: wasmi::Engine,
    linker: Linker<Host>,
}

impl Runtime {
    pub fn new() -> std::io::Result<Self> {
        let mut config = Config::default();
        config
            .consume_fuel(true)
            .enforced_limits(EnforcedLimits::strict())
            .wasm_multi_memory(false)
            .set_max_recursion_depth(128)
            .set_max_stack_height(256 * 1024)
            .set_max_cached_stacks(0)
            .compilation_mode(CompilationMode::Eager);
        let engine = wasmi::Engine::new(&config);
        let mut linker = Linker::new(&engine);
        host::link(&mut linker).map_err(std::io::Error::other)?;
        Ok(Self { engine, linker })
    }
    fn compile(&self, source: &Bytes) -> Result<Module, Error> {
        if source.len() > MAX_SOURCE {
            return Err(Error::new("module exceeds source limit"));
        }
        for item in Parser::new(0).parse_all(source) {
            if matches!(
                item.map_err(|e| Error::new(e.to_string()))?,
                Payload::StartSection { .. }
            ) {
                return Err(Error::new("module start functions are unavailable"));
            }
        }
        Module::new(&self.engine, source)
    }
    fn instantiate(
        &self,
        module: &Module,
        host: Host,
    ) -> Result<(Store<Host>, wasmi::TypedFunc<(), i64>), Error> {
        let mut store = Store::new(&self.engine, host);
        store.limiter(|h| &mut h.limits);
        store.set_fuel(SLICE)?;
        let instance = self.linker.instantiate_and_start(&mut store, module)?;
        instance
            .get_memory(&store, "memory")
            .ok_or_else(|| Error::new("missing exported memory"))?;
        let run = instance.get_typed_func::<(), i64>(&store, "run")?;
        Ok((store, run))
    }
    fn validate(&self, source: &Bytes, memory: usize) -> Result<(), Error> {
        let module = self.compile(source)?;
        self.instantiate(&module, Host::new(memory))?;
        Ok(())
    }
    pub fn validate_catalog(&self, db: &Db) -> Result<(), String> {
        let mut count = 0;
        let mut size = 0;
        for (key, entry) in &db.data.entries {
            let name = key
                .strip_prefix(PREFIX)
                .ok_or("invalid program catalog key")?;
            catalog_key(name)?;
            if db.deadlines.contains_key(key) {
                return Err("expiry on program catalog entry".into());
            }
            let (_, source) = record(&entry.value)?;
            self.validate(&source, MAX_WORKING)
                .map_err(|e| e.to_string())?;
            count += 1;
            size += source.len() + 1;
        }
        if count > MAX_MODULES || size > MAX_CATALOG {
            return Err("program catalog exceeds limits".into());
        }
        Ok(())
    }
    fn invoke(&self, source: &Bytes, host: Host) -> Result<(Host, i64), Error> {
        let module = self.compile(source)?;
        let (mut store, run) = self.instantiate(&module, host)?;
        let deadline = Instant::now() + TIME;
        let mut budget = FUEL - SLICE;
        let mut call = run.call_resumable(&mut store, ())?;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::new("execution deadline exceeded"));
            }
            match call {
                TypedResumableCall::Finished(result) => return Ok((store.into_data(), result)),
                TypedResumableCall::HostTrap(error) => {
                    return Err(Error::new(error.host_error().to_string()));
                }
                TypedResumableCall::OutOfFuel(suspended) => {
                    let left = store.get_fuel()?;
                    let addition = SLICE
                        .max(suspended.required_fuel().saturating_sub(left))
                        .min(budget);
                    if addition == 0 || left + addition < suspended.required_fuel() {
                        return Err(Error::new("instruction limit exceeded"));
                    }
                    store.set_fuel(left + addition)?;
                    budget -= addition;
                    call = suspended.resume(&mut store)?;
                }
            }
        }
    }
}

impl Engine {
    pub(super) fn wasm_command(&mut self, args: &[Bytes]) -> Result<Reply, String> {
        let free = self.tenant_remaining().unwrap_or(u64::MAX);
        let db = &mut self.dbs[PROGRAM_DB];
        match args {
            [cmd] if eq(cmd, b"LIST") => {
                let mut names: Vec<_> = db
                    .data
                    .entries
                    .keys()
                    .filter(|k| k.starts_with(PREFIX))
                    .map(|k| k.slice(PREFIX.len()..))
                    .collect();
                names.sort_unstable();
                Ok(Reply::Array(names.into_iter().map(Reply::Bulk).collect()))
            }
            [cmd, name] if eq(cmd, b"DELETE") => {
                Ok(Reply::Int(db.delete(&catalog_key(name)?) as i64))
            }
            [cmd, name, mode, rest @ ..] if eq(cmd, b"LOAD") => {
                let key = catalog_key(name)?;
                let (source, replace) = match rest {
                    [source] => (source, false),
                    [flag, source] if eq(flag, b"REPLACE") => (source, true),
                    _ => return Err(SYNTAX.into()),
                };
                let write = eq(mode, b"WRITE");
                if !write && !eq(mode, b"READ") {
                    return Err(SYNTAX.into());
                }
                if source.len() > MAX_SOURCE {
                    return Err("ERR module exceeds source limit".into());
                }
                let mut count = 0;
                let mut used = 0;
                let mut prior = 0;
                for (k, e) in &db.data.entries {
                    if !k.starts_with(PREFIX) {
                        continue;
                    }
                    let (_, bytes) = record(&e.value)?;
                    if *k == key {
                        if !replace {
                            return Err("ERR WebAssembly function already exists".into());
                        }
                        prior = bytes.len() + 1;
                    } else {
                        used += bytes.len() + 1;
                        count += 1;
                    }
                }
                if used + source.len() + 1 > MAX_CATALOG || count >= MAX_MODULES {
                    return Err("ERR WebAssembly catalog full".into());
                }
                let charge = source.len() + 1 + if prior == 0 { key.len() + 256 } else { 0 };
                if charge.saturating_sub(prior) as u64 > free {
                    return Err("OOM WebAssembly catalog exceeds tenant memory quota".into());
                }
                self.wasm
                    .validate(
                        source,
                        MAX_WORKING.min(usize::try_from(free).unwrap_or(usize::MAX)),
                    )
                    .map_err(|e| format!("ERR WebAssembly: {e}"))?;
                let mut data = BytesMut::with_capacity(source.len() + 1);
                data.put_u8(write as u8);
                data.extend_from_slice(source);
                db.store(&key, Object::string(data.freeze()), None);
                Ok(Reply::ok())
            }
            _ => Err(SYNTAX.into()),
        }
    }
    pub(super) fn wasm_call(
        &mut self,
        s: &Session,
        op: Op,
        a: &[Bytes],
        now: i64,
    ) -> Result<Reply, String> {
        self.wasm_as(s.db, &s.user, s.addr, op, a, now)
    }
    pub(super) fn wasm_as(
        &mut self,
        db: usize,
        user: &Bytes,
        addr: std::net::SocketAddr,
        op: Op,
        a: &[Bytes],
        now: i64,
    ) -> Result<Reply, String> {
        let n = usize::try_from(integer(&a[1])?).map_err(|_| SYNTAX)?;
        let (keys, args) = a[2..].split_at_checked(n).ok_or(SYNTAX)?;
        let key = catalog_key(&a[0])?;
        let stored = self.dbs[PROGRAM_DB]
            .data
            .entries
            .get(&key)
            .ok_or("ERR WebAssembly function not found")?;
        let (write, source) = record(&stored.value)?;
        if write && op == Op::RvwcallRo {
            return Err("ERR write function called in read-only mode".into());
        }
        let memory = self
            .tenant_remaining()
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(MAX_WORKING)
            .min(MAX_WORKING);
        let mut host = Host::new(memory);
        host.authority = Some(host::Authority {
            acl: self.acl.clone(),
            user: user.clone(),
            addr,
            rate: self.tenant_rate.clone(),
            write,
        });
        host.keys = keys.to_vec();
        host.args = args.to_vec();
        let db = &mut self.dbs[db];
        for key in keys {
            db.expire_key(key, now);
            let value = match db.data.entries.get(key).map(|e| &e.value) {
                None => Ok(None),
                Some(Object::String(value)) => value.read().map(Some),
                Some(_) => Err(super::db::WRONG),
            };
            host.values.insert(key.clone(), value);
        }
        let (host, result) = self
            .wasm
            .invoke(&source, host)
            .map_err(|e| format!("ERR WebAssembly: {e}"))?;
        for (key, value) in host.effects {
            if let Some(value) = value {
                db.store(&key, Object::string(value), None);
            } else {
                db.delete(&key);
            }
        }
        Ok(host.reply.map(Reply::Bulk).unwrap_or(Reply::Int(result)))
    }
}
