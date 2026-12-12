use super::{
    db::Db,
    wire::{Op, Reply},
};
use bytes::Bytes;
use mlua::{ChunkMode, HookTriggers, Lua, LuaOptions, MultiValue, StdLib, Value, VmState};
mod bit;
mod control;
mod json;
mod msgpack;
use control::Execution;
pub(super) use control::Running;
use mlua::{Function, Table};
use sha1::{Digest, Sha1};
use std::{
    cell::{Cell, RefCell},
    sync::{Arc, atomic::AtomicU8},
    time::{Duration, Instant},
};

pub(super) fn digest(source: &Bytes) -> Bytes {
    format!("{:x}", Sha1::digest(source)).into()
}

pub(super) struct Vm {
    pub lua: Lua,
    pub globals: Table,
    env: Table,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Acknowledgements {
    pub replicas: i64,
    pub durable: i64,
    pub local: bool,
    pub journal: bool,
}

pub(super) struct Call<'a> {
    pub dbs: &'a mut [Db],
    pub admin: &'a mut super::admin::Admin,
    pub hub: Option<&'a super::pubsub::Hub>,
    pub selected: usize,
    pub no_touch: bool,
    pub acknowledgements: Acknowledgements,
    pub running: &'a Running,
    pub acl: Arc<super::acl::Registry>,
    pub rate: Option<Arc<super::tenants::Rate>>,
    pub free: Option<u64>,
    pub user: Bytes,
    pub addr: std::net::SocketAddr,
    pub op: Op,
    pub argv: &'a [Bytes],
    pub nkeys: usize,
    pub now: i64,
    pub readonly: bool,
    pub declared_only: bool,
}

#[derive(Clone)]
struct Deadline {
    state: Option<Arc<AtomicU8>>,
    end: Instant,
}

impl Deadline {
    fn current(lua: &Lua) -> mlua::Result<Self> {
        lua.app_data_ref::<Self>()
            .as_deref()
            .cloned()
            .ok_or_else(|| mlua::Error::runtime("script context is inactive"))
    }
    fn check(&self) -> mlua::Result<()> {
        if self.state.as_ref().is_some_and(|s| Execution::killed(s)) {
            return Err(mlua::Error::runtime("Script killed by user"));
        }
        if Instant::now() >= self.end {
            return Err(mlua::Error::runtime(if self.state.is_some() {
                "script time limit exceeded"
            } else {
                "FUNCTION LOAD timeout"
            }));
        }
        Ok(())
    }
}

struct Work {
    left: usize,
    deadline: Deadline,
}

impl Work {
    fn new(lua: &Lua, limit: usize) -> mlua::Result<Self> {
        let deadline = Deadline::current(lua)?;
        deadline.check()?;
        Ok(Self {
            left: limit,
            deadline,
        })
    }
    fn check(&self, position: usize) -> mlua::Result<()> {
        if position.is_multiple_of(1024) {
            self.deadline.check()?;
        }
        Ok(())
    }
    fn consume(&mut self) -> mlua::Result<()> {
        self.left = self
            .left
            .checked_sub(1)
            .ok_or_else(|| mlua::Error::runtime("script value count exceeds limit"))?;
        self.check(self.left)
    }
}

fn time_limit(lua: &Lua, state: Option<Arc<AtomicU8>>, end: Instant) -> mlua::Result<()> {
    let deadline = Deadline { state, end };
    lua.set_app_data(deadline.clone());
    lua.set_hook(
        HookTriggers::new().every_nth_instruction(1000),
        move |_, _| {
            deadline.check()?;
            Ok(VmState::Continue)
        },
    )
}

pub(super) fn check_scope(op: Op, args: &[Bytes], keys: &[Bytes]) -> Result<(), &'static str> {
    if matches!(op, Op::Ping | Op::Echo | Op::Time) {
        return Ok(());
    }
    let targets = super::acl::keys::targets(op, &super::acl::name(op, args), args)
        .map_err(|_| "ERR cannot determine declared keys")?;
    if targets.all_read
        || targets.all_write
        || targets.keys.is_empty()
        || matches!(op, Op::Sort | Op::SortRo)
        || targets.keys.iter().any(|(key, _)| !keys.contains(key))
    {
        return Err("ERR operation accesses keys outside the declared key set");
    }
    Ok(())
}

impl Vm {
    pub fn new() -> mlua::Result<Self> {
        let lua = Lua::new_with(
            StdLib::TABLE | StdLib::STRING | StdLib::MATH,
            LuaOptions::default(),
        )?;
        lua.set_memory_limit(16 * 1024 * 1024)?;
        // Check the result count in a wider type before allocating Lua stack
        // slots. Preserve nil holes, negative keys and empty ranges.
        lua.globals().raw_set(
            "unpack",
            lua.create_function(
                |_, (table, first, last): (Table, Option<i64>, Option<i64>)| {
                    let first = first.unwrap_or(1);
                    let last = last.unwrap_or_else(|| table.raw_len() as i64);
                    let count = (i128::from(last) - i128::from(first) + 1).max(0);
                    if count > 8_000 {
                        return Err(mlua::Error::runtime("too many results to unpack"));
                    }
                    let mut out = MultiValue::with_capacity(count as usize);
                    for key in first..=last {
                        out.push_back(table.raw_get::<Value>(key)?);
                    }
                    Ok(out)
                },
            )?,
        )?;
        let globals = lua.create_table()?;
        let env = lua.create_table()?;
        let meta = lua.create_table()?;
        let names = globals.clone();
        meta.raw_set(
            "__index",
            lua.create_function(move |_, (env, name): (Table, mlua::String)| {
                if name.as_bytes().as_ref() == b"_G" {
                    return Ok(Value::Table(env));
                }
                let value = names.raw_get::<Value>(name.clone())?;
                if value == Value::Nil {
                    return Err(mlua::Error::runtime(format!(
                        "Script attempted to access nonexistent global variable '{}'",
                        name.to_string_lossy()
                    )));
                }
                Ok(value)
            })?,
        )?;
        meta.raw_set(
            "__newindex",
            lua.create_function(|_, _: MultiValue| -> mlua::Result<()> {
                Err(mlua::Error::runtime("Attempt to modify a readonly table"))
            })?,
        )?;
        meta.raw_set("__metatable", false)?;
        env.set_metatable(Some(meta))?;
        Ok(Self { lua, globals, env })
    }
    pub(super) fn memory_bytes(&self) -> usize {
        self.lua
            .used_memory()
            .saturating_add(json::retained(&self.lua))
    }
    pub fn compile(&self, code: &[u8]) -> mlua::Result<Function> {
        self.lua
            .load(code)
            .set_name("@user_script")
            .set_mode(ChunkMode::Text)
            .set_environment(self.env.clone())
            .into_function()
    }
    pub(super) fn readonly(&self, table: Table, strict: bool) -> mlua::Result<Table> {
        let proxy = self.lua.create_table()?;
        let meta = self.lua.create_table()?;
        meta.raw_set(
            "__index",
            self.lua
                .create_function(move |_, (_, key): (Table, Value)| {
                    let result = table.raw_get::<Value>(key.clone())?;
                    if strict
                        && result == Value::Nil
                        && let Value::String(name) = key
                    {
                        return Err(mlua::Error::runtime(format!(
                            "Script attempted to access nonexistent global variable '{}'",
                            name.to_string_lossy()
                        )));
                    }
                    Ok(result)
                })?,
        )?;
        meta.raw_set(
            "__newindex",
            self.lua
                .create_function(|_, _: MultiValue| -> mlua::Result<()> {
                    Err(mlua::Error::runtime("Attempt to modify a readonly table"))
                })?,
        )?;
        meta.raw_set("__metatable", false)?;
        proxy.set_metatable(Some(meta))?;
        Ok(proxy)
    }
    pub fn load_api(&self) -> mlua::Result<Table> {
        time_limit(&self.lua, None, Instant::now() + Duration::from_millis(100))?;
        let api = self.lua.create_table()?;
        api.set("REDIS_VERSION", "8.0.4")?;
        api.set("REDIS_VERSION_NUM", 0x80004)?;
        for (level, name) in ["LOG_DEBUG", "LOG_VERBOSE", "LOG_NOTICE", "LOG_WARNING"]
            .into_iter()
            .enumerate()
        {
            api.set(name, level)?;
        }
        api.set(
            "log",
            self.lua
                .create_function(|lua, (level, values): (i32, MultiValue)| {
                    if !(0..=3).contains(&level) || values.is_empty() {
                        return Err(mlua::Error::runtime("invalid log arguments"));
                    }
                    let mut message = String::new();
                    for value in values {
                        if let Some(s) = lua.coerce_string(value)? {
                            if !message.is_empty() {
                                message.push(' ');
                            }
                            message.extend(s.to_string_lossy().chars().take(1024));
                        }
                        if message.len() >= 4096 {
                            break;
                        }
                    }
                    eprintln!("lua[{level}] {message:?}");
                    Ok(())
                })?,
        )?;
        Ok(api)
    }
    pub fn invoke(&self, call: Call<'_>, callback: &Function) -> mlua::Result<Reply> {
        let cap = if let Some(free) = call.free {
            let used = self.memory_bytes() as u64;
            let limit = if matches!(call.op, Op::Fcall | Op::FcallRo) {
                free.saturating_add(used)
            } else {
                free
            };
            if used > limit {
                return Err(mlua::Error::runtime(
                    "OOM Lua exceeds the tenant memory quota",
                ));
            }
            limit.min(16 * 1024 * 1024) as usize
        } else {
            16 * 1024 * 1024
        };
        json::set_limit(&self.lua, cap)?;
        for name in [
            "tonumber", "tostring", "type", "pairs", "ipairs", "next", "unpack", "select",
            "assert", "error", "table", "math", "string", "rawget", "rawequal",
        ] {
            let value = match self.lua.globals().raw_get::<Value>(name)? {
                Value::Table(t) => Value::Table(self.readonly(t, false)?),
                other => other,
            };
            self.globals.raw_set(name, value)?;
        }
        if self.globals.raw_get::<Value>("cjson")? == Value::Nil {
            self.globals
                .raw_set("cjson", self.readonly(json::library(&self.lua)?, false)?)?;
            json::set_limit(&self.lua, cap)?;
        }
        if self.globals.raw_get::<Value>("cmsgpack")? == Value::Nil {
            self.globals.raw_set(
                "cmsgpack",
                self.readonly(msgpack::library(&self.lua)?, false)?,
            )?;
        }
        if self.globals.raw_get::<Value>("bit")? == Value::Nil {
            self.globals
                .raw_set("bit", self.readonly(bit::library(&self.lua)?, false)?)?;
        }
        let globals = self.globals.clone();
        let get_meta = self.lua.globals().raw_get::<Function>("getmetatable")?;
        self.globals.raw_set(
            "getmetatable",
            self.lua.create_function(move |_, value: Value| {
                if matches!(value, Value::Table(_)) {
                    get_meta.call::<Value>(value)
                } else {
                    Ok(Value::Nil)
                }
            })?,
        )?;
        let change = self.lua.globals().raw_get::<Function>("setmetatable")?;
        self.globals.raw_set(
            "setmetatable",
            self.lua
                .create_function(move |_, (target, meta): (Table, Option<Table>)| {
                    for name in ["redis", "table", "math", "string"] {
                        if globals
                            .raw_get::<Option<Table>>(name)?
                            .is_some_and(|t| t == target)
                        {
                            return Err(mlua::Error::runtime("attempt to modify a readonly table"));
                        }
                    }
                    change.call::<Table>((target, meta))
                })?,
        )?;
        let function = matches!(call.op, Op::Fcall | Op::FcallRo);
        let execution = call.running.start(call.op, call.argv);
        let api = self.load_api()?;
        let deadline = Instant::now() + Duration::from_millis(100);
        time_limit(&self.lua, Some(execution.state()), deadline)?;
        for method in ["pcall", "xpcall"] {
            let protected = self.lua.globals().raw_get::<Function>(method)?;
            self.globals.raw_set(
                method,
                self.lua.create_function(move |lua, args: MultiValue| {
                    let deadline = Deadline::current(lua)?;
                    deadline.check()?;
                    let values = protected.call::<MultiValue>(args)?;
                    deadline.check()?;
                    Ok(values)
                })?,
            )?;
        }
        for (name, n) in [
            ("REPL_NONE", 0),
            ("REPL_AOF", 1),
            ("REPL_REPLICA", 2),
            ("REPL_SLAVE", 2),
            ("REPL_ALL", 3),
        ] {
            api.set(name, n)?;
        }
        api.set(
            "sha1hex",
            self.lua.create_function(|_, text: mlua::String| {
                Ok(format!("{:x}", Sha1::digest(text.as_bytes())))
            })?,
        )?;
        for (method, field) in [("error_reply", "err"), ("status_reply", "ok")] {
            api.set(
                method,
                self.lua.create_function(move |lua, s: mlua::String| {
                    let data = s.as_bytes();
                    let value = if field == "err" && !data.contains(&b' ') {
                        let mut out = b"ERR ".to_vec();
                        out.extend_from_slice(&data);
                        lua.create_string(out)?
                    } else {
                        s
                    };
                    let t = lua.create_table()?;
                    t.raw_set(field, value)?;
                    Ok(t)
                })?,
            )?;
        }
        if !function {
            api.set(
                "replicate_commands",
                self.lua.create_function(|_, ()| Ok(true))?,
            )?;
            api.set("breakpoint", self.lua.create_function(|_, ()| Ok(false))?)?;
            api.set(
                "debug",
                self.lua.create_function(|_, _: MultiValue| Ok(()))?,
            )?;
        }
        let rules = call.acl.clone();
        let username = call.user.clone();
        api.set(
            "acl_check_cmd",
            self.lua.create_function(move |_, values: MultiValue| {
                let (op, args) = command_args(values).map_err(mlua::Error::runtime)?;
                Ok(rules.inspect(&username, op, &args))
            })?,
        )?;
        let keys = string_table(&self.lua, &call.argv[2..2 + call.nkeys])?;
        let args = string_table(&self.lua, &call.argv[2 + call.nkeys..])?;
        if !function {
            self.globals.raw_set("KEYS", keys.clone())?;
            self.globals.raw_set("ARGV", args.clone())?;
        }
        let admin = RefCell::new(call.admin);
        let dbs = RefCell::new(call.dbs);
        let selected = Cell::new(call.selected);
        let changed = Cell::new(false);
        let resp3 = Cell::new(false);
        let propagation = Cell::new(3);
        let reply = self.lua.scope(|scope| {
            api.set(
                "setresp",
                scope.create_function(|_, v: i32| match v {
                    2 | 3 => {
                        resp3.set(v == 3);
                        Ok(())
                    }
                    _ => Err(mlua::Error::runtime("RESP version must be 2 or 3")),
                })?,
            )?;
            api.set(
                "set_repl",
                scope.create_function(|_, v: i32| {
                    if call.declared_only && v != 3 {
                        return Err(mlua::Error::runtime(
                            "distributed scripts require full effect propagation",
                        ));
                    }
                    if !(0..=3).contains(&v) {
                        return Err(mlua::Error::runtime("invalid replication flags"));
                    }
                    propagation.set(v);
                    Ok(())
                })?,
            )?;
            for (method, raise) in [("call", true), ("pcall", false)] {
                let dbs = &dbs;
                let admin = &admin;
                let selected = &selected;
                let changed = &changed;
                let execution = &execution;
                let propagation = &propagation;
                let resp3 = &resp3;
                let acl = &call.acl;
                let rate = &call.rate;
                let user = &call.user;
                let addr = call.addr;
                api.set(
                    method,
                    scope.create_function(move |lua, values: MultiValue| {
                        let (op, args) = match command_args(values) {
                            Ok(command) => command,
                            Err(error) if raise => return Err(mlua::Error::runtime(error)),
                            Err(error) => return to_lua(lua, Reply::error(error), resp3.get()),
                        };
                        if let Err(e) = acl.check(user, op, &args, "lua", addr) {
                            admin.borrow_mut().reject(op, &args);
                            return if raise {
                                Err(mlua::Error::runtime(e))
                            } else {
                                to_lua(lua, Reply::Error(e), resp3.get())
                            };
                        }
                        if let Some(rate) = rate
                            && let Err(e) = rate.take()
                        {
                            return if raise {
                                Err(mlua::Error::runtime(e))
                            } else {
                                to_lua(lua, Reply::error(e), resp3.get())
                            };
                        }
                        if call.declared_only
                            && let Err(e) = check_scope(op, &args, &call.argv[2..2 + call.nkeys])
                        {
                            return if raise {
                                Err(mlua::Error::runtime(e))
                            } else {
                                to_lua(lua, Reply::error(e), resp3.get())
                            };
                        }
                        let write = !super::read_only(op)
                            && !matches!(op, Op::Select | Op::Wait | Op::Waitaof);
                        let result = if matches!(
                            op,
                            Op::Sync
                                | Op::Debug
                                | Op::Flushdb
                                | Op::Rvchanges
                                | Op::Rvsnapshot
                                | Op::Script
                                | Op::Function
                                | Op::Fcall
                                | Op::FcallRo
                                | Op::Eval
                                | Op::Evalsha
                                | Op::EvalRo
                                | Op::EvalshaRo
                        ) {
                            Err("ERR command unavailable in script")
                        } else if write && call.readonly {
                            Err("ERR Write commands are not allowed from read-only scripts.")
                        } else {
                            if write {
                                execution.before_write()?;
                            }
                            let mut dbs = dbs.borrow_mut();
                            let count = dbs.len();
                            let db = &mut dbs[selected.get()];
                            let previous_no_touch = db.no_touch;
                            db.no_touch = call.no_touch;
                            let before = db.feed_position();
                            let excluded = if propagation.get() & 1 == 0 {
                                db.journal_keys.take()
                            } else {
                                None
                            };
                            let excluded_replica = if propagation.get() & 2 == 0 {
                                db.replica_keys.take()
                            } else {
                                None
                            };
                            let started = Instant::now();
                            let reply = match op {
                                Op::Ping => Ok(args
                                    .first()
                                    .cloned()
                                    .map(Reply::Bulk)
                                    .unwrap_or(Reply::Simple("PONG"))),
                                Op::Echo => Ok(Reply::Bulk(args[0].clone())),
                                Op::Wait => {
                                    match (
                                        super::db::integer(&args[0]),
                                        super::db::integer(&args[1]),
                                    ) {
                                        (Err(e), _) | (_, Err(e)) => Err(e),
                                        (Ok(n), _) if n < 0 => Err("ERR negative replica count"),
                                        (_, Ok(ms)) if ms < 0 => Err("ERR negative timeout"),
                                        _ => Ok(Reply::Int(if changed.get() {
                                            0
                                        } else {
                                            call.acknowledgements.replicas
                                        })),
                                    }
                                }
                                Op::Waitaof => match super::Engine::wait_args(&args) {
                                    Err(e) => Err(e),
                                    Ok((true, _, _)) if !call.acknowledgements.journal => {
                                        Err("ERR WAITAOF requires an enabled local journal")
                                    }
                                    Ok(_) => Ok(Reply::Array(vec![
                                        Reply::Int(i64::from(
                                            !changed.get() && call.acknowledgements.local,
                                        )),
                                        Reply::Int(if changed.get() {
                                            0
                                        } else {
                                            call.acknowledgements.durable
                                        }),
                                    ])),
                                },
                                Op::Select => match super::db::integer(&args[0]) {
                                    Ok(index) if (0..count as i64).contains(&index) => {
                                        selected.set(index as usize);
                                        Ok(Reply::ok())
                                    }
                                    _ => Err("ERR DB index is out of range"),
                                },
                                Op::Time => Ok(Reply::Array(vec![
                                    Reply::Bulk((call.now / 1000).to_string().into()),
                                    Reply::Bulk(((call.now % 1000) * 1000).to_string().into()),
                                ])),
                                Op::Publish | Op::Spublish => call.hub.map(|h| Reply::Int(h.publish(&args[0], &args[1], op == Op::Spublish))).ok_or("ERR publishing is unavailable inside a rollback transaction or distributed script"),
                                _ => db.run(op, &args, call.now),
                            };
                            let failed = reply.as_ref().map_or(true, |v| v.error_message().is_some());
                            admin.borrow_mut().finish_script_call(op,&args,started,failed,call.now,addr);
                            db.no_touch = previous_no_touch;
                            changed.set(changed.get() || before != db.feed_position());
                            if excluded.is_some() {
                                db.journal_keys = excluded;
                            }
                            if propagation.get() & 2 == 0 && db.feed_position() != before {
                                db.private_floor = db.feed_position();
                            }
                            if excluded_replica.is_some() {
                                db.replica_keys = excluded_replica;
                            }
                            reply
                        };
                        match result {
                            Ok(reply) => to_lua(lua, reply, resp3.get()),
                            Err(e) if raise => Err(mlua::Error::runtime(e)),
                            Err(e) => to_lua(lua, Reply::error(e), resp3.get()),
                        }
                    })?,
                )?;
            }
            if function {
                for method in ["call", "pcall", "setresp", "set_repl"] {
                    let handler = api.raw_get::<Function>(method)?;
                    self.lua.set_named_registry_value(method, handler)?;
                    api.raw_set(
                        method,
                        self.lua.create_function(move |lua, args: MultiValue| {
                            lua.named_registry_value::<Function>(method)?
                                .call::<MultiValue>(args)
                        })?,
                    )?;
                }
            }
            self.globals.raw_set("redis", self.readonly(api, false)?)?;
            let value = if function {
                callback.call((keys, args))?
            } else {
                callback.call(())?
            };
            from_lua(value, 0, &mut (16 * 1024 * 1024), resp3.get())
        });
        let result = reply.and_then(|value| {
            Deadline::current(&self.lua)?.check()?;
            Ok(value)
        });
        execution.finish()?;
        result
    }
}

fn command_args(mut values: MultiValue) -> Result<(Op, Vec<Bytes>), &'static str> {
    let Some(Value::String(cmd)) = values.pop_front() else {
        return Err("ERR Please specify at least one argument for this redis lib call");
    };
    let op = Op::parse(&cmd.as_bytes());
    let args = values
        .into_iter()
        .map(|v| match v {
            Value::String(s) => Ok(Bytes::copy_from_slice(&s.as_bytes())),
            Value::Integer(i) => Ok(i.to_string().into()),
            Value::Number(n) => Ok(n.to_string().into()),
            _ => Err("ERR Lua redis lib command arguments must be strings or integers"),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if op == Op::Unknown {
        return Err("ERR Unknown Redis command called from script");
    }
    if !super::arity(op, args.len()) {
        return Err("ERR Wrong number of args calling Redis command from script");
    }
    Ok((op, args))
}

fn string_table(lua: &Lua, values: &[Bytes]) -> mlua::Result<Table> {
    let t = lua.create_table_with_capacity(values.len(), 0)?;
    for (i, b) in values.iter().enumerate() {
        t.raw_set(i + 1, lua.create_string(b)?)?;
    }
    Ok(t)
}

pub(super) fn eval_body(source: &[u8]) -> mlua::Result<(&[u8], Option<bool>)> {
    if !source.starts_with(b"#!") {
        return Ok((source, None));
    }
    let end = source
        .iter()
        .position(|b| *b == b'\n')
        .ok_or_else(|| mlua::Error::runtime("invalid script shebang"))?;
    let header = std::str::from_utf8(&source[..end]).map_err(mlua::Error::external)?;
    let mut words = header.split_ascii_whitespace();
    if !words
        .next()
        .is_some_and(|engine| engine.eq_ignore_ascii_case("#!lua"))
    {
        return Err(mlua::Error::runtime("unknown script engine"));
    }
    let mut readonly = false;
    for word in words {
        let flags = word
            .strip_prefix("flags=")
            .ok_or_else(|| mlua::Error::runtime("invalid script shebang option"))?;
        for flag in flags.split(',').filter(|s| !s.is_empty()) {
            validate_flag(flag)?;
            readonly |= flag == "no-writes";
        }
    }
    Ok((&source[end..], Some(readonly)))
}

pub(super) fn validate_flag(s: &str) -> mlua::Result<()> {
    if matches!(
        s,
        "no-writes" | "allow-oom" | "allow-stale" | "allow-cross-slot-keys" | "no-cluster"
    ) {
        Ok(())
    } else {
        Err(mlua::Error::runtime(format!("Unknown flag {s}")))
    }
}

pub(super) fn validate(source: &Bytes) -> mlua::Result<()> {
    Vm::new()?.compile(eval_body(source)?.0).map(drop)
}

pub(super) fn run(mut call: Call<'_>, source: &[u8]) -> mlua::Result<Reply> {
    let (code, flag) = eval_body(source)?;
    if flag == Some(false) && call.readonly {
        return Err(mlua::Error::runtime(
            "Can not execute a script with write flag using *_ro command.",
        ));
    }
    call.readonly |= flag == Some(true);
    let vm = Vm::new()?;
    let callback = vm.compile(code)?;
    vm.invoke(call, &callback)
}
fn to_lua(lua: &Lua, r: Reply, resp3: bool) -> mlua::Result<Value> {
    Ok(match r {
        Reply::Attributed(_, value) | Reply::Streamed(value) => return to_lua(lua, *value, resp3),
        Reply::BlobError(bytes) => {
            let t = lua.create_table()?;
            t.set("err", lua.create_string(bytes)?)?;
            Value::Table(t)
        }
        Reply::Chunked(chunks) => {
            let mut bytes = Vec::new();
            for chunk in chunks {
                bytes.extend_from_slice(&chunk);
            }
            Value::String(lua.create_string(bytes)?)
        }
        Reply::Protocol(two, three) => {
            return to_lua(lua, if resp3 { *three } else { *two }, resp3);
        }
        Reply::Null | Reply::NullArray => {
            if resp3 {
                Value::Nil
            } else {
                Value::Boolean(false)
            }
        }
        Reply::Bool(b) => Value::Boolean(b),
        Reply::Double(d) if resp3 => {
            let t = lua.create_table()?;
            t.set("double", d)?;
            Value::Table(t)
        }
        Reply::Double(d) => Value::String(lua.create_string(super::wire::double_text(d))?),
        Reply::BigNumber(s) if resp3 => {
            let table = lua.create_table()?;
            table.raw_set("big_number", lua.create_string(s)?)?;
            Value::Table(table)
        }
        Reply::Verbatim(tag, s) if resp3 => {
            let table = lua.create_table()?;
            let body = lua.create_table()?;
            body.raw_set("format", lua.create_string(tag)?)?;
            body.raw_set("string", lua.create_string(s)?)?;
            table.raw_set("verbatim_string", body)?;
            Value::Table(table)
        }
        Reply::BigNumber(s) | Reply::Verbatim(_, s) => Value::String(lua.create_string(s)?),
        Reply::Simple(s) => {
            let t = lua.create_table()?;
            t.set("ok", s)?;
            Value::Table(t)
        }
        Reply::Status(s) => {
            let t = lua.create_table()?;
            t.set("ok", s)?;
            Value::Table(t)
        }
        Reply::Error(s) => {
            let t = lua.create_table()?;
            t.set("err", s)?;
            Value::Table(t)
        }
        Reply::Int(n) => Value::Integer(n as _),
        Reply::Scored(items) => {
            let t = lua.create_table()?;
            for (i, (member, score)) in items.into_iter().enumerate() {
                if resp3 {
                    let pair = lua.create_table()?;
                    pair.raw_set(1, lua.create_string(member)?)?;
                    pair.raw_set(2, to_lua(lua, Reply::Double(score), true)?)?;
                    t.raw_set(i + 1, pair)?;
                    continue;
                }
                t.raw_set(2 * i + 1, lua.create_string(member)?)?;
                t.raw_set(
                    2 * i + 2,
                    lua.create_string(super::wire::double_text(score))?,
                )?;
            }
            Value::Table(t)
        }
        Reply::Bulk(b) => Value::String(lua.create_string(b)?),
        Reply::Set(a) if resp3 => {
            let set = lua.create_table()?;
            for item in a {
                set.raw_set(to_lua(lua, item, true)?, true)?;
            }
            let t = lua.create_table()?;
            t.set("set", set)?;
            Value::Table(t)
        }
        Reply::Map(pairs) | Reply::Streams(pairs) if resp3 => {
            let map = lua.create_table()?;
            for (k, v) in pairs {
                map.raw_set(to_lua(lua, k, true)?, to_lua(lua, v, true)?)?;
            }
            let t = lua.create_table()?;
            t.set("map", map)?;
            Value::Table(t)
        }
        Reply::Array(a) | Reply::Set(a) | Reply::Push(a) => {
            let t = lua.create_table()?;
            for (i, v) in a.into_iter().enumerate() {
                t.raw_set(i + 1, to_lua(lua, v, resp3)?)?;
            }
            Value::Table(t)
        }
        Reply::Map(m) => {
            let t = lua.create_table()?;
            for (i, (k, v)) in m.into_iter().enumerate() {
                t.raw_set(2 * i + 1, to_lua(lua, k, resp3)?)?;
                t.raw_set(2 * i + 2, to_lua(lua, v, resp3)?)?;
            }
            Value::Table(t)
        }
        Reply::Streams(items) => {
            let t = lua.create_table()?;
            for (i, (key, entries)) in items.into_iter().enumerate() {
                t.raw_set(i + 1, to_lua(lua, Reply::Array(vec![key, entries]), resp3)?)?;
            }
            Value::Table(t)
        }
    })
}
fn consume_bytes(budget: &mut usize, n: usize) -> mlua::Result<()> {
    *budget = budget
        .checked_sub(n)
        .ok_or_else(|| mlua::Error::runtime("script result too large"))?;
    Ok(())
}
fn from_lua(v: Value, depth: usize, budget: &mut usize, resp3: bool) -> mlua::Result<Reply> {
    if depth > 32 || *budget == 0 {
        return Err(mlua::Error::runtime("script result too large"));
    }
    consume_bytes(budget, 32)?;
    Ok(match v {
        Value::Boolean(b) if resp3 => Reply::Bool(b),
        Value::Nil | Value::Boolean(false) => Reply::Null,
        Value::Boolean(true) => Reply::Int(1),
        Value::Integer(n) => Reply::Int(n as _),
        Value::Number(n) => Reply::Int(n as i64),
        Value::String(s) => {
            consume_bytes(budget, s.as_bytes().len())?;
            Reply::Bulk(Bytes::copy_from_slice(&s.as_bytes()))
        }
        Value::Table(t) => {
            if let Some(err) = t.raw_get::<Option<mlua::String>>("err")? {
                consume_bytes(budget, err.as_bytes().len())?;
                return Ok(Reply::Error(err.to_string_lossy()));
            }
            if let Some(ok) = t.raw_get::<Option<mlua::String>>("ok")? {
                consume_bytes(budget, ok.as_bytes().len())?;
                return Ok(Reply::Status(ok.to_string_lossy()));
            }
            if let Some(map) = t.raw_get::<Option<Table>>("map")? {
                let mut pairs = Vec::new();
                for row in map.pairs::<Value, Value>() {
                    let (k, v) = row?;
                    pairs.push((
                        from_lua(k, depth + 1, budget, resp3)?,
                        from_lua(v, depth + 1, budget, resp3)?,
                    ));
                }
                return Ok(Reply::Map(pairs));
            }
            if let Some(set) = t.raw_get::<Option<Table>>("set")? {
                let mut items = Vec::new();
                for row in set.pairs::<Value, Value>() {
                    items.push(from_lua(row?.0, depth + 1, budget, resp3)?);
                }
                return Ok(Reply::Set(items));
            }
            if let Some(d) = t.raw_get::<Option<f64>>("double")? {
                return Ok(Reply::Double(d));
            }
            if let Value::String(s) = t.raw_get("big_number")? {
                let digits = s.as_bytes();
                let magnitude = digits.strip_prefix(b"-").unwrap_or(&digits);
                if magnitude.is_empty() || !magnitude.iter().all(u8::is_ascii_digit) {
                    return Err(mlua::Error::runtime("invalid big number"));
                }
                consume_bytes(budget, digits.len())?;
                return Ok(Reply::BigNumber(Bytes::copy_from_slice(&digits)));
            }
            if let Value::Table(body) = t.raw_get("verbatim_string")? {
                let format = body.raw_get::<mlua::String>("format")?;
                let tag = format.as_bytes();
                if tag.len() != 3 || !tag.iter().all(u8::is_ascii_graphic) {
                    return Err(mlua::Error::runtime("invalid verbatim string format"));
                }
                let value = body.raw_get::<mlua::String>("string")?;
                let value = value.as_bytes();
                consume_bytes(budget, value.len())?;
                return Ok(Reply::Verbatim(
                    [tag[0], tag[1], tag[2]],
                    Bytes::copy_from_slice(&value),
                ));
            }
            let mut items = Vec::new();
            for i in 1usize.. {
                let v = t.raw_get(i)?;
                if matches!(v, Value::Nil) {
                    break;
                }
                items.push(from_lua(v, depth + 1, budget, resp3)?);
            }
            Reply::Array(items)
        }
        _ => Reply::Null,
    })
}
