use super::{Command, Source};
use crate::server::wire::Reply;

struct Arg {
    name: String,
    kind: &'static str,
    token: Option<&'static str>,
    optional: bool,
    multiple: bool,
    each_token: bool,
    key_index: Option<usize>,
    children: Vec<Arg>,
}

impl Arg {
    fn new(name: impl Into<String>, kind: &'static str) -> Self {
        Self {
            name: name.into(),
            kind,
            token: None,
            optional: false,
            multiple: false,
            each_token: false,
            key_index: None,
            children: vec![],
        }
    }
    fn optional(mut self) -> Self {
        self.optional = true;
        self
    }
    fn multiple(mut self) -> Self {
        self.multiple = true;
        self
    }
    fn token(mut self, token: &'static str) -> Self {
        self.token = Some(token);
        self
    }
    fn reply(self) -> Reply {
        let mut fields = vec![
            (Reply::text("name"), Reply::Bulk(self.name.into())),
            (Reply::text("type"), Reply::text(self.kind)),
        ];
        if let Some(token) = self.token {
            fields.push((Reply::text("token"), Reply::text(token)));
        }
        if let Some(i) = self.key_index {
            fields.push((Reply::text("key_spec_index"), Reply::Int(i as i64)));
        }
        let flags = [
            (self.optional, "optional"),
            (self.multiple, "multiple"),
            (self.each_token, "multiple_token"),
        ]
        .into_iter()
        .filter_map(|(on, name)| on.then_some(Reply::Simple(name)))
        .collect::<Vec<_>>();
        if !flags.is_empty() {
            fields.push((Reply::text("flags"), Reply::Set(flags)));
        }
        if !self.children.is_empty() {
            fields.push((
                Reply::text("arguments"),
                Reply::Array(self.children.into_iter().map(Arg::reply).collect()),
            ));
        }
        Reply::Map(fields)
    }
}

fn key(name: &str, i: usize) -> Arg {
    let mut a = Arg::new(name, "key");
    a.key_index = Some(i);
    a
}
fn word(name: &str) -> Arg {
    Arg::new(name, "string")
}
fn integer(name: &str) -> Arg {
    Arg::new(name, "integer")
}
fn number(name: &str) -> Arg {
    Arg::new(name, "double")
}
fn token(name: &'static str) -> Arg {
    Arg::new(name.to_ascii_lowercase(), "pure-token").token(name)
}
fn compound(name: &str, kind: &'static str, children: Vec<Arg>) -> Arg {
    let mut a = Arg::new(name, kind);
    a.children = children;
    a
}
fn block(name: &str, children: Vec<Arg>) -> Arg {
    compound(name, "block", children)
}
fn choices(name: &str, terms: &[&'static str]) -> Arg {
    compound(name, "oneof", terms.iter().map(|t| token(t)).collect())
}

impl Command {
    fn group(&self) -> &'static str {
        for group in self.categories() {
            match group {
                "sortedset" => return "sorted-set",
                "hyperloglog" | "stream" | "set" | "hash" | "bitmap" | "string" | "list"
                | "geo" | "connection" | "pubsub" | "scripting" | "transaction" => return group,
                _ => {}
            }
        }
        if matches!(self.source, Source::Extension(_, _)) {
            return "module";
        }
        match self.name.split('|').next().unwrap_or_default() {
            "cluster" | "rvcluster" | "asking" | "readonly" | "readwrite" => "cluster",
            "command" | "acl" | "config" | "debug" | "info" | "memory" | "module" | "latency"
            | "slowlog" | "function" | "replicaof" | "slaveof" | "sync" | "psync" | "replconf" => {
                "server"
            }
            "client" | "auth" | "hello" | "quit" | "reset" => "connection",
            _ => "generic",
        }
    }
    fn arguments(&self) -> Vec<Arg> {
        let k = || key("key", 0);
        match self.name.as_str() {
            "get" | "getdel" | "strlen" | "incr" | "decr" | "scard" | "smembers" | "hlen"
            | "hgetall" | "hkeys" | "hvals" | "ttl" | "pttl" | "type" | "persist" | "zcard"
            | "xlen" | "llen" | "dump" => vec![k()],
            "decrby" => vec![k(), integer("decrement")],
            "incrby" => vec![k(), integer("increment")],
            "incrbyfloat" => vec![k(), number("increment")],
            "echo" => vec![word("message")],
            "ping" => vec![word("message").optional()],
            "setnx" | "append" | "getset" => vec![k(), word("value")],
            "set" => vec![
                k(),
                word("value"),
                choices("condition", &["NX", "XX"]).optional(),
                token("GET").optional(),
                compound(
                    "expiration",
                    "oneof",
                    vec![
                        integer("seconds").token("EX"),
                        integer("milliseconds").token("PX"),
                        integer("unix-time-seconds").token("EXAT"),
                        integer("unix-time-milliseconds").token("PXAT"),
                        token("KEEPTTL"),
                    ],
                )
                .optional(),
            ],
            "setex" | "psetex" => vec![
                k(),
                integer(if self.name == "setex" {
                    "seconds"
                } else {
                    "milliseconds"
                }),
                word("value"),
            ],
            "mget" | "del" | "unlink" | "touch" | "exists" | "watch" | "sinter" | "sunion"
            | "sdiff" => vec![k().multiple()],
            "mset" | "msetnx" => vec![block("pair", vec![k(), word("value")]).multiple()],
            "lpop" | "rpop" | "spop" | "srandmember" => vec![k(), integer("count").optional()],
            "lpush" | "rpush" | "lpushx" | "rpushx" => vec![k(), word("element").multiple()],
            "sadd" | "srem" | "smismember" | "zrem" => vec![k(), word("member").multiple()],
            "sismember" | "zscore" => vec![k(), word("member")],
            "hget" | "hexists" | "hstrlen" => vec![k(), word("field")],
            "hmget" | "hdel" => vec![k(), word("field").multiple()],
            "hset" | "hmset" => vec![
                k(),
                block("pair", vec![word("field"), word("value")]).multiple(),
            ],
            "setbit" => vec![k(), integer("offset"), integer("value")],
            "getbit" => vec![k(), integer("offset")],
            "lrange" | "ltrim" | "getrange" | "substr" => {
                vec![k(), integer("start"), integer("end")]
            }
            "lindex" => vec![k(), integer("index")],
            "rename" | "renamenx" => vec![k(), key("newkey", 1)],
            "config|set" => {
                vec![block("setting", vec![word("parameter"), word("value")]).multiple()]
            }
            "config|get" => vec![word("parameter").multiple()],
            "command|info" | "command|docs" => vec![word("command-name").optional().multiple()],
            "command|getkeys" | "command|getkeysandflags" => {
                vec![word("command"), word("argument").optional().multiple()]
            }
            "xrange" | "xrevrange" => vec![
                k(),
                word("start"),
                word("end"),
                integer("count").token("COUNT").optional(),
            ],
            "zrandmember" | "hrandfield" => vec![
                k(),
                block(
                    "selection",
                    vec![
                        integer("count"),
                        token(if self.name == "zrandmember" {
                            "WITHSCORES"
                        } else {
                            "WITHVALUES"
                        })
                        .optional(),
                    ],
                )
                .optional(),
            ],
            "scan" | "hscan" | "sscan" | "zscan" => {
                let mut args = vec![];
                if self.name != "scan" {
                    args.push(k());
                }
                args.extend([
                    integer("cursor"),
                    Arg::new("pattern", "pattern").token("MATCH").optional(),
                    integer("count").token("COUNT").optional(),
                ]);
                if self.name == "scan" {
                    args.push(word("type").token("TYPE").optional());
                }
                if self.name == "hscan" {
                    args.push(token("NOVALUES").optional());
                }
                args
            }
            "blmove" | "lmove" => {
                let mut args = vec![
                    key("source", 0),
                    key("destination", 1),
                    choices("from", &["LEFT", "RIGHT"]),
                    choices("to", &["LEFT", "RIGHT"]),
                ];
                if self.name == "blmove" {
                    args.push(number("timeout"));
                }
                args
            }
            "zrange" | "zrangestore" => {
                let mut args = if self.name == "zrangestore" {
                    vec![key("destination", 0), key("source", 1)]
                } else {
                    vec![k()]
                };
                args.extend([
                    word("min"),
                    word("max"),
                    choices("order", &["BYSCORE", "BYLEX"]).optional(),
                    token("REV").optional(),
                    block("limit", vec![integer("offset"), integer("count")])
                        .token("LIMIT")
                        .optional(),
                ]);
                if self.name == "zrange" {
                    args.push(token("WITHSCORES").optional());
                }
                args
            }
            "zadd" => vec![
                k(),
                choices("condition", &["NX", "XX"]).optional(),
                choices("comparison", &["GT", "LT"]).optional(),
                token("CH").optional(),
                token("INCR").optional(),
                block("entry", vec![number("score"), word("member")]).multiple(),
            ],
            "bitfield_ro" => {
                let mut group = block("get", vec![word("encoding"), integer("offset")])
                    .token("GET")
                    .optional()
                    .multiple();
                group.each_token = true;
                vec![k(), group]
            }
            "georadius" | "georadius_ro" | "georadiusbymember" | "georadiusbymember_ro" => {
                let mut args = vec![k()];
                if self.name.contains("bymember") {
                    args.push(word("member"));
                } else {
                    args.extend([number("longitude"), number("latitude")]);
                }
                args.extend([
                    number("radius"),
                    units(),
                    token("WITHCOORD").optional(),
                    token("WITHDIST").optional(),
                    token("WITHHASH").optional(),
                    geo_count(),
                    choices("sort", &["ASC", "DESC"]).optional(),
                ]);
                if !self.name.ends_with("_ro") {
                    args.push(
                        compound(
                            "destination",
                            "oneof",
                            vec![
                                key("key", 1).token("STORE"),
                                key("key", 2).token("STOREDIST"),
                            ],
                        )
                        .optional(),
                    );
                }
                args
            }
            "geosearch" => vec![
                k(),
                compound(
                    "origin",
                    "oneof",
                    vec![
                        word("member").token("FROMMEMBER"),
                        block("lonlat", vec![number("longitude"), number("latitude")])
                            .token("FROMLONLAT"),
                    ],
                ),
                compound(
                    "bounds",
                    "oneof",
                    vec![
                        block("radius", vec![number("radius"), units()]).token("BYRADIUS"),
                        block("box", vec![number("width"), number("height"), units()])
                            .token("BYBOX"),
                    ],
                ),
                choices("sort", &["ASC", "DESC"]).optional(),
                geo_count(),
                token("WITHCOORD").optional(),
                token("WITHDIST").optional(),
                token("WITHHASH").optional(),
            ],
            "migrate" => vec![
                word("host"),
                integer("port"),
                compound("source", "oneof", vec![key("key", 0), token("")]),
                integer("destination-db"),
                integer("timeout"),
                token("COPY").optional(),
                token("REPLACE").optional(),
                compound(
                    "credentials",
                    "oneof",
                    vec![
                        word("password").token("AUTH"),
                        block("user-password", vec![word("username"), word("password")])
                            .token("AUTH2"),
                    ],
                )
                .optional(),
                block("keys", vec![key("key", 1).multiple()])
                    .token("KEYS")
                    .optional(),
            ],
            _ => self.positional(),
        }
    }

    fn positional(&self) -> Vec<Arg> {
        let words = if self.sub().is_some() { 2 } else { 1 };
        let arity = self.arity();
        let required = arity.unsigned_abs().saturating_sub(words) as usize;
        let (movable, first, last, step) = self.positions();
        let mut args = Vec::new();
        for i in 0..required {
            let n = i as i64 + words as i64;
            if !movable
                && first > 0
                && n >= first
                && (last < 0 || n <= last)
                && step > 0
                && (n - first) % step == 0
            {
                args.push(Arg::new("key", "key"));
            } else {
                args.push(word(&format!("arg{}", i + 1)));
            }
        }
        if arity < 0 {
            args.push(word("argument").optional().multiple());
        }
        args
    }
    pub(super) fn docs(&self) -> Reply {
        let mut fields = vec![(Reply::text("group"), Reply::text(self.group()))];
        let summary = match self.name.as_str() {
            "get" => "Read the value stored at a string key.",
            "set" => "Write a string, with optional existence and expiry conditions.",
            "command" => {
                "Inspect the commands, arguments and key positions served by this endpoint."
            }
            "command|docs" => "Return command documentation and argument descriptions.",
            "command|info" => "Return command flags, arity, key specifications and subcommands.",
            "command|list" => "List the command names that match the requested filter.",
            "command|getkeys" => "Extract the keys referenced by a command invocation.",
            "command|getkeysandflags" => {
                "Extract the keys and their access modes from a command invocation."
            }
            "slaveof" => "Change the replication upstream using the REPLICAOF permission.",
            _ => "",
        };
        if !summary.is_empty() {
            fields.push((Reply::text("summary"), Reply::text(summary)));
        }
        if self.name == "slaveof" {
            fields.push((
                Reply::text("doc_flags"),
                Reply::Set(vec![Reply::Simple("deprecated")]),
            ));
            fields.push((Reply::text("replaced_by"), Reply::text("REPLICAOF")));
        }
        let args = self.arguments();
        if !args.is_empty() {
            fields.push((
                Reply::text("arguments"),
                Reply::Array(args.into_iter().map(Arg::reply).collect()),
            ));
        }
        let children = self
            .children()
            .map(|cmd| {
                let doc = cmd.docs();
                (Reply::Bulk(cmd.name.into()), doc)
            })
            .collect::<Vec<_>>();
        if !children.is_empty() {
            fields.push((Reply::text("subcommands"), Reply::Map(children)));
        }
        Reply::Map(fields)
    }
}

fn units() -> Arg {
    choices("unit", &["M", "KM", "FT", "MI"])
}
fn geo_count() -> Arg {
    block("count", vec![integer("count"), token("ANY").optional()])
        .token("COUNT")
        .optional()
}
