mod docs;
mod keys;

use super::{
    acl, bounds,
    db::{eq, glob},
    extensions::{Access, Extensions},
    memory::redis_allocates,
    wire::{Op, Reply},
};
use bytes::Bytes;

#[derive(Clone, Copy)]
enum Source {
    Builtin(Op),
    Extension(Access, usize),
}

struct Command {
    name: String,
    source: Source,
}

fn arity(op: Op, sub: Option<&str>) -> i64 {
    let Some(sub) = sub else {
        let (min, max) = bounds(op);
        let count = min as i64 + 1;
        return if min == max { count } else { -count };
    };
    match (op, sub) {
        (_, "help") => 2,
        (Op::Acl, "cat" | "genpass" | "log") => -2,
        (Op::Acl, "setuser" | "deluser") => -3,
        (Op::Acl, "dryrun") => -4,
        (Op::Acl, "getuser") => 3,
        (Op::Client, "setinfo") => 4,
        (Op::Client, "list") => -2,
        (Op::Client, "kill" | "tracking" | "pause" | "unblock") => -3,
        (Op::Client, "reply" | "caching" | "setname" | "no-evict" | "no-touch") => 3,
        (Op::Config, "get") => -3,
        (Op::Config, "set") => -4,
        (Op::Command, "list" | "info" | "docs") => -2,
        (Op::Command, "getkeys" | "getkeysandflags") => -3,
        (Op::Memory, "usage") => -3,
        (Op::Module, "load" | "loadex") => -3,
        (Op::Module, "unload") => 3,
        (Op::ObjectInfo, _) => 3,
        (Op::Latency, "histogram" | "reset") => -2,
        (Op::Latency, "graph" | "history") => 3,
        (Op::Cluster, "keyslot" | "countkeysinslot") => 3,
        (Op::Cluster, "getkeysinslot") => 4,
        (Op::Cluster, "setslot" | "addslotsrange" | "delslotsrange") => -4,
        (Op::Cluster, "addslots" | "delslots" | "meet") => {
            if sub == "meet" {
                -4
            } else {
                -3
            }
        }
        (
            Op::Cluster,
            "set-config-epoch"
            | "count-failure-reports"
            | "replicas"
            | "slaves"
            | "forget"
            | "replicate",
        ) => 3,
        (Op::Cluster, "reset" | "failover") => -2,
        (Op::Function, "load" | "restore" | "delete") => {
            if sub == "delete" {
                3
            } else {
                -3
            }
        }
        (Op::Function, "flush" | "list") => -2,
        (Op::Slowlog, "get") => -2,
        (Op::Pubsub, "channels" | "numsub" | "shardchannels" | "shardnumsub") => -2,
        (Op::Script, "load" | "debug") => 3,
        (Op::Script, "exists") => -3,
        (Op::Script, "flush") => -2,
        (Op::Xgroup, "create" | "setid") => -5,
        (Op::Xgroup, "createconsumer" | "delconsumer") => 5,
        (Op::Xgroup, "destroy") | (Op::Xinfo, "consumers") => 4,
        (Op::Xinfo, "stream") => -3,
        (Op::Xinfo, "groups") => 3,
        (Op::Rvwasm, "load") => -5,
        (Op::Rvcluster, "move") => 4,
        (Op::Rvtrigger, "add") => -5,
        (Op::Rvtrigger, "drop" | "retry" | "status") | (Op::Rvwasm, "delete") => 3,
        (Op::Rvcluster, "changes") => 5,
        (Op::Rvcluster, "get") => 3,
        _ => 2,
    }
}

impl Command {
    fn find(table: &Extensions, input: &[u8]) -> Option<Self> {
        if input.len() > 192 {
            return None;
        }
        let name = std::str::from_utf8(input).ok()?.to_ascii_lowercase();
        let root = name.split('|').next()?;
        let op = Op::parse(root.as_bytes());
        let source = if op == Op::Unknown {
            let (access, keys) = table.definition(input)?;
            Source::Extension(access, keys)
        } else {
            if op == Op::Rvextension
                || name.contains('|') && acl::STAT_NAMES.binary_search(&name.as_str()).is_err()
            {
                return None;
            }
            Source::Builtin(op)
        };
        Some(Self { name, source })
    }
    fn sub(&self) -> Option<&str> {
        self.name.split_once('|').map(|(_, sub)| sub)
    }
    fn categories(&self) -> Vec<&'static str> {
        match self.source {
            Source::Builtin(_) => acl::categories(&self.name).to_vec(),
            Source::Extension(access, _) => vec![
                if access == Access::Read {
                    "read"
                } else {
                    "write"
                },
                "slow",
            ],
        }
    }
    fn arity(&self) -> i64 {
        match self.source {
            Source::Builtin(op) => arity(op, self.sub()),
            Source::Extension(_, count) => -(count as i64 + 1),
        }
    }
    fn children(&self) -> impl Iterator<Item = Command> + '_ {
        let prefix = format!("{}|", self.name);
        let start = acl::STAT_NAMES.partition_point(|&name| name < prefix.as_str());
        acl::STAT_NAMES[start..]
            .iter()
            .take_while(move |name| name.starts_with(&prefix))
            .map(|&name| Self {
                name: name.into(),
                source: self.source,
            })
    }
    fn flags(&self, movable: bool, categories: &[&str]) -> Reply {
        let mut flags = Vec::new();
        if categories.contains(&"write") {
            flags.push("write");
        } else if categories.contains(&"read") {
            flags.push("readonly");
        }
        for category in ["admin", "fast", "blocking", "pubsub"] {
            if categories.contains(&category) {
                flags.push(category);
            }
        }
        match self.source {
            Source::Builtin(op) => {
                let sub = self.sub().map(|s| Bytes::copy_from_slice(s.as_bytes()));
                if super::replication::stale_control(op, sub.as_slice()) {
                    flags.push("stale");
                }
                if matches!(op, Op::EvalRo | Op::EvalshaRo | Op::FcallRo)
                    && !flags.contains(&"readonly")
                {
                    flags.push("readonly");
                }
                if matches!(
                    op,
                    Op::Eval | Op::Evalsha | Op::EvalRo | Op::EvalshaRo | Op::Fcall | Op::FcallRo
                ) {
                    flags.push("no_mandatory_keys");
                }
                if matches!(
                    op,
                    Op::Save | Op::Shutdown | Op::Replconf | Op::Sync | Op::Psync
                ) {
                    flags.push("no_multi");
                }
                if matches!(op, Op::RestoreAsking) {
                    flags.push("asking");
                }
                if matches!(op, Op::Multi | Op::Discard)
                    || matches!(
                        (op, self.sub()),
                        (Op::Script | Op::Function, Some("kill")) | (Op::Function, Some("stats"))
                    )
                {
                    flags.push("allow_busy");
                }
                if redis_allocates(op, self.sub().map(str::as_bytes)) {
                    flags.push("denyoom");
                }
                if matches!(
                    op,
                    Op::Eval
                        | Op::EvalRo
                        | Op::Evalsha
                        | Op::EvalshaRo
                        | Op::Fcall
                        | Op::FcallRo
                        | Op::Sync
                        | Op::Psync
                        | Op::Replconf
                        | Op::Replicaof
                        | Op::Failover
                        | Op::Auth
                        | Op::Hello
                        | Op::Reset
                        | Op::Quit
                        | Op::Save
                        | Op::Bgsave
                        | Op::Bgrewriteaof
                        | Op::Shutdown
                        | Op::Watch
                        | Op::Unwatch
                        | Op::Multi
                        | Op::Exec
                        | Op::Discard
                        | Op::Monitor
                        | Op::Role
                        | Op::Subscribe
                        | Op::Ssubscribe
                        | Op::Psubscribe
                        | Op::Unsubscribe
                        | Op::Sunsubscribe
                        | Op::Punsubscribe
                        | Op::Debug
                ) || matches!(op, Op::Script | Op::Function | Op::Cluster)
                    && self.sub().is_some()
                {
                    flags.push("noscript");
                }
                if matches!(op, Op::Auth | Op::Hello | Op::Quit | Op::Reset) {
                    flags.push("no_auth");
                }
            }
            Source::Extension(_, _) => flags.push("module"),
        }
        if movable {
            flags.push("movablekeys");
        }
        Reply::Set(flags.into_iter().map(Reply::Simple).collect())
    }
    fn tips(&self) -> Reply {
        let tips: &[&str] = match self.source {
            Source::Builtin(
                Op::Smembers
                | Op::Sdiff
                | Op::Sinter
                | Op::Sunion
                | Op::Hkeys
                | Op::Hvals
                | Op::Hgetall
                | Op::Keys,
            ) => &["nondeterministic_output_order"],
            Source::Builtin(
                Op::Randomkey
                | Op::Dump
                | Op::Httl
                | Op::Hpttl
                | Op::Lastsave
                | Op::Migrate
                | Op::Pttl
                | Op::Ttl
                | Op::Xadd
                | Op::Xautoclaim
                | Op::Xclaim
                | Op::Xpending
                | Op::Xtrim
                | Op::Spop
                | Op::Srandmember
                | Op::Hrandfield
                | Op::Zrandmember
                | Op::Time
                | Op::Scan
                | Op::Hscan
                | Op::Sscan
                | Op::Zscan,
            ) => &["nondeterministic_output"],
            _ => &[],
        };
        Reply::Set(tips.iter().copied().map(Reply::text).collect())
    }
    fn info(&self) -> Reply {
        let categories = self.categories();
        let (movable, first, last, step) = self.positions();
        Reply::Array(vec![
            Reply::Bulk(self.name.clone().into()),
            Reply::Int(self.arity()),
            self.flags(movable, &categories),
            Reply::Int(first),
            Reply::Int(last),
            Reply::Int(step),
            Reply::Set(
                categories
                    .iter()
                    .map(|c| Reply::Status(format!("@{c}")))
                    .collect(),
            ),
            self.tips(),
            self.specifications(),
            Reply::Array(self.children().map(|c| c.info()).collect()),
        ])
    }
}

impl Extensions {
    fn roots(&self) -> impl Iterator<Item = Command> + '_ {
        Op::ALL
            .iter()
            .filter(|op| **op != Op::Rvextension)
            .map(|op| Command {
                name: op.name().to_ascii_lowercase(),
                source: Source::Builtin(*op),
            })
            .chain(std::iter::once(Command {
                name: "slaveof".into(),
                source: Source::Builtin(Op::Replicaof),
            }))
            .chain(
                self.command_names()
                    .filter_map(|name| Command::find(self, name.as_bytes())),
            )
    }
    fn list(&self, args: &[Bytes]) -> Reply {
        let filter = match args {
            [] => None,
            [f, kind, value]
                if eq(f, b"FILTERBY")
                    && [b"ACLCAT".as_slice(), b"PATTERN", b"MODULE"]
                        .iter()
                        .any(|v| eq(kind, v)) =>
            {
                Some((kind, value.to_ascii_lowercase()))
            }
            _ => return Reply::error(super::db::SYNTAX),
        };
        let mut names = Vec::new();
        for root in self.roots() {
            for cmd in std::iter::once(Command {
                name: root.name.clone(),
                source: root.source,
            })
            .chain(root.children())
            {
                if let Some((kind, value)) = &filter {
                    let matches = if eq(kind, b"PATTERN") {
                        glob(value, cmd.name.as_bytes())
                    } else if eq(kind, b"ACLCAT") {
                        cmd.categories().iter().any(|c| c.as_bytes() == value)
                    } else {
                        matches!(cmd.source, Source::Extension(_, _))
                            && cmd
                                .name
                                .split_once('.')
                                .is_some_and(|(module, _)| module.as_bytes() == value)
                    };
                    if !matches {
                        continue;
                    }
                }
                names.push(Reply::Bulk(cmd.name.clone().into()));
            }
        }
        Reply::Array(names)
    }
    pub(super) fn describe(&self, args: &[Bytes]) -> Reply {
        let Some((sub, args)) = args.split_first() else {
            return Reply::Array(self.roots().map(|cmd| cmd.info()).collect());
        };
        if eq(sub, b"COUNT") && args.is_empty() {
            return Reply::Int(self.roots().count() as i64);
        }
        if eq(sub, b"LIST") {
            return self.list(args);
        }
        if eq(sub, b"INFO") {
            return Reply::Array(if args.is_empty() {
                self.roots().map(|cmd| cmd.info()).collect()
            } else {
                args.iter()
                    .map(|arg| Command::find(self, arg).map_or(Reply::Null, |cmd| cmd.info()))
                    .collect()
            });
        }
        if eq(sub, b"DOCS") {
            let document = |cmd: Command| {
                let doc = cmd.docs();
                (Reply::Bulk(cmd.name.into()), doc)
            };
            return Reply::Map(if args.is_empty() {
                self.roots().map(document).collect()
            } else {
                args.iter()
                    .filter_map(|arg| Command::find(self, arg))
                    .map(document)
                    .collect()
            });
        }
        if eq(sub, b"GETKEYS") || eq(sub, b"GETKEYSANDFLAGS") {
            return self.keys(args, eq(sub, b"GETKEYSANDFLAGS"));
        }
        Reply::error("ERR unknown subcommand or wrong number of arguments for COMMAND")
    }
}
