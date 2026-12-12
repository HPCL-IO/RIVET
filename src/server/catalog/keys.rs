use super::{Command, Extensions, Source, acl};
use crate::server::{
    acl::keys::{Access, Begin, Find},
    db::eq,
    extensions,
    wire::{Op, Reply},
};
use bytes::Bytes;

type Spec = (Begin, Find, Access);

fn map(fields: impl IntoIterator<Item = (&'static str, Reply)>) -> Reply {
    Reply::Map(
        fields
            .into_iter()
            .map(|(key, value)| (Reply::text(key), value))
            .collect(),
    )
}

fn descriptor(kind: &'static str, data: Reply) -> Reply {
    map([("type", Reply::text(kind)), ("spec", data)])
}

fn item((begin, find, _): Spec, flags: &[&'static str]) -> Reply {
    let begin = match begin {
        Begin::Index(n) => descriptor("index", map([("index", Reply::Int(n as i64))])),
        Begin::Keyword(word, at) => descriptor(
            "keyword",
            map([
                ("keyword", Reply::Bulk(Bytes::from_static(word))),
                ("startfrom", Reply::Int(at as i64)),
            ]),
        ),
    };
    let find = match find {
        Find::Range(last, step, limit) => descriptor(
            "range",
            map([
                ("lastkey", Reply::Int(last as i64)),
                ("keystep", Reply::Int(step as i64)),
                ("limit", Reply::Int(limit as i64)),
            ]),
        ),
        Find::Count(count, first, step) => descriptor(
            "keynum",
            map([
                ("keynumidx", Reply::Int(count as i64)),
                ("firstkey", Reply::Int(first as i64)),
                ("keystep", Reply::Int(step as i64)),
            ]),
        ),
    };
    map([
        (
            "flags",
            Reply::Set(flags.iter().copied().map(Reply::Simple).collect()),
        ),
        ("begin_search", begin),
        ("find_keys", find),
    ])
}

fn regular(access: Access) -> &'static [&'static str] {
    match access {
        Access::Read => &["RO", "access"],
        Access::Write => &["OW", "update"],
        Access::Both => &["RW", "access", "update"],
    }
}

impl Command {
    pub(super) fn positions(&self) -> (bool, i64, i64, i64) {
        match self.source {
            Source::Builtin(op) => match op {
                Op::Bitop => (false, 2, -1, 1),
                Op::Sdiffstore | Op::Sinterstore | Op::Sunionstore | Op::Pfmerge => {
                    (false, 1, -1, 1)
                }
                Op::Georadius
                | Op::Georadiusbymember
                | Op::Zunionstore
                | Op::Zdiffstore
                | Op::Zinterstore => (true, 1, 1, 1),
                Op::Spublish => (false, 1, 1, 1),
                Op::Ssubscribe | Op::Sunsubscribe => (false, 1, -1, 1),
                _ => {
                    let (m, f, l, s, _) = acl::keys::legacy(op, &self.name);
                    (m, f, l, s)
                }
            },
            Source::Extension(_, 0) => (false, 0, 0, 0),
            Source::Extension(_, n) => (false, 1, n as i64, 1),
        }
    }
    pub(super) fn specifications(&self) -> Reply {
        let specs = match self.source {
            Source::Extension(_, 0) => vec![],
            Source::Extension(access, n) => {
                let a = if access == extensions::Access::Read {
                    Access::Read
                } else {
                    Access::Both
                };
                vec![item(
                    (Begin::Index(1), Find::Range(n as isize - 1, 1, 0), a),
                    regular(a),
                )]
            }
            Source::Builtin(Op::Migrate) => vec![
                item(
                    (Begin::Index(3), Find::Range(0, 1, 0), Access::Both),
                    &["RW", "access", "delete"],
                ),
                item(
                    (
                        Begin::Keyword(b"KEYS", 6),
                        Find::Range(-1, 1, 0),
                        Access::Both,
                    ),
                    &["RW", "access", "delete", "incomplete"],
                ),
            ],
            Source::Builtin(op @ (Op::Spublish | Op::Ssubscribe | Op::Sunsubscribe)) => vec![item(
                (
                    Begin::Index(1),
                    Find::Range(if op == Op::Spublish { 0 } else { -1 }, 1, 0),
                    Access::Read,
                ),
                &["not_key"],
            )],
            Source::Builtin(op) => {
                let explicit = acl::key_flags::spec_flags(&self.name);
                let mut result = acl::metadata::specs(&self.name)
                    .iter()
                    .enumerate()
                    .map(|(i, &spec)| {
                        let flags = match op {
                            Op::Set => &["RW", "access", "update", "variable_flags"][..],
                            Op::Bitfield => &["RW", "access", "update", "variable_flags"][..],
                            _ => explicit.get(i).copied().unwrap_or_else(|| regular(spec.2)),
                        };
                        item(spec, flags)
                    })
                    .collect::<Vec<_>>();
                if matches!(op, Op::Sort | Op::SortRo) {
                    let unknown = || descriptor("unknown", map([]));
                    result.push(map([
                        (
                            "flags",
                            Reply::Set(vec![Reply::Simple("RO"), Reply::Simple("access")]),
                        ),
                        ("begin_search", unknown()),
                        ("find_keys", unknown()),
                    ]));
                    if op == Op::Sort {
                        result.push(map([
                            (
                                "flags",
                                Reply::Set(vec![Reply::Simple("OW"), Reply::Simple("update")]),
                            ),
                            ("begin_search", unknown()),
                            ("find_keys", unknown()),
                        ]));
                    }
                }
                result
            }
        };
        Reply::Array(specs)
    }
}

fn migrate_keys(args: &[Bytes]) -> Option<Vec<(&Bytes, Access)>> {
    let [_, _, key, _, _, rest @ ..] = args else {
        return None;
    };
    let mut i = 0;
    while let Some(option) = rest.get(i) {
        if eq(option, b"KEYS") && key.is_empty() {
            return Some(rest[i + 1..].iter().map(|k| (k, Access::Both)).collect());
        }
        i += if eq(option, b"AUTH2") {
            3
        } else if eq(option, b"AUTH") {
            2
        } else {
            1
        };
    }
    Some(vec![(key, Access::Both)])
}

impl Extensions {
    pub(super) fn keys(&self, input: &[Bytes], flags: bool) -> Reply {
        let Some((name, args)) = input.split_first() else {
            return Reply::error("ERR wrong number of arguments for command key lookup");
        };
        let Some(mut cmd) = Command::find(self, name) else {
            return Reply::error("ERR Invalid command specified");
        };
        if cmd.sub().is_some() {
            return Reply::error("ERR Invalid command specified");
        }
        if let Source::Builtin(op) = cmd.source
            && acl::has_subcommand(op)
            && !args.is_empty()
        {
            let qualified = acl::name(op, args);
            let Some(child) = Command::find(self, qualified.as_bytes()) else {
                return Reply::error("ERR Invalid command specified");
            };
            cmd = child;
        }
        let num = cmd.arity();
        let n = input.len() as i64;
        let valid = if num >= 0 { n == num } else { n >= -num };
        let no_keys = || Reply::error("ERR The command has no key arguments");
        let malformed = || Reply::error("ERR Invalid arguments specified for command");
        let wrong_count = || Reply::error("ERR Invalid number of arguments specified for command");
        let keys = match cmd.source {
            Source::Extension(_, 0) => return no_keys(),
            Source::Extension(mode, count) => {
                if !valid {
                    return wrong_count();
                }
                args[..count]
                    .iter()
                    .map(|k| {
                        (
                            k,
                            if mode == extensions::Access::Read {
                                Access::Read
                            } else {
                                Access::Both
                            },
                        )
                    })
                    .collect()
            }
            Source::Builtin(op) => {
                let specs = acl::metadata::specs(&cmd.name);
                let dynamic = matches!(op, Op::Migrate | Op::Rvcas | Op::Jsondebug)
                    || cmd.name == "rvcluster|get";
                if specs.is_empty() && !dynamic {
                    return no_keys();
                }
                if !valid {
                    return wrong_count();
                }
                if specs.iter().any(|(begin,find,_)| matches!((begin,find), (Begin::Index(first), Find::Range(last, _, 0)) if *last < 0 && *first > args.len())) {
                    return malformed();
                }
                if op == Op::Migrate {
                    match migrate_keys(args) {
                        Some(k) => k,
                        None => return malformed(),
                    }
                } else {
                    match acl::keys::targets(op, &cmd.name, args) {
                        Ok(targets) => targets.keys,
                        Err(())
                            if matches!(
                                op,
                                Op::Eval
                                    | Op::EvalRo
                                    | Op::Evalsha
                                    | Op::EvalshaRo
                                    | Op::Fcall
                                    | Op::FcallRo
                            ) =>
                        {
                            vec![]
                        }
                        Err(()) => return malformed(),
                    }
                }
            }
        };
        Reply::Array(
            keys.into_iter()
                .map(|(key, access)| {
                    let value = Reply::Bulk(key.clone());
                    if !flags {
                        return value;
                    }
                    let modes = match cmd.source {
                        Source::Builtin(op) => {
                            acl::keys::command_flags(op, &cmd.name, args, key, access)
                        }
                        Source::Extension(_, _) => regular(access),
                    };
                    Reply::Array(vec![
                        value,
                        Reply::Set(modes.iter().copied().map(Reply::Simple).collect()),
                    ])
                })
                .collect(),
        )
    }
}
