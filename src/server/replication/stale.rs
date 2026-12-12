use crate::server::{Engine, Op, db::eq};
use bytes::Bytes;

pub(in crate::server) const MASTERDOWN: &str =
    "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.";

pub(in crate::server) fn stale_control(op: Op, args: &[Bytes]) -> bool {
    use Op::*;
    match op {
        Acl | Auth | Client | Cluster | Command | Config | Debug | Discard | Echo | Exec
        | Hello | Info | Lastsave | Latency | Monitor | Multi | Psubscribe | Publish | Pubsub
        | Punsubscribe | Quit | Readonly | Readwrite | Replicaof | Role | Select | Shutdown
        | Slowlog | Spublish | Ssubscribe | Subscribe | Sunsubscribe | Time | Unsubscribe
        | Unwatch | Watch => true,
        Function | Memory | Module | ObjectInfo | Xgroup | Xinfo => {
            args.first().is_some_and(|s| eq(s, b"HELP"))
        }
        Script => args
            .first()
            .is_some_and(|s| eq(s, b"HELP") || eq(s, b"LOAD")),
        _ => false,
    }
}

impl Engine {
    pub(in crate::server) fn stale_replica(&self) -> bool {
        self.replication
            .upstream
            .as_ref()
            .is_some_and(|link| !link.connected)
            && !self.admin.serve_stale_data()
    }

    pub(in crate::server) fn allows_stale(&self, op: Op, args: &[Bytes]) -> bool {
        use Op::*;
        match op {
            Fcall | FcallRo => args
                .first()
                .and_then(|name| self.functions.flags(name))
                .is_some_and(|flags| flags.contains("allow-stale")),
            Eval | EvalRo | Evalsha | EvalshaRo => args
                .first()
                .and_then(|val| match op {
                    Eval | EvalRo => Some(val),
                    _ => self.scripts.get(val.to_ascii_lowercase().as_slice()),
                })
                .is_some_and(|src| {
                    src.starts_with(b"#!")
                        && src.split(|b| *b == b'\n').next().is_some_and(|line| {
                            line.split(u8::is_ascii_whitespace)
                                .filter_map(|opt| opt.strip_prefix(b"flags="))
                                .any(|flags| {
                                    flags
                                        .split(|b| *b == b',')
                                        .any(|flag| flag == b"allow-stale")
                                })
                        })
                }),
            _ => stale_control(op, args),
        }
    }
}
