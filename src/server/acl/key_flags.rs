pub(in crate::server) fn spec_flags(name: &str) -> &'static [&'static [&'static str]] {
    match name {
        "append"
        | "hsetnx"
        | "linsert"
        | "lpush"
        | "lpushx"
        | "pfadd"
        | "rpush"
        | "rpushx"
        | "sadd"
        | "xgroup|create"
        | "xgroup|createconsumer" => &[&["RW", "insert"]],
        "bitfield" => &[&["RW", "update", "access"]],
        "bitop" | "geosearchstore" | "sdiffstore" | "sinterstore" | "sunionstore"
        | "zdiffstore" | "zinterstore" | "zrangestore" | "zunionstore" => {
            &[&["OW", "update"], &["RO", "access"]]
        }
        "blmove" | "brpoplpush" | "lmove" | "rpoplpush" | "smove" => {
            &[&["RW", "access", "delete"], &["RW", "insert"]]
        }
        "blmpop" | "blpop" | "brpop" | "bzmpop" | "bzpopmax" | "bzpopmin" | "getdel"
        | "hgetdel" | "lmpop" | "lpop" | "rpop" | "spop" | "zmpop" | "zpopmax" | "zpopmin" => {
            &[&["RW", "access", "delete"]]
        }
        "copy" => &[&["RO", "access"], &["OW", "update"]],
        "del" | "unlink" => &[&["RM", "delete"]],
        "exists" | "hexists" | "hlen" | "hstrlen" | "llen" | "memory|usage" | "object|encoding"
        | "object|freq" | "object|idletime" | "object|refcount" | "scard" | "sismember"
        | "strlen" | "touch" | "type" | "watch" | "xlen" | "zcard" => &[&["RO"]],
        "expire" | "expireat" | "geoadd" | "hexpire" | "hexpireat" | "hmset" | "hpersist"
        | "hpexpire" | "hpexpireat" | "hset" | "hsetex" | "lset" | "persist" | "pexpire"
        | "pexpireat" | "setrange" | "xack" | "xadd" | "xclaim" | "xgroup|setid" | "xsetid"
        | "zadd" => &[&["RW", "update"]],
        "georadius" | "georadiusbymember" => {
            &[&["RO", "access"], &["OW", "update"], &["OW", "update"]]
        }
        "hdel" | "lrem" | "ltrim" | "srem" | "xautoclaim" | "xdel" | "xgroup|delconsumer"
        | "xgroup|destroy" | "xtrim" | "zrem" | "zremrangebylex" | "zremrangebyrank"
        | "zremrangebyscore" => &[&["RW", "delete"]],
        "msetnx" | "setnx" => &[&["OW", "insert"]],
        "move" => &[&["RW", "access", "update"]],
        "pfdebug" | "pfcount" => &[&["RW", "access"]],
        "pfmerge" => &[&["RW", "access", "insert"], &["RO", "access"]],
        "rename" => &[&["RW", "access", "delete"], &["OW", "update"]],
        "renamenx" => &[&["RW", "access", "delete"], &["OW", "insert"]],
        "spublish" | "ssubscribe" | "sunsubscribe" => &[&[]],
        _ => &[],
    }
}
