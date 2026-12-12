use super::keys::{Access, Begin, Find};

pub(super) fn categories(name: &str) -> &'static [&'static str] {
    match name {
        "migrate" => &["admin", "dangerous", "write", "keyspace", "slow"],
        "ft.create" | "ft.alter" | "ft.dropindex" => &["search", "write"],
        n if n.starts_with("ft.") => &["search", "read"],
        "cluster|addslots"
        | "cluster|addslotsrange"
        | "cluster|bumpepoch"
        | "cluster|delslots"
        | "cluster|delslotsrange"
        | "cluster|flushslots"
        | "cluster|saveconfig"
        | "cluster|set-config-epoch"
        | "cluster|setslot"
        | "rvcluster|move" => &["admin", "dangerous", "slow"],
        n if n.starts_with("cluster|") || n.starts_with("rvcluster|") => &["slow", "read"],
        "asking" | "readonly" | "readwrite" => &["connection", "fast"],
        "cf.exists" | "cf.mexists" | "cf.count" | "cf.info" | "cf.scandump" => &["cuckoo", "read"],
        n if n.starts_with("cf.") => &["cuckoo", "write"],
        "topk.query" | "topk.count" | "topk.info" | "topk.list" => &["topk", "read"],
        n if n.starts_with("topk.") => &["topk", "write"],
        "tdigest.min"
        | "tdigest.max"
        | "tdigest.info"
        | "tdigest.rank"
        | "tdigest.revrank"
        | "tdigest.byrank"
        | "tdigest.byrevrank"
        | "tdigest.quantile"
        | "tdigest.cdf"
        | "tdigest.trimmed_mean" => &["tdigest", "read"],
        n if n.starts_with("tdigest.") => &["tdigest", "write"],
        "vgetattr" | "vcard" | "vdim" | "vinfo" | "vemb" | "vsim" | "vlinks" | "vismember"
        | "vrandmember" | "vrange" => &["vector", "read"],
        "vadd" | "vrem" | "vsetattr" => &["vector", "write"],
        "cms.info" | "cms.query" => &["cms", "read"],
        n if n.starts_with("cms.") => &["cms", "write"],
        "bf.exists" | "bf.mexists" | "bf.card" | "bf.info" | "bf.scandump" => &["bloom", "read"],
        n if n.starts_with("bf.") => &["bloom", "write"],
        "ts.get" | "ts.range" | "ts.revrange" | "ts.info" | "ts.queryindex" | "ts.mget"
        | "ts.mrange" | "ts.mrevrange" => &["timeseries", "read"],
        name if name.starts_with("ts.") => &["timeseries", "write"],
        n if n == "rvext_ro" || n.starts_with("rvext_ro|") => &["read", "slow"],
        n if n == "rvext" || n.starts_with("rvext|") => &["slow", "write"],
        "json.get" | "json.mget" | "json.type" | "json.strlen" | "json.arrlen"
        | "json.arrindex" | "json.objlen" | "json.objkeys" | "json.resp" | "json.debug" => {
            &["json", "read"]
        }
        name if name.starts_with("json.") => &["json", "write"],
        "acl" | "acl|cat" | "acl|genpass" | "acl|help" | "acl|whoami" | "client" | "config"
        | "config|help" | "function" | "latency" | "latency|help" | "pubsub" | "pubsub|help"
        | "script" | "slowlog" | "slowlog|help" | "xgroup" | "xinfo" => &["slow"],
        "acl|deluser" | "acl|dryrun" | "acl|getuser" | "acl|list" | "acl|load" | "acl|log"
        | "acl|save" | "acl|setuser" | "acl|users" | "config|get" | "config|resetstat"
        | "config|rewrite" | "config|set" | "latency|doctor" | "latency|graph"
        | "latency|histogram" | "latency|history" | "latency|latest" | "latency|reset"
        | "failover" | "replicaof" | "rvrepl" | "role" | "monitor" | "rvbackup" | "save"
        | "slowlog|get" | "slowlog|len" | "slowlog|reset" => &["admin", "dangerous", "slow"],
        "append" | "decr" | "decrby" | "getdel" | "getex" | "getset" | "incr" | "incrby"
        | "incrbyfloat" | "rvlease" | "setnx" => &["fast", "string", "write"],
        "auth" | "echo" | "hello" | "ping" | "quit" | "reset" | "select" => &["connection", "fast"],
        "bitcount" | "bitpos" => &["bitmap", "read", "slow"],
        "bitfield" | "bitop" | "setbit" => &["bitmap", "slow", "write"],
        "bitfield_ro" | "getbit" => &["bitmap", "fast", "read"],
        "blmove" | "blmpop" | "blpop" | "brpop" | "brpoplpush" => {
            &["blocking", "list", "slow", "write"]
        }
        "bzmpop" => &["blocking", "slow", "sortedset", "write"],
        "bzpopmax" | "bzpopmin" => &["blocking", "fast", "sortedset", "write"],
        "client|caching"
        | "client|getname"
        | "client|getredir"
        | "client|help"
        | "client|id"
        | "client|info"
        | "client|no-touch"
        | "client|reply"
        | "client|setinfo"
        | "client|setname"
        | "client|tracking"
        | "client|trackinginfo"
        | "command"
        | "command|count"
        | "command|docs"
        | "command|getkeys"
        | "command|getkeysandflags"
        | "command|help"
        | "command|info"
        | "command|list" => &["connection", "slow"],
        "client|kill" | "client|list" | "client|no-evict" | "client|pause" | "client|unblock"
        | "client|unpause" => &["admin", "connection", "dangerous", "slow"],
        "copy" | "del" | "move" | "rename" => &["keyspace", "slow", "write"],
        "dbsize" | "touch" | "exists" | "expiretime" | "pexpiretime" | "pttl" | "rvget"
        | "rvrev" | "rvvalidate" | "ttl" | "type" => &["fast", "keyspace", "read"],
        "discard" | "multi" | "unwatch" | "watch" => &["fast", "transaction"],
        "eval" | "eval_ro" | "evalsha" | "evalsha_ro" | "fcall" | "fcall_ro" | "function|dump"
        | "function|help" | "function|kill" | "function|list" | "function|stats"
        | "script|debug" | "script|exists" | "script|flush" | "script|help" | "script|kill"
        | "script|load" => &["scripting", "slow"],
        "exec" => &["slow", "transaction"],
        "expire" | "expireat" | "persist" | "pexpire" | "pexpireat" | "renamenx" | "unlink" => {
            &["fast", "keyspace", "write"]
        }
        "flushall" | "flushdb" => &["dangerous", "keyspace", "slow", "write"],
        "function|delete" | "function|flush" | "function|load" | "function|restore" => {
            &["scripting", "slow", "write"]
        }
        "geoadd" | "georadius" | "georadiusbymember" | "geosearchstore" => {
            &["geo", "slow", "write"]
        }
        "geodist"
        | "geohash"
        | "geopos"
        | "georadius_ro"
        | "georadiusbymember_ro"
        | "geosearch" => &["geo", "read", "slow"],
        "get" | "mget" | "strlen" => &["fast", "read", "string"],
        "getrange" | "substr" | "lcs" => &["read", "slow", "string"],
        "hdel" | "hexpire" | "hexpireat" | "hgetdel" | "hgetex" | "hincrby" | "hincrbyfloat"
        | "hmset" | "hpersist" | "hpexpire" | "hpexpireat" | "hset" | "hsetex" | "hsetnx" => {
            &["fast", "hash", "write"]
        }
        "hexists" | "hexpiretime" | "hget" | "hlen" | "hmget" | "hpexpiretime" | "hpttl"
        | "hstrlen" | "httl" => &["fast", "hash", "read"],
        "hgetall" | "hkeys" | "hscan" | "hvals" => &["hash", "read", "slow"],
        "info" => &["dangerous", "slow"],
        "keys" => &["dangerous", "keyspace", "read", "slow"],
        "lastsave" => &["admin", "dangerous", "fast"],
        "lindex" | "lpos" | "lrange" => &["list", "read", "slow"],
        "linsert" | "lmove" | "lmpop" | "lrem" | "lset" | "ltrim" | "rpoplpush" => {
            &["list", "slow", "write"]
        }
        "llen" => &["fast", "list", "read"],
        "lpop" | "lpush" | "lpushx" | "rpop" | "rpush" | "rpushx" => &["fast", "list", "write"],
        "mset" | "msetnx" | "psetex" | "set" | "setex" | "setrange" => &["slow", "string", "write"],
        "pfdebug" | "pfselftest" => &["admin", "dangerous", "hyperloglog", "slow"],
        "pfadd" => &["fast", "hyperloglog", "write"],
        "pfcount" => &["hyperloglog", "read", "slow"],
        "pfmerge" => &["hyperloglog", "slow", "write"],
        "psubscribe"
        | "pubsub|channels"
        | "pubsub|numpat"
        | "pubsub|numsub"
        | "pubsub|shardchannels"
        | "pubsub|shardnumsub"
        | "punsubscribe"
        | "subscribe"
        | "unsubscribe" => &["pubsub", "slow"],
        "publish" => &["fast", "pubsub"],
        "rvcrdt" => &["keyspace", "slow", "write"],
        "rvcrdtread" | "rvcrdtpage" => &["keyspace", "slow", "read"],
        "rvcas" => &["slow", "transaction", "write"],
        "rvchanges" | "rvsnapshot" | "scan" => &["keyspace", "read", "slow"],
        "sadd" | "smove" | "srem" | "spop" => &["fast", "set", "write"],
        "hrandfield" => &["hash", "read", "slow"],
        "randomkey" => &["keyspace", "read", "slow"],
        "srandmember" => &["set", "read", "slow"],
        "scard" | "sismember" | "smismember" => &["fast", "read", "set"],
        "sdiff" | "sinter" | "sintercard" | "smembers" | "sscan" | "sunion" => {
            &["read", "set", "slow"]
        }
        "sdiffstore" | "sinterstore" | "sunionstore" => &["set", "slow", "write"],
        "sort" => &["dangerous", "list", "set", "slow", "sortedset", "write"],
        "sort_ro" => &["dangerous", "list", "read", "set", "slow", "sortedset"],
        "lolwut" => &["fast", "read"],
        "time" => &["fast"],
        "swapdb" => &["dangerous", "keyspace", "slow", "write"],
        "rvreplrev" => &["fast", "read"],
        "rvwaitrev" | "wait" | "waitaof" => &["blocking", "connection", "slow"],
        "xack" | "xadd" | "xautoclaim" | "xclaim" | "xdel" | "xsetid" => {
            &["fast", "stream", "write"]
        }
        "xgroup|create"
        | "xgroup|createconsumer"
        | "xgroup|delconsumer"
        | "xgroup|destroy"
        | "xgroup|setid"
        | "xtrim" => &["slow", "stream", "write"],
        "xgroup|help" | "xinfo|help" => &["slow", "stream"],
        "xinfo|consumers" | "xinfo|groups" | "xinfo|stream" | "xpending" | "xrange"
        | "xrevrange" => &["read", "slow", "stream"],
        "xlen" => &["fast", "read", "stream"],
        "xread" => &["blocking", "read", "slow", "stream"],
        "xreadgroup" => &["blocking", "slow", "stream", "write"],
        "zadd" | "zincrby" | "zpopmax" | "zpopmin" | "zrem" => &["fast", "sortedset", "write"],
        "zcard" | "zcount" | "zlexcount" | "zmscore" | "zrank" | "zrevrank" | "zscore" => {
            &["fast", "read", "sortedset"]
        }
        "zdiff" | "zinter" | "zintercard" | "zrandmember" | "zrange" | "zrangebylex"
        | "zrangebyscore" | "zrevrange" | "zrevrangebylex" | "zrevrangebyscore" | "zscan"
        | "zunion" => &["read", "slow", "sortedset"],
        "zdiffstore" | "zinterstore" | "zmpop" | "zrangestore" | "zremrangebylex"
        | "zremrangebyrank" | "zremrangebyscore" | "zunionstore" => &["slow", "sortedset", "write"],
        "dump" => &["keyspace", "read", "slow"],
        "restore" | "restore-asking" => &["dangerous", "keyspace", "slow", "write"],
        "spublish" => &["fast", "pubsub"],
        "ssubscribe" => &["pubsub", "slow"],
        "sunsubscribe" => &["pubsub", "slow"],
        "shutdown" | "bgrewriteaof" | "bgsave" | "debug" | "sync" | "psync" | "replconf"
        | "slaveof" | "module" | "module|list" | "module|load" | "module|loadex"
        | "module|unload" => &["admin", "dangerous", "slow"],
        "module|help" => &["slow"],
        "memory" => &["slow"],
        "memory|doctor" => &["slow"],
        "memory|malloc-stats" => &["slow"],
        "memory|stats" => &["slow"],
        "memory|help" => &["slow"],
        "memory|usage" => &["read", "slow"],
        "memory|purge" => &["slow"],
        "object" => &["slow"],
        "object|freq" => &["keyspace", "read", "slow"],
        "object|refcount" => &["keyspace", "read", "slow"],
        "object|idletime" => &["keyspace", "read", "slow"],
        "object|help" => &["keyspace", "slow"],
        "object|encoding" => &["keyspace", "read", "slow"],
        "rvelemchanges" => &["keyspace", "read", "slow"],
        "rvelemrev" => &["keyspace", "read", "slow"],
        "rvelemsnapshot" => &["keyspace", "read", "slow"],
        "rvhotkeys" => &["keyspace", "read", "slow"],
        "rvtrigger" | "rvtrigger|add" | "rvtrigger|drop" | "rvtrigger|list"
        | "rvtrigger|status" | "rvtrigger|retry" => &["admin", "scripting", "slow"],
        "rvwasm" | "rvwasm|load" | "rvwasm|delete" | "rvwasm|list" => {
            &["admin", "scripting", "slow"]
        }
        "rvwcall" => &["scripting", "slow", "write"],
        "rvwcall_ro" => &["read", "scripting", "slow"],
        "rvbigkeys" => &["keyspace", "read", "slow"],
        _ => &[],
    }
}

pub(in crate::server) fn specs(name: &str) -> &'static [(Begin, Find, Access)] {
    use Access::*;
    use Begin::*;
    use Find::*;
    match name {
        "ts.madd" => &[(Index(1), Range(-1, 3, 0), Write)],
        "cf.exists" | "cf.mexists" | "cf.count" | "cf.info" | "cf.scandump" => {
            &[(Index(1), Range(0, 1, 0), Read)]
        }
        n if n.starts_with("cf.") => &[(Index(1), Range(0, 1, 0), Write)],
        "topk.query" | "topk.count" | "topk.info" | "topk.list" => {
            &[(Index(1), Range(0, 1, 0), Read)]
        }
        n if n.starts_with("topk.") => &[(Index(1), Range(0, 1, 0), Write)],
        "cms.info" | "cms.query" => &[(Index(1), Range(0, 1, 0), Read)],
        "tdigest.min"
        | "tdigest.max"
        | "tdigest.info"
        | "tdigest.rank"
        | "tdigest.revrank"
        | "tdigest.byrank"
        | "tdigest.byrevrank"
        | "tdigest.quantile"
        | "tdigest.cdf"
        | "tdigest.trimmed_mean" => &[(Index(1), Range(0, 1, 0), Read)],
        "tdigest.merge" => &[
            (Index(1), Range(0, 1, 0), Write),
            (Index(2), Count(0, 1, 1), Read),
        ],
        n if n.starts_with("tdigest.") => &[(Index(1), Range(0, 1, 0), Write)],
        "vgetattr" | "vcard" | "vdim" | "vinfo" | "vemb" | "vsim" | "vlinks" | "vismember"
        | "vrandmember" | "vrange" => &[(Index(1), Range(0, 1, 0), Read)],
        "vadd" | "vrem" | "vsetattr" => &[(Index(1), Range(0, 1, 0), Write)],
        "cms.merge" => &[
            (Index(1), Range(0, 1, 0), Write),
            (Index(2), Count(0, 1, 1), Read),
        ],
        n if n.starts_with("cms.") => &[(Index(1), Range(0, 1, 0), Write)],
        "bf.exists" | "bf.mexists" | "bf.card" | "bf.info" | "bf.scandump" => {
            &[(Index(1), Range(0, 1, 0), Read)]
        }
        n if n.starts_with("bf.") => &[(Index(1), Range(0, 1, 0), Write)],
        "ts.createrule" | "ts.deleterule" => &[(Index(1), Range(1, 1, 0), Write)],
        "ts.queryindex" | "ts.mrange" | "ts.mrevrange" | "ts.mget" => &[],
        "ts.range" | "ts.revrange" | "ts.info" | "ts.get" => &[(Index(1), Range(0, 1, 0), Read)],
        n if n.starts_with("ts.") => &[(Index(1), Range(0, 1, 0), Write)],
        n if n.starts_with("rvext|") => &[(Index(2), Count(0, 1, 1), Both)],
        n if n.starts_with("rvext_ro|") => &[(Index(2), Count(0, 1, 1), Read)],
        "json.mget" => &[(Index(1), Range(-2, 1, 0), Read)],
        "json.mset" => &[(Index(1), Range(-1, 3, 0), Write)],
        "json.debug" => &[],
        "json.get" | "json.type" | "json.strlen" | "json.arrlen" | "json.arrindex"
        | "json.objlen" | "json.objkeys" | "json.resp" => &[(Index(1), Range(0, 1, 0), Read)],
        name if name.starts_with("json.") => &[(Index(1), Range(0, 1, 0), Write)],
        "append" | "move" | "expire" | "expireat" | "geoadd" | "hdel" | "hexpire" | "hexpireat"
        | "hmset" | "hpersist" | "hpexpire" | "hpexpireat" | "hset" | "hsetex" | "hsetnx"
        | "linsert" | "lpush" | "lpushx" | "lrem" | "lset" | "ltrim" | "persist" | "pexpire"
        | "pexpireat" | "pfadd" | "psetex" | "rpush" | "rpushx" | "sadd" | "setex" | "setnx"
        | "setrange" | "spop" | "srem" | "xack" | "xadd" | "xautoclaim" | "xclaim" | "xdel"
        | "xsetid" | "xtrim" | "zadd" | "zrem" | "zremrangebylex" | "zremrangebyrank"
        | "zremrangebyscore" => &[(Index(1), Range(0, 1, 0), Write)],
        "bitcount"
        | "bitfield_ro"
        | "bitpos"
        | "expiretime"
        | "geodist"
        | "geohash"
        | "geopos"
        | "georadius_ro"
        | "georadiusbymember_ro"
        | "geosearch"
        | "get"
        | "getbit"
        | "getrange"
        | "substr"
        | "hexists"
        | "hexpiretime"
        | "hget"
        | "hgetall"
        | "hkeys"
        | "hlen"
        | "hmget"
        | "hpexpiretime"
        | "hpttl"
        | "hscan"
        | "hstrlen"
        | "httl"
        | "hvals"
        | "lindex"
        | "llen"
        | "lpos"
        | "lrange"
        | "pexpiretime"
        | "pttl"
        | "rvcrdtread"
        | "rvget"
        | "hrandfield"
        | "srandmember"
        | "scard"
        | "sismember"
        | "smembers"
        | "smismember"
        | "sort"
        | "sort_ro"
        | "sscan"
        | "strlen"
        | "ttl"
        | "type"
        | "xlen"
        | "xpending"
        | "xrange"
        | "xrevrange"
        | "zcard"
        | "zcount"
        | "zlexcount"
        | "zmscore"
        | "zrandmember"
        | "zrange"
        | "zrangebylex"
        | "zrangebyscore"
        | "zrank"
        | "zrevrange"
        | "zrevrangebylex"
        | "zrevrangebyscore"
        | "zrevrank"
        | "zscan"
        | "zscore" => &[(Index(1), Range(0, 1, 0), Read)],
        "bitfield" | "decr" | "decrby" | "getdel" | "getex" | "getset" | "hgetdel" | "hgetex"
        | "hincrby" | "hincrbyfloat" | "incr" | "incrby" | "incrbyfloat" | "lpop" | "rpop"
        | "rvcrdt" | "rvlease" | "set" | "setbit" | "zincrby" | "zpopmax" | "zpopmin" => {
            &[(Index(1), Range(0, 1, 0), Both)]
        }
        "bitop" => &[
            (Index(2), Range(0, 1, 0), Write),
            (Index(3), Range(-1, 1, 0), Read),
        ],
        "blmove" | "brpoplpush" | "lmove" | "rename" | "renamenx" | "rpoplpush" | "smove" => &[
            (Index(1), Range(0, 1, 0), Both),
            (Index(2), Range(0, 1, 0), Write),
        ],
        "blmpop" | "bzmpop" | "eval" | "evalsha" | "fcall" | "rvwcall" => {
            &[(Index(2), Count(0, 1, 1), Both)]
        }
        "blpop" | "brpop" | "bzpopmax" | "bzpopmin" => &[(Index(1), Range(-2, 1, 0), Both)],
        "copy" => &[
            (Index(1), Range(0, 1, 0), Read),
            (Index(2), Range(0, 1, 0), Write),
        ],
        "del" | "unlink" => &[(Index(1), Range(-1, 1, 0), Write)],
        "eval_ro" | "evalsha_ro" | "fcall_ro" | "rvwcall_ro" => &[(Index(2), Count(0, 1, 1), Read)],
        "exists" | "touch" | "mget" | "pfcount" | "sdiff" | "sinter" | "sunion" | "watch" => {
            &[(Index(1), Range(-1, 1, 0), Read)]
        }
        "georadius" => &[
            (Index(1), Range(0, 1, 0), Read),
            (Keyword(b"STORE", 6), Range(0, 1, 0), Write),
            (Keyword(b"STOREDIST", 6), Range(0, 1, 0), Write),
        ],
        "georadiusbymember" => &[
            (Index(1), Range(0, 1, 0), Read),
            (Keyword(b"STORE", 5), Range(0, 1, 0), Write),
            (Keyword(b"STOREDIST", 5), Range(0, 1, 0), Write),
        ],
        "geosearchstore" | "zrangestore" => &[
            (Index(1), Range(0, 1, 0), Write),
            (Index(2), Range(0, 1, 0), Read),
        ],
        "lcs" => &[(Index(1), Range(1, 1, 0), Read)],
        "lmpop" | "zmpop" => &[(Index(1), Count(0, 1, 1), Both)],
        "mset" | "msetnx" => &[(Index(1), Range(-1, 2, 0), Write)],
        "pfmerge" => &[
            (Index(1), Range(0, 1, 0), Both),
            (Index(2), Range(-1, 1, 0), Read),
        ],
        "rvvalidate" => &[(Index(2), Range(-1, 2, 0), Read)],
        "sdiffstore" | "sinterstore" | "sunionstore" => &[
            (Index(1), Range(0, 1, 0), Write),
            (Index(2), Range(-1, 1, 0), Read),
        ],
        "sintercard" | "zdiff" | "zinter" | "zintercard" | "zunion" => {
            &[(Index(1), Count(0, 1, 1), Read)]
        }
        "xgroup|create"
        | "xgroup|createconsumer"
        | "xgroup|delconsumer"
        | "xgroup|destroy"
        | "xgroup|setid" => &[(Index(2), Range(0, 1, 0), Write)],
        "xinfo|consumers" | "xinfo|groups" | "xinfo|stream" => &[(Index(2), Range(0, 1, 0), Read)],
        "xread" => &[(Keyword(b"STREAMS", 1), Range(-1, 1, 2), Read)],
        "xreadgroup" => &[(Keyword(b"STREAMS", 4), Range(-1, 1, 2), Read)],
        "zdiffstore" | "zinterstore" | "zunionstore" => &[
            (Index(1), Range(0, 1, 0), Write),
            (Index(2), Count(0, 1, 1), Read),
        ],
        "pfdebug" => &[(Index(2), Range(0, 1, 0), Both)],
        "dump" => &[(Index(1), Range(0, 1, 0), Read)],
        "rvelemchanges" => &[(Index(1), Range(0, 1, 0), Read)],
        "rvelemrev" => &[(Index(1), Range(0, 1, 0), Read)],
        "rvelemsnapshot" => &[(Index(1), Range(0, 1, 0), Read)],
        "restore" | "restore-asking" => &[(Index(1), Range(0, 1, 0), Write)],
        "memory|usage" => &[(Index(2), Range(0, 1, 0), Read)],
        "object|encoding" => &[(Index(2), Range(0, 1, 0), Read)],
        "object|freq" => &[(Index(2), Range(0, 1, 0), Read)],
        "object|idletime" => &[(Index(2), Range(0, 1, 0), Read)],
        "object|refcount" => &[(Index(2), Range(0, 1, 0), Read)],
        _ => &[],
    }
}

pub(super) const NAMES: &[&str] = &[
    "acl",
    "acl|cat",
    "acl|deluser",
    "acl|dryrun",
    "acl|genpass",
    "acl|getuser",
    "acl|help",
    "acl|list",
    "acl|load",
    "acl|log",
    "acl|save",
    "acl|setuser",
    "acl|users",
    "acl|whoami",
    "append",
    "asking",
    "auth",
    "bf.add",
    "bf.card",
    "bf.exists",
    "bf.info",
    "bf.insert",
    "bf.loadchunk",
    "bf.madd",
    "bf.mexists",
    "bf.reserve",
    "bf.scandump",
    "bgrewriteaof",
    "bgsave",
    "bitcount",
    "bitfield",
    "bitfield_ro",
    "bitop",
    "bitpos",
    "blmove",
    "blmpop",
    "blpop",
    "brpop",
    "brpoplpush",
    "bzmpop",
    "bzpopmax",
    "bzpopmin",
    "cf.add",
    "cf.addnx",
    "cf.compact",
    "cf.count",
    "cf.del",
    "cf.exists",
    "cf.info",
    "cf.insert",
    "cf.insertnx",
    "cf.loadchunk",
    "cf.mexists",
    "cf.reserve",
    "cf.scandump",
    "client",
    "client|caching",
    "client|getname",
    "client|getredir",
    "client|help",
    "client|id",
    "client|info",
    "client|kill",
    "client|list",
    "client|no-evict",
    "client|no-touch",
    "client|pause",
    "client|reply",
    "client|setinfo",
    "client|setname",
    "client|tracking",
    "client|trackinginfo",
    "client|unblock",
    "client|unpause",
    "cluster",
    "cluster|addslots",
    "cluster|addslotsrange",
    "cluster|bumpepoch",
    "cluster|count-failure-reports",
    "cluster|countkeysinslot",
    "cluster|delslots",
    "cluster|delslotsrange",
    "cluster|flushslots",
    "cluster|getkeysinslot",
    "cluster|help",
    "cluster|info",
    "cluster|keyslot",
    "cluster|links",
    "cluster|myid",
    "cluster|myshardid",
    "cluster|nodes",
    "cluster|replicas",
    "cluster|saveconfig",
    "cluster|set-config-epoch",
    "cluster|setslot",
    "cluster|shards",
    "cluster|slaves",
    "cluster|slots",
    "cms.incrby",
    "cms.info",
    "cms.initbydim",
    "cms.initbyprob",
    "cms.merge",
    "cms.query",
    "command",
    "command|count",
    "command|docs",
    "command|getkeys",
    "command|getkeysandflags",
    "command|help",
    "command|info",
    "command|list",
    "config",
    "config|get",
    "config|help",
    "config|resetstat",
    "config|rewrite",
    "config|set",
    "copy",
    "dbsize",
    "debug",
    "decr",
    "decrby",
    "del",
    "discard",
    "dump",
    "echo",
    "eval",
    "eval_ro",
    "evalsha",
    "evalsha_ro",
    "exec",
    "exists",
    "expire",
    "expireat",
    "expiretime",
    "failover",
    "fcall",
    "fcall_ro",
    "flushall",
    "flushdb",
    "ft._list",
    "ft.alter",
    "ft.create",
    "ft.dropindex",
    "ft.info",
    "ft.search",
    "ft.tagvals",
    "function",
    "function|delete",
    "function|dump",
    "function|flush",
    "function|help",
    "function|kill",
    "function|list",
    "function|load",
    "function|restore",
    "function|stats",
    "geoadd",
    "geodist",
    "geohash",
    "geopos",
    "georadius",
    "georadius_ro",
    "georadiusbymember",
    "georadiusbymember_ro",
    "geosearch",
    "geosearchstore",
    "get",
    "getbit",
    "getdel",
    "getex",
    "getrange",
    "getset",
    "hdel",
    "hello",
    "hexists",
    "hexpire",
    "hexpireat",
    "hexpiretime",
    "hget",
    "hgetall",
    "hgetdel",
    "hgetex",
    "hincrby",
    "hincrbyfloat",
    "hkeys",
    "hlen",
    "hmget",
    "hmset",
    "hpersist",
    "hpexpire",
    "hpexpireat",
    "hpexpiretime",
    "hpttl",
    "hrandfield",
    "hscan",
    "hset",
    "hsetex",
    "hsetnx",
    "hstrlen",
    "httl",
    "hvals",
    "incr",
    "incrby",
    "incrbyfloat",
    "info",
    "json.arrappend",
    "json.arrindex",
    "json.arrinsert",
    "json.arrlen",
    "json.arrpop",
    "json.arrtrim",
    "json.clear",
    "json.debug",
    "json.del",
    "json.forget",
    "json.get",
    "json.merge",
    "json.mget",
    "json.mset",
    "json.numincrby",
    "json.nummultby",
    "json.numpowby",
    "json.objkeys",
    "json.objlen",
    "json.resp",
    "json.set",
    "json.strappend",
    "json.strlen",
    "json.toggle",
    "json.type",
    "keys",
    "lastsave",
    "latency",
    "latency|doctor",
    "latency|graph",
    "latency|help",
    "latency|histogram",
    "latency|history",
    "latency|latest",
    "latency|reset",
    "lcs",
    "lindex",
    "linsert",
    "llen",
    "lmove",
    "lmpop",
    "lolwut",
    "lpop",
    "lpos",
    "lpush",
    "lpushx",
    "lrange",
    "lrem",
    "lset",
    "ltrim",
    "memory",
    "memory|doctor",
    "memory|help",
    "memory|malloc-stats",
    "memory|purge",
    "memory|stats",
    "memory|usage",
    "mget",
    "migrate",
    "module",
    "module|help",
    "module|list",
    "module|load",
    "module|loadex",
    "module|unload",
    "monitor",
    "move",
    "mset",
    "msetnx",
    "multi",
    "object",
    "object|encoding",
    "object|freq",
    "object|help",
    "object|idletime",
    "object|refcount",
    "persist",
    "pexpire",
    "pexpireat",
    "pexpiretime",
    "pfadd",
    "pfcount",
    "pfdebug",
    "pfmerge",
    "pfselftest",
    "ping",
    "psetex",
    "psubscribe",
    "psync",
    "pttl",
    "publish",
    "pubsub",
    "pubsub|channels",
    "pubsub|help",
    "pubsub|numpat",
    "pubsub|numsub",
    "pubsub|shardchannels",
    "pubsub|shardnumsub",
    "punsubscribe",
    "quit",
    "randomkey",
    "readonly",
    "readwrite",
    "rename",
    "renamenx",
    "replconf",
    "replicaof",
    "reset",
    "restore",
    "restore-asking",
    "role",
    "rpop",
    "rpoplpush",
    "rpush",
    "rpushx",
    "rvbackup",
    "rvbigkeys",
    "rvcas",
    "rvchanges",
    "rvcluster",
    "rvcluster|changes",
    "rvcluster|cursor",
    "rvcluster|get",
    "rvcluster|move",
    "rvcluster|snapshot",
    "rvcrdt",
    "rvcrdtpage",
    "rvcrdtread",
    "rvelemchanges",
    "rvelemrev",
    "rvelemsnapshot",
    "rvext",
    "rvext_ro",
    "rvget",
    "rvhotkeys",
    "rvlease",
    "rvrepl",
    "rvreplrev",
    "rvrev",
    "rvsnapshot",
    "rvtrigger",
    "rvtrigger|add",
    "rvtrigger|drop",
    "rvtrigger|list",
    "rvtrigger|retry",
    "rvtrigger|status",
    "rvvalidate",
    "rvwaitrev",
    "rvwasm",
    "rvwasm|delete",
    "rvwasm|list",
    "rvwasm|load",
    "rvwcall",
    "rvwcall_ro",
    "sadd",
    "save",
    "scan",
    "scard",
    "script",
    "script|debug",
    "script|exists",
    "script|flush",
    "script|help",
    "script|kill",
    "script|load",
    "sdiff",
    "sdiffstore",
    "select",
    "set",
    "setbit",
    "setex",
    "setnx",
    "setrange",
    "shutdown",
    "sinter",
    "sintercard",
    "sinterstore",
    "sismember",
    "slaveof",
    "slowlog",
    "slowlog|get",
    "slowlog|help",
    "slowlog|len",
    "slowlog|reset",
    "smembers",
    "smismember",
    "smove",
    "sort",
    "sort_ro",
    "spop",
    "spublish",
    "srandmember",
    "srem",
    "sscan",
    "ssubscribe",
    "strlen",
    "subscribe",
    "substr",
    "sunion",
    "sunionstore",
    "sunsubscribe",
    "swapdb",
    "sync",
    "tdigest.add",
    "tdigest.byrank",
    "tdigest.byrevrank",
    "tdigest.cdf",
    "tdigest.create",
    "tdigest.info",
    "tdigest.max",
    "tdigest.merge",
    "tdigest.min",
    "tdigest.quantile",
    "tdigest.rank",
    "tdigest.reset",
    "tdigest.revrank",
    "tdigest.trimmed_mean",
    "time",
    "topk.add",
    "topk.count",
    "topk.incrby",
    "topk.info",
    "topk.list",
    "topk.query",
    "topk.reserve",
    "touch",
    "ts.add",
    "ts.alter",
    "ts.create",
    "ts.createrule",
    "ts.decrby",
    "ts.del",
    "ts.deleterule",
    "ts.get",
    "ts.incrby",
    "ts.info",
    "ts.madd",
    "ts.mget",
    "ts.mrange",
    "ts.mrevrange",
    "ts.queryindex",
    "ts.range",
    "ts.revrange",
    "ttl",
    "type",
    "unlink",
    "unsubscribe",
    "unwatch",
    "vadd",
    "vcard",
    "vdim",
    "vemb",
    "vgetattr",
    "vinfo",
    "vismember",
    "vlinks",
    "vrandmember",
    "vrange",
    "vrem",
    "vsetattr",
    "vsim",
    "wait",
    "waitaof",
    "watch",
    "xack",
    "xadd",
    "xautoclaim",
    "xclaim",
    "xdel",
    "xgroup",
    "xgroup|create",
    "xgroup|createconsumer",
    "xgroup|delconsumer",
    "xgroup|destroy",
    "xgroup|help",
    "xgroup|setid",
    "xinfo",
    "xinfo|consumers",
    "xinfo|groups",
    "xinfo|help",
    "xinfo|stream",
    "xlen",
    "xpending",
    "xrange",
    "xread",
    "xreadgroup",
    "xrevrange",
    "xsetid",
    "xtrim",
    "zadd",
    "zcard",
    "zcount",
    "zdiff",
    "zdiffstore",
    "zincrby",
    "zinter",
    "zintercard",
    "zinterstore",
    "zlexcount",
    "zmpop",
    "zmscore",
    "zpopmax",
    "zpopmin",
    "zrandmember",
    "zrange",
    "zrangebylex",
    "zrangebyscore",
    "zrangestore",
    "zrank",
    "zrem",
    "zremrangebylex",
    "zremrangebyrank",
    "zremrangebyscore",
    "zrevrange",
    "zrevrangebylex",
    "zrevrangebyscore",
    "zrevrank",
    "zscan",
    "zscore",
    "zunion",
    "zunionstore",
];
