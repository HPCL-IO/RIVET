use super::{
    Engine, Op, Reply, Request, Session, arity,
    db::{ARITY, SYNTAX, integer},
};
use bytes::Bytes;

pub(super) fn single_db_operation(op: Op) -> bool {
    use Op::*;
    matches!(
        op,
        Get | Set
            | Getdel
            | Getset
            | Setnx
            | Setex
            | Psetex
            | Mget
            | Mset
            | Msetnx
            | Del
            | Unlink
            | Exists
            | Touch
            | Strlen
            | Append
            | Incr
            | Incrby
            | Decr
            | Decrby
            | Type
            | Ttl
            | Pttl
            | Hget
            | Hset
            | Hdel
            | Hlen
            | Hexists
            | Hmget
            | Sadd
            | Srem
            | Sismember
            | Lpush
            | Rpush
            | Lpop
            | Rpop
            | Llen
            | Zadd
            | Zrem
            | Zscore
            | Zcard
    )
}

pub(super) fn data_command(op: Op) -> bool {
    use Op::*;
    super::read_only(op)
        || matches!(
            op,
            Tscreate
                | Bfreserve
                | Rvcrdt
                | Bfadd
                | Bfmadd
                | Bfinsert
                | Bfloadchunk
                | Cfreserve
                | Cfadd
                | Cfaddnx
                | Cfdel
                | Cfinsert
                | Cfinsertnx
                | Cfloadchunk
                | Cfcompact
                | Topkreserve
                | Tdigestcreate
                | Tdigestreset
                | Tdigestadd
                | Tdigestmerge
                | Vadd
                | Vrem
                | Vsetattr
                | Topkadd
                | Topkincrby
                | Cmsinitbydim
                | Cmsinitbyprob
                | Cmsincrby
                | Cmsmerge
                | Tsalter
                | Tsadd
                | Tsmadd
                | Tsincrby
                | Tsdecrby
                | Tsdel
                | Tscreaterule
                | Tsdeleterule
                | Jsonset
                | Jsonmset
                | Jsonmerge
                | Jsondel
                | Jsonforget
                | Jsonclear
                | Jsonnumincrby
                | Jsonnummultby
                | Jsonnumpowby
                | Jsontoggle
                | Jsonstrappend
                | Jsonarrappend
                | Jsonarrinsert
                | Jsonarrpop
                | Jsonarrtrim
                | Set
                | Setnx
                | Setex
                | Psetex
                | Mset
                | Msetnx
                | Del
                | Unlink
                | Getdel
                | Getex
                | Getset
                | Incr
                | Incrby
                | Decr
                | Decrby
                | Incrbyfloat
                | Append
                | Setrange
                | Expire
                | Pexpire
                | Expireat
                | Pexpireat
                | Persist
                | Hset
                | Hmset
                | Hsetnx
                | Hdel
                | Hincrby
                | Hincrbyfloat
                | Sadd
                | Spop
                | Srem
                | Sunionstore
                | Sinterstore
                | Sdiffstore
                | Smove
                | Rename
                | Renamenx
                | Copy
                | Ftcreate
                | Ftalter
                | Ftdropindex
                | Ftsearch
                | Ftlist
                | Fttagvals
                | Ftinfo
                | Flushdb
                | Lpush
                | Rpush
                | Lpushx
                | Rpushx
                | Lpop
                | Rpop
                | Lset
                | Ltrim
                | Lrem
                | Linsert
                | Lmove
                | Rpoplpush
                | Blpop
                | Brpop
                | Blmove
                | Brpoplpush
                | Lmpop
                | Blmpop
                | Zadd
                | Zincrby
                | Zrem
                | Zremrangebyrank
                | Zremrangebyscore
                | Zremrangebylex
                | Zrangestore
                | Zpopmin
                | Zpopmax
                | Bzpopmin
                | Bzpopmax
                | Zunionstore
                | Zinterstore
                | Zdiffstore
                | Zmpop
                | Bzmpop
                | Setbit
                | Bitop
                | Bitfield
                | Pfadd
                | Pfmerge
                | Geoadd
                | Geosearchstore
                | Georadius
                | Georadiusbymember
                | Eval
                | Rvext
                | Rvwcall
                | Fcall
                | FcallRo
                | EvalRo
                | EvalshaRo
                | Evalsha
                | Xadd
                | Xdel
                | Xtrim
                | Xsetid
                | Xgroup
                | Xreadgroup
                | Xack
                | Xclaim
                | Xautoclaim
                | Xackdel
                | Xdelex
                | Rvlease
                | Sort
                | Hsetex
                | Hgetex
                | Hexpire
                | Hpexpire
                | Hexpireat
                | Hpexpireat
                | Hpersist
                | Hgetdel
                | Restore
                | RestoreAsking
                | Rvcas
        )
}

pub(super) fn guarded_request(a: &[Bytes]) -> Result<(&[Bytes], Request), &'static str> {
    if a.len() < 5 {
        return Err(ARITY);
    }
    let n = usize::try_from(integer(&a[1])?)
        .ok()
        .filter(|n| *n > 0 && *n <= (a.len() - 3) / 2)
        .ok_or(SYNTAX)?;
    let end = 2 + 2 * n;
    let nested = &a[end..];
    let op = Op::parse(&nested[0]);
    if op == Op::Rvcas || !data_command(op) {
        return Err("ERR command unavailable in RVCAS");
    }
    if !arity(op, nested.len() - 1) {
        return Err(ARITY);
    }
    Ok((
        &a[2..end],
        Request {
            op,
            case: super::wire::CommandCase::capture(&nested[0]),
            args: nested[1..].iter().cloned().collect(),
        },
    ))
}

impl Engine {
    pub(super) fn guarded(
        &mut self,
        s: &mut Session,
        a: &[Bytes],
        now: i64,
    ) -> Result<Reply, &'static str> {
        let (guards, r) = guarded_request(a)?;
        let db = &mut self.dbs[s.db];
        let mut matches = db.epoch() == &a[0];
        for guard in guards.chunks_exact(2) {
            let revision = u64::try_from(integer(&guard[1])?).map_err(|_| SYNTAX)?;
            db.expire_key(&guard[0], now);
            matches &= db.key_revision(&guard[0]) == revision;
        }
        if !matches {
            return Ok(Reply::error("STALE revision or epoch changed"));
        }
        Ok(self.command(s, &r, now))
    }
    pub(super) fn atomic(&mut self, s: &mut Session, commands: &[Request], now: i64) -> Reply {
        if commands.iter().any(|r| !data_command(r.op)) {
            return Reply::error("EXECABORT ROLLBACK mode requires data commands");
        }
        let before = (self.admin.memory_limit().0 > 0).then(|| self.live_bytes());
        for db in &mut self.dbs {
            db.begin_transaction();
        }
        let mut replies = Vec::with_capacity(commands.len());
        let mut error = None;
        for (i, r) in commands.iter().enumerate() {
            let reply = self.queued_command(s, r, now);
            if let Some(message) = reply.error_message() {
                error = Some(format!("EXECABORT command {}: {message}", i + 1));
                break;
            }
            replies.push(reply);
        }
        if let Some(before) = before
            && error.is_none()
            && let Err(e) = self.enforce_memory(before)
        {
            error = Some(format!("EXECABORT {e}"));
        }
        for db in &mut self.dbs {
            db.end_transaction(error.is_none());
        }
        error.map(Reply::Error).unwrap_or(Reply::Array(replies))
    }
}
