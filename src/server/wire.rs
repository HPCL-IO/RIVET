use bytes::{Buf, Bytes, BytesMut};
use std::io;
use std::ops::Range;

#[path = "wire/resp.rs"]
mod resp;
#[path = "wire/rvt1.rs"]
mod rvt1;
#[cfg(feature = "server")]
pub(super) use resp::{pending_bulk, split_arguments};
#[cfg(feature = "server")]
pub(crate) fn redis_request(
    buf: &mut BytesMut,
    bulk_limit: usize,
) -> io::Result<Option<NamedRequest>> {
    resp::request::<true>(buf, bulk_limit)
}
#[cfg(feature = "server")]
pub(crate) const MAX_REDIS_BULK: usize = 512 << 20;
#[path = "wire/lookup.rs"]
mod lookup;
#[cfg(test)]
#[path = "wire/tests.rs"]
mod tests;

pub const MAX_FRAME: usize = 16 * 1024 * 1024;
pub const MAX_ARGS: usize = 4096;
pub const MAGIC: &[u8] = b"RVT\x01";

macro_rules! commands {
    (@name $op:ident) => { stringify!($op) };
    (@name $op:ident $name:literal) => { $name };
    ($($op:ident $(= $name:literal)?),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(u16)]
        pub enum Op { Unknown, $($op),+ }
        impl Op {
            pub const ALL: &'static [Self] = &[$(Self::$op),+];
            pub const fn name(self) -> &'static str {
                match self { Self::Unknown => "UNKNOWN", $(Self::$op => commands!(@name $op $($name)?)),+ }
            }
            pub fn parse(name: &[u8]) -> Self {
                lookup::parse(name)
            }
        }
    };
}
commands!(
    Ping,
    Get,
    Set,
    Del,
    Exists,
    Mget,
    Mset,
    Getdel,
    Incr,
    Incrby,
    Decr,
    Decrby,
    Expire,
    Pexpire,
    Ttl,
    Pttl,
    Persist,
    Type,
    Hset,
    Hget,
    Hdel,
    Hgetall,
    Hkeys,
    Hvals,
    Hmget,
    Hexists,
    Hlen,
    Sadd,
    Srem,
    Smembers,
    Sismember,
    Scard,
    Publish,
    Subscribe,
    Unsubscribe,
    Watch,
    Unwatch,
    Multi,
    Exec,
    Discard,
    Eval,
    Evalsha,
    Script,
    Hello,
    Auth,
    Client,
    Select,
    Quit,
    Echo,
    Dbsize,
    Time,
    Info,
    Command,
    Save,
    Setnx,
    Setex,
    Psetex,
    Unlink,
    Hsetnx,
    Hincrby,
    Getset,
    Msetnx,
    Strlen,
    Append,
    Rvrev,
    Rvchanges,
    Scan,
    Hscan,
    Sscan,
    Flushdb,
    Lastsave,
    Psubscribe,
    Punsubscribe,
    Pubsub,
    Pexpireat,
    Expireat,
    Pexpiretime,
    Expiretime,
    Keys,
    Hmset,
    Getex,
    Rvsnapshot,
    Lpush,
    Rpush,
    Lpushx,
    Rpushx,
    Lpop,
    Rpop,
    Lrange,
    Llen,
    Lindex,
    Lset,
    Ltrim,
    Lrem,
    Linsert,
    Lpos,
    Lmove,
    Rpoplpush,
    Blpop,
    Brpop,
    Blmove,
    Brpoplpush,
    Lmpop,
    Blmpop,
    Zadd,
    Zincrby,
    Zscore,
    Zmscore,
    Zcard,
    Zrank,
    Zrevrank,
    Zrange,
    Zrevrange,
    Zrangebyscore,
    Zrevrangebyscore,
    Zrangebylex,
    Zrevrangebylex,
    Zcount,
    Zlexcount,
    Zrem,
    Zremrangebyrank,
    Zremrangebyscore,
    Zremrangebylex,
    Zrangestore,
    Zpopmin,
    Zpopmax,
    Bzpopmin,
    Bzpopmax,
    Zunion,
    Zinter,
    Zdiff,
    Zunionstore,
    Zinterstore,
    Zdiffstore,
    Zintercard,
    Getrange,
    Setrange,
    Incrbyfloat,
    Hincrbyfloat,
    Hstrlen,
    Lcs,
    Sunion,
    Sinter,
    Sdiff,
    Sunionstore,
    Sinterstore,
    Sdiffstore,
    Sintercard,
    Smove,
    Smismember,
    Rename,
    Renamenx,
    Copy,
    Getbit,
    Setbit,
    Bitcount,
    Bitpos,
    Bitop,
    Bitfield,
    BitfieldRo = "BITFIELD_RO",
    Pfadd,
    Pfcount,
    Pfmerge,
    Zscan,
    Zrandmember,
    Zmpop,
    Bzmpop,
    Geoadd,
    Geopos,
    Geohash,
    Geodist,
    Geosearch,
    Geosearchstore,
    Georadius,
    Georadiusbymember,
    GeoradiusRo = "GEORADIUS_RO",
    GeoradiusbymemberRo = "GEORADIUSBYMEMBER_RO",
    Waitaof,
    Rvbackup,
    Flushall,
    Config,
    Slowlog,
    Latency,
    Monitor,
    Rvget,
    Rvcas,
    Rvlease,
    Rvvalidate,
    Xadd,
    Xlen,
    Xrange,
    Xrevrange,
    Xdel,
    Xtrim,
    Xsetid,
    Xgroup,
    Xinfo,
    Xread,
    Xreadgroup,
    Xack,
    Xpending,
    Xclaim,
    Xautoclaim,
    Xackdel,
    Xdelex,
    Sort,
    SortRo = "SORT_RO",
    Dump,
    Restore,
    Hexpire,
    Hpexpire,
    Hexpireat,
    Hpexpireat,
    Httl,
    Hpttl,
    Hexpiretime,
    Hpexpiretime,
    Hpersist,
    Hgetex,
    Hsetex,
    Hgetdel,
    Ssubscribe,
    Sunsubscribe,
    Spublish,
    Function,
    Fcall,
    FcallRo = "FCALL_RO",
    EvalRo = "EVAL_RO",
    EvalshaRo = "EVALSHA_RO",
    Memory,
    ObjectInfo = "OBJECT",
    Rvhotkeys,
    Rvbigkeys,
    Bgsave,
    Rvelemrev,
    Rvelemsnapshot,
    Rvelemchanges,
    Acl,
    Jsonget = "JSON.GET",
    Jsonset = "JSON.SET",
    Jsonmget = "JSON.MGET",
    Jsonmset = "JSON.MSET",
    Jsonmerge = "JSON.MERGE",
    Jsontype = "JSON.TYPE",
    Jsondel = "JSON.DEL",
    Jsonforget = "JSON.FORGET",
    Jsonclear = "JSON.CLEAR",
    Jsonnumincrby = "JSON.NUMINCRBY",
    Jsonnummultby = "JSON.NUMMULTBY",
    Jsonnumpowby = "JSON.NUMPOWBY",
    Jsontoggle = "JSON.TOGGLE",
    Jsonstrappend = "JSON.STRAPPEND",
    Jsonstrlen = "JSON.STRLEN",
    Jsonarrappend = "JSON.ARRAPPEND",
    Jsonarrinsert = "JSON.ARRINSERT",
    Jsonarrpop = "JSON.ARRPOP",
    Jsonarrtrim = "JSON.ARRTRIM",
    Jsonarrindex = "JSON.ARRINDEX",
    Jsonarrlen = "JSON.ARRLEN",
    Jsonobjkeys = "JSON.OBJKEYS",
    Jsonobjlen = "JSON.OBJLEN",
    Jsonresp = "JSON.RESP",
    Jsondebug = "JSON.DEBUG",
    Replicaof,
    Role,
    Wait,
    Rvrepl,
    Rvreplrev,
    Rvwaitrev,
    Rvwasm,
    Rvwcall,
    RvwcallRo = "RVWCALL_RO",
    Tscreate = "TS.CREATE",
    Tsalter = "TS.ALTER",
    Tsadd = "TS.ADD",
    Tsmadd = "TS.MADD",
    Tsincrby = "TS.INCRBY",
    Tsdecrby = "TS.DECRBY",
    Tsdel = "TS.DEL",
    Tsget = "TS.GET",
    Tsrange = "TS.RANGE",
    Tsrevrange = "TS.REVRANGE",
    Tsinfo = "TS.INFO",
    Tscreaterule = "TS.CREATERULE",
    Tsdeleterule = "TS.DELETERULE",
    Tsqueryindex = "TS.QUERYINDEX",
    Tsmget = "TS.MGET",
    Tsmrange = "TS.MRANGE",
    Tsmrevrange = "TS.MREVRANGE",
    Rvtrigger,
    Rvext,
    RvextRo = "RVEXT_RO",
    Rvextension,
    Bfreserve = "BF.RESERVE",
    Bfadd = "BF.ADD",
    Bfmadd = "BF.MADD",
    Bfexists = "BF.EXISTS",
    Bfmexists = "BF.MEXISTS",
    Bfinsert = "BF.INSERT",
    Bfcard = "BF.CARD",
    Bfinfo = "BF.INFO",
    Bfscandump = "BF.SCANDUMP",
    Bfloadchunk = "BF.LOADCHUNK",
    Cluster,
    Asking,
    Readonly,
    Readwrite,
    Rvcluster,
    Cmsinitbydim = "CMS.INITBYDIM",
    Cmsinitbyprob = "CMS.INITBYPROB",
    Cmsincrby = "CMS.INCRBY",
    Cmsquery = "CMS.QUERY",
    Cmsmerge = "CMS.MERGE",
    Cmsinfo = "CMS.INFO",
    Cfreserve = "CF.RESERVE",
    Cfadd = "CF.ADD",
    Cfaddnx = "CF.ADDNX",
    Cfexists = "CF.EXISTS",
    Cfmexists = "CF.MEXISTS",
    Cfcount = "CF.COUNT",
    Cfdel = "CF.DEL",
    Cfinsert = "CF.INSERT",
    Cfinsertnx = "CF.INSERTNX",
    Cfinfo = "CF.INFO",
    Cfscandump = "CF.SCANDUMP",
    Cfloadchunk = "CF.LOADCHUNK",
    Cfcompact = "CF.COMPACT",
    Topkreserve = "TOPK.RESERVE",
    Topkadd = "TOPK.ADD",
    Topkincrby = "TOPK.INCRBY",
    Topkcount = "TOPK.COUNT",
    Topkquery = "TOPK.QUERY",
    Topklist = "TOPK.LIST",
    Topkinfo = "TOPK.INFO",
    Tdigestcreate = "TDIGEST.CREATE",
    Tdigestreset = "TDIGEST.RESET",
    Tdigestadd = "TDIGEST.ADD",
    Tdigestmerge = "TDIGEST.MERGE",
    Tdigestmin = "TDIGEST.MIN",
    Tdigestmax = "TDIGEST.MAX",
    Tdigestinfo = "TDIGEST.INFO",
    Tdigestrank = "TDIGEST.RANK",
    Tdigestrevrank = "TDIGEST.REVRANK",
    Tdigestbyrank = "TDIGEST.BYRANK",
    Tdigestbyrevrank = "TDIGEST.BYREVRANK",
    Tdigestquantile = "TDIGEST.QUANTILE",
    Tdigestcdf = "TDIGEST.CDF",
    Tdigesttrimmedmean = "TDIGEST.TRIMMED_MEAN",
    Rvcrdt,
    Rvcrdtread,
    Rvcrdtpage,
    Spop,
    Srandmember,
    Hrandfield,
    Randomkey,
    Vadd = "VADD",
    Vrem = "VREM",
    Vsetattr = "VSETATTR",
    Vgetattr = "VGETATTR",
    Vcard = "VCARD",
    Vdim = "VDIM",
    Vinfo = "VINFO",
    Vemb = "VEMB",
    Vsim = "VSIM",
    Vlinks = "VLINKS",
    Vismember = "VISMEMBER",
    Vrandmember = "VRANDMEMBER",
    Vrange = "VRANGE",
    Ftcreate = "FT.CREATE",
    Ftalter = "FT.ALTER",
    Ftdropindex = "FT.DROPINDEX",
    Ftsearch = "FT.SEARCH",
    Ftinfo = "FT.INFO",
    Ftlist = "FT._LIST",
    Fttagvals = "FT.TAGVALS",
    Debug,
    Sync,
    Substr,
    Touch,
    Swapdb,
    Move,
    Pfdebug,
    Pfselftest,
    Bgrewriteaof,
    Module,
    Shutdown,
    Migrate,
    Reset,
    Replconf,
    RestoreAsking = "RESTORE-ASKING",
    Lolwut,
    Psync,
    Failover
);
#[derive(Clone, Debug)]
pub struct Request {
    pub op: Op,
    pub args: smallvec::SmallVec<[Bytes; 4]>,
}

#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) struct CommandCase(u64);

impl CommandCase {
    pub(crate) const UPPER: Self = Self(u64::MAX);
    pub(crate) fn capture(name: &[u8]) -> Self {
        Self(
            name.iter()
                .take(64)
                .enumerate()
                .fold(0, |bits, (index, b)| {
                    bits | (u64::from(b.is_ascii_uppercase()) << index)
                }),
        )
    }
    #[cfg(feature = "server")]
    pub(crate) fn name(self, op: Op) -> Bytes {
        let mut text = op.name().as_bytes().to_vec();
        for (index, ch) in text.iter_mut().enumerate() {
            if index < 64 && self.0 & (1 << index) == 0 {
                ch.make_ascii_lowercase();
            } else {
                ch.make_ascii_uppercase();
            }
        }
        text.into()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct NamedRequest {
    pub op: Op,
    pub args: smallvec::SmallVec<[Bytes; 4]>,
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub case: CommandCase,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Reply {
    Protocol(Box<Reply>, Box<Reply>),
    Attributed(Vec<(Reply, Reply)>, Box<Reply>),
    BlobError(Bytes),
    Chunked(Vec<Bytes>),
    Streamed(Box<Reply>),
    Simple(&'static str),
    Status(String),
    Error(String),
    Int(i64),
    Bool(bool),
    BigNumber(Bytes),
    Verbatim([u8; 3], Bytes),
    Double(f64),
    Scored(Vec<(Bytes, f64)>),
    Bulk(Bytes),
    Null,
    NullArray,
    Array(Vec<Reply>),
    Map(Vec<(Reply, Reply)>),
    Streams(Vec<(Reply, Reply)>),
    Set(Vec<Reply>),
    Push(Vec<Reply>),
}
impl Reply {
    pub fn error_message(&self) -> Option<std::borrow::Cow<'_, str>> {
        match self {
            Self::Error(s) => Some(s.as_str().into()),
            Self::BlobError(b) => Some(String::from_utf8_lossy(b)),
            Self::Attributed(_, inner) | Self::Streamed(inner) => inner.error_message(),
            _ => None,
        }
    }
    pub fn error(s: &str) -> Self {
        Self::Error(s.to_owned())
    }
    pub fn text(s: &'static str) -> Self {
        Self::Bulk(Bytes::from_static(s.as_bytes()))
    }
    pub fn ok() -> Self {
        Self::Simple("OK")
    }
}
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(feature = "server", derive(serde::Serialize, serde::Deserialize))]
pub enum Format {
    Resp2,
    Resp3,
    Native,
}
#[cold]
fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid or oversized request")
}

trait Arguments {
    const MIN_FIELD: usize;
    fn limit(named: bool) -> usize;
    fn field(buf: &[u8], pos: &mut usize, bulk_limit: usize) -> io::Result<Option<Range<usize>>>;
}

#[inline(always)]
fn payload<const N: usize>(
    buf: &[u8],
    pos: &mut usize,
    len: usize,
    trailer: &[u8; N],
    limit: usize,
) -> io::Result<Option<Range<usize>>> {
    if *pos > limit - N || len > limit - N - *pos {
        return Err(invalid("invalid bulk length"));
    }
    let end = *pos + len;
    let next = end + N;
    if buf.len() < next {
        return Ok(None);
    }
    if &buf[end..next] != trailer {
        return Err(bad());
    }
    let range = *pos..end;
    *pos = next;
    Ok(Some(range))
}

pub(crate) struct StringFrame {
    pub(crate) key: Range<usize>,
    pub(crate) value: Option<Range<usize>>,
    pub(crate) end: usize,
}

impl StringFrame {
    pub(crate) fn take(self, buf: &mut BytesMut) -> Request {
        match self.value {
            Some(value) => {
                let [key, value] = take_string_pair(buf, self.end, self.key, value);
                Request {
                    op: Op::Set,
                    args: smallvec::smallvec![key, value],
                }
            }
            None => Request {
                op: Op::Get,
                args: smallvec::smallvec![last_field(buf.split_to(self.end).freeze(), self.key)],
            },
        }
    }
}

#[inline]
pub(crate) fn take_string_pair(
    buf: &mut BytesMut,
    end: usize,
    key: Range<usize>,
    value: Range<usize>,
) -> [Bytes; 2] {
    let frame = buf.split_to(end).freeze();
    let key = if frame.len() >= 65536 && key.len() <= frame.len() / 16 {
        // A short key can outlive a replaced large value.
        Bytes::copy_from_slice(&frame[key])
    } else {
        frame.slice(key)
    };
    [key, last_field(frame, value)]
}

#[inline]
fn last_field(mut frame: Bytes, field: Range<usize>) -> Bytes {
    if field.is_empty() {
        return Bytes::new();
    }
    frame.truncate(field.end);
    frame.advance(field.start);
    frame
}

#[inline]
fn string_fields<A: Arguments>(
    input: &[u8],
    mut pos: usize,
    set: bool,
) -> io::Result<Option<StringFrame>> {
    let Some(key) = A::field(input, &mut pos, MAX_FRAME)? else {
        return Ok(None);
    };
    let value = if set {
        let Some(value) = A::field(input, &mut pos, MAX_FRAME)? else {
            return Ok(None);
        };
        Some(value)
    } else {
        None
    };
    Ok(Some(StringFrame {
        key,
        value,
        end: pos,
    }))
}

#[inline]
pub(crate) fn string_frame(input: &[u8], native: bool) -> io::Result<Option<StringFrame>> {
    if native {
        rvt1::string_frame(input)
    } else {
        resp::string_frame(input)
    }
}

fn framed<A: Arguments>(
    buf: &mut BytesMut,
    mut pos: usize,
    argc: usize,
    mut op: Op,
    named: bool,
    implicit: CommandCase,
    bulk_limit: usize,
) -> io::Result<Option<NamedRequest>> {
    if argc > A::limit(named) || named && argc == 0 {
        return Err(invalid("invalid multibulk length"));
    }
    let command = if named {
        let Some(range) = A::field(buf, &mut pos, bulk_limit)? else {
            return Ok(None);
        };
        Some(range)
    } else {
        None
    };
    let count = argc - usize::from(named);
    let capacity = count
        .saturating_sub(1)
        .min((buf.len() - pos) / A::MIN_FIELD);
    let mut ranges = smallvec::SmallVec::<[(u32, u32); 4]>::with_capacity(capacity);
    for _ in 1..count {
        let Some(range) = A::field(buf, &mut pos, bulk_limit)? else {
            return Ok(None);
        };
        ranges.push((range.start as u32, range.end as u32));
    }
    let last = if count > 0 {
        let Some(range) = A::field(buf, &mut pos, bulk_limit)? else {
            return Ok(None);
        };
        Some(range)
    } else {
        None
    };
    let case = command
        .as_ref()
        .map_or(implicit, |r| CommandCase::capture(&buf[r.clone()]));
    let extension = command.filter(|r| {
        let name = &buf[r.clone()];
        op = Op::parse(name);
        op == Op::Unknown && name.contains(&b'.')
    });
    let frame = buf.split_to(pos).freeze();
    let prefix = last
        .as_ref()
        .filter(|r| {
            frame.len() >= 65536
                && r.start <= frame.len() / 16
                && (count > 1 || extension.is_some())
        })
        .map(|r| Bytes::copy_from_slice(&frame[..r.start]));
    let head = prefix.as_ref().unwrap_or(&frame);
    let mut args = smallvec::SmallVec::with_capacity(count + usize::from(extension.is_some()));
    if let Some(r) = extension {
        op = Op::Rvextension;
        args.push(head.slice(r));
    }
    args.extend(
        ranges
            .iter()
            .map(|&(start, end)| head.slice(start as usize..end as usize)),
    );
    if let Some(r) = last {
        args.push(last_field(frame, r));
    }
    Ok(Some(NamedRequest { op, args, case }))
}

pub fn request(buf: &mut BytesMut, native: bool) -> io::Result<Option<Request>> {
    Ok(request_named(buf, native)?.map(|r| Request {
        op: r.op,
        args: r.args,
    }))
}

pub(crate) fn request_named(buf: &mut BytesMut, native: bool) -> io::Result<Option<NamedRequest>> {
    if let Some(frame) = string_frame(buf, native)? {
        let case = if native {
            CommandCase::UPPER
        } else {
            CommandCase::capture(&buf[8..11])
        };
        let r = frame.take(buf);
        return Ok(Some(NamedRequest {
            op: r.op,
            args: r.args,
            case,
        }));
    }
    general_request(buf, native)
}

pub(crate) fn general_request(
    buf: &mut BytesMut,
    native: bool,
) -> io::Result<Option<NamedRequest>> {
    if native {
        rvt1::request(buf)
    } else {
        resp::request::<false>(buf, MAX_FRAME)
    }
}

pub(crate) fn bulk(out: &mut Vec<u8>, format: Format, data: &[u8]) {
    match format {
        Format::Native => rvt1::bytes(out, 4, data),
        Format::Resp2 | Format::Resp3 => resp::bulk(out, data),
    }
}

fn fits(reply: &Reply, remaining: &mut usize) -> bool {
    let size = match reply {
        Reply::Simple(s) => s.len(),
        Reply::Error(s) | Reply::Status(s) => s.len(),
        Reply::Chunked(chunks) => chunks
            .iter()
            .fold(0usize, |n, v| n.saturating_add(v.len()).saturating_add(24)),
        Reply::BlobError(value)
        | Reply::Bulk(value)
        | Reply::BigNumber(value)
        | Reply::Verbatim(_, value) => value.len(),
        Reply::Scored(items) => items.iter().fold(0usize, |n, (m, _)| {
            n.saturating_add(m.len()).saturating_add(80)
        }),
        _ => 0,
    };
    let Some(left) = remaining.checked_sub(size.saturating_add(24)) else {
        return false;
    };
    *remaining = left;
    match reply {
        Reply::Attributed(attrs, v) => {
            attrs
                .iter()
                .all(|(k, item)| fits(k, remaining) && fits(item, remaining))
                && fits(v, remaining)
        }
        Reply::Streamed(v) => fits(v, remaining),
        Reply::Protocol(two, three) => {
            let mut other = *remaining;
            let ok = fits(two, remaining) && fits(three, &mut other);
            *remaining = (*remaining).min(other);
            ok
        }
        Reply::Array(items) | Reply::Set(items) | Reply::Push(items) => {
            items.iter().all(|v| fits(v, remaining))
        }
        Reply::Map(items) | Reply::Streams(items) => items
            .iter()
            .all(|(k, v)| fits(k, remaining) && fits(v, remaining)),
        _ => true,
    }
}
pub(crate) fn double_text(value: f64) -> String {
    if value != 0.0 && value.fract() == 0.0 && value.abs() <= (1u64 << 62) as f64 {
        return (value as i64).to_string();
    }
    shortest_double(value)
}

pub(crate) fn shortest_double(value: f64) -> String {
    if !value.is_finite() || value == 0.0 {
        return value.to_string().to_ascii_lowercase();
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let digits = mantissa.bytes().filter(u8::is_ascii_digit).count() as i32;
    let exponent: i32 = exponent.parse().unwrap();
    let scale = exponent + 1 - digits;
    if (0..=7).contains(&scale) || scale < 0 && (scale >= -6 || exponent.abs() < 4) {
        value.to_string()
    } else {
        format!("{mantissa}e{exponent:+}")
    }
}

#[inline]
pub(crate) fn ok(format: Format, out: &mut Vec<u8>) {
    out.extend_from_slice(if format == Format::Native {
        rvt1::OK
    } else {
        resp::OK
    });
}

pub fn encode(reply: &Reply, format: Format, out: &mut Vec<u8>) {
    encode_bounded::<{ 64 << 20 }>(reply, format, out);
}

#[cfg(feature = "server")]
pub(crate) fn encode_large(reply: &Reply, format: Format, out: &mut Vec<u8>) {
    debug_assert!(format != Format::Native);
    encode_bounded::<{ 1 << 30 }>(reply, format, out);
}

fn encode_bounded<const LIMIT: usize>(reply: &Reply, format: Format, out: &mut Vec<u8>) {
    match reply {
        Reply::Simple("OK") => {
            ok(format, out);
            return;
        }
        Reply::Bulk(value) if value.len() <= LIMIT - 24 => {
            bulk(out, format, value);
            return;
        }
        _ => {}
    }
    let mut remaining = LIMIT;
    if fits(reply, &mut remaining) {
        encode_reply(reply, format, out);
    } else {
        encode_reply(
            &Reply::error("ERR response exceeds size limit"),
            format,
            out,
        );
    }
}
fn encode_reply(reply: &Reply, format: Format, out: &mut Vec<u8>) {
    match format {
        Format::Native => rvt1::encode(reply, out),
        Format::Resp2 => resp::encode::<false>(reply, out),
        Format::Resp3 => resp::encode::<true>(reply, out),
    }
}

fn elements(items: &[Reply], out: &mut Vec<u8>, encode: impl Fn(&Reply, &mut Vec<u8>)) {
    for item in items {
        encode(item, out);
    }
}

fn pairs(
    entries: &[(Reply, Reply)],
    out: &mut Vec<u8>,
    pair_header: &[u8],
    encode: impl Fn(&Reply, &mut Vec<u8>),
) {
    for (key, value) in entries {
        out.extend_from_slice(pair_header);
        encode(key, out);
        encode(value, out);
    }
}

fn chunk_data(items: &[Bytes], out: &mut Vec<u8>) {
    for chunk in items {
        out.extend_from_slice(chunk);
    }
}
