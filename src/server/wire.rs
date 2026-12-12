use bytes::{BufMut, Bytes, BytesMut};
use std::io;
use std::ops::Range;

#[path = "wire/aggregate.rs"]
mod aggregate;
#[path = "wire/inline.rs"]
mod inline;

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
            pub fn name(self) -> &'static str {
                match self { Self::Unknown => "UNKNOWN", $(Self::$op => commands!(@name $op $($name)?)),+ }
            }
            pub fn parse(name: &[u8]) -> Self {
                if name.eq_ignore_ascii_case(b"SLAVEOF") {return Self::Replicaof;}
                $(if name.eq_ignore_ascii_case(commands!(@name $op $($name)?).as_bytes()) {return Self::$op;})+
                Self::Unknown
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
    Fttagvals = "FT.TAGVALS"
);
#[derive(Clone, Debug)]
pub struct Request {
    pub op: Op,
    pub args: smallvec::SmallVec<[Bytes; 4]>,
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
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid or oversized request")
}
fn decimal(buf: &[u8], pos: &mut usize, prefix: u8) -> io::Result<Option<usize>> {
    if buf.get(*pos).is_none() {
        return Ok(None);
    }
    if buf[*pos] != prefix {
        return Err(bad());
    }
    let start = *pos + 1;
    let Some(len) = buf[start..].iter().take(13).position(|b| *b == b'\r') else {
        return if buf.len() - start > 12 {
            Err(bad())
        } else {
            Ok(None)
        };
    };
    let end = start + len;
    if end + 1 >= buf.len() {
        return Ok(None);
    }
    if buf[end + 1] != b'\n' || len == 0 || !buf[start..end].iter().all(u8::is_ascii_digit) {
        return Err(bad());
    }
    *pos = end + 2;
    Ok(Some(
        std::str::from_utf8(&buf[start..end])
            .unwrap()
            .parse()
            .map_err(|_| bad())?,
    ))
}
pub fn request(buf: &mut BytesMut, native: bool) -> io::Result<Option<Request>> {
    if !native {
        loop {
            inline::skip_empty(buf);
            let skip = [b"*0\r\n".as_slice(), b"*-1\r\n"]
                .into_iter()
                .find(|prefix| buf.starts_with(prefix));
            if let Some(prefix) = skip {
                let _ = buf.split_to(prefix.len());
            } else {
                break;
            }
        }
    }
    if buf.is_empty() {
        return Ok(None);
    }
    let named = !native || buf[0] == 0;
    let (mut pos, argc, op) = if native {
        if buf.len() < 3 {
            return Ok(None);
        }
        (
            3,
            u16::from_be_bytes([buf[1], buf[2]]) as usize,
            Op::ALL
                .get(buf[0].wrapping_sub(1) as usize)
                .copied()
                .unwrap_or(Op::Unknown),
        )
    } else if buf[0] == b'*' {
        let mut p = 0;
        let Some(count) = decimal(buf, &mut p, b'*')? else {
            return Ok(None);
        };
        if count == 0 {
            return Err(bad());
        }
        (p, count, Op::Unknown)
    } else {
        let Some(end) = buf
            .iter()
            .take(inline::MAX_LINE + 1)
            .position(|b| *b == b'\n')
        else {
            return if buf.len() > inline::MAX_LINE {
                Err(bad())
            } else {
                Ok(None)
            };
        };
        let line = buf.split_to(end + 1).freeze();
        return inline::parse(line).map(Some);
    };
    if argc > MAX_ARGS + usize::from(native && named) || named && argc == 0 {
        return Err(bad());
    }
    let mut ranges: smallvec::SmallVec<[Range<usize>; 4]> = smallvec::SmallVec::new();
    for _ in 0..argc {
        let n = if native {
            let Some(b) = buf.get(pos..pos + 4) else {
                return Ok(None);
            };
            pos += 4;
            u32::from_be_bytes(b.try_into().unwrap()) as usize
        } else {
            let Some(n) = decimal(buf, &mut pos, b'$')? else {
                return Ok(None);
            };
            n
        };
        let end = pos
            .checked_add(n)
            .filter(|&end| end <= MAX_FRAME)
            .ok_or_else(bad)?;
        let next = end + if native { 0 } else { 2 };
        if next > MAX_FRAME {
            return Err(bad());
        }
        if buf.len() < next {
            return Ok(None);
        }
        if !native && &buf[end..next] != b"\r\n" {
            return Err(bad());
        }
        ranges.push(pos..end);
        pos = next;
    }
    let frame = buf.split_to(pos).freeze();
    let mut values = ranges.into_iter().map(|r| frame.slice(r));
    if named {
        return Ok(Some(named_request(values.next().unwrap(), values)));
    }
    Ok(Some(Request {
        op,
        args: values.collect(),
    }))
}
fn named_request(command: Bytes, args: impl Iterator<Item = Bytes>) -> Request {
    let op = Op::parse(&command);
    if op == Op::Unknown && command.contains(&b'.') {
        Request {
            op: Op::Rvextension,
            args: std::iter::once(command).chain(args).collect(),
        }
    } else {
        Request {
            op,
            args: args.collect(),
        }
    }
}
fn line(out: &mut Vec<u8>, marker: u8, n: i64) {
    out.push(marker);
    out.extend_from_slice(itoa::Buffer::new().format(n).as_bytes());
    out.extend_from_slice(b"\r\n");
}
fn native_bytes(out: &mut Vec<u8>, tag: u8, b: &[u8]) {
    out.push(tag);
    out.put_u32(b.len() as u32);
    out.extend_from_slice(b);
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
    if !value.is_finite() || value == 0.0 {
        return value.to_string().to_ascii_lowercase();
    }
    if value.fract() == 0.0 && value.abs() <= (1u64 << 62) as f64 {
        return (value as i64).to_string();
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
pub fn encode(reply: &Reply, format: Format, out: &mut Vec<u8>) {
    if fits(reply, &mut (64 * 1024 * 1024)) {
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
    use Reply::*;
    let native = format == Format::Native;
    match reply {
        Attributed(attrs, value) => {
            if format == Format::Resp3 {
                line(out, b'|', attrs.len() as i64);
                for (key, item) in attrs {
                    encode_reply(key, format, out);
                    encode_reply(item, format, out);
                }
            }
            encode_reply(value, format, out);
        }
        BlobError(b) => aggregate::blob_error(b, format, out),
        Chunked(chunks) => aggregate::chunks(chunks, format, out),
        Streamed(value) => aggregate::streamed(value, format, out),
        Protocol(two, three) => encode_reply(
            if format == Format::Resp2 { two } else { three },
            format,
            out,
        ),
        Simple(s) if native => native_bytes(out, 1, s.as_bytes()),
        Status(s) if native => native_bytes(out, 1, s.as_bytes()),
        Error(s) if native => native_bytes(out, 2, s.as_bytes()),
        Int(n) if native => {
            out.push(3);
            out.put_i64(*n);
        }
        Double(n) => {
            let number = double_text(*n);
            if format == Format::Resp3 {
                out.push(b',');
                out.extend_from_slice(number.as_bytes());
                out.extend_from_slice(b"\r\n");
            } else {
                encode_reply(&Bulk(number.into()), format, out);
            }
        }
        Scored(items) => {
            let flat = format == Format::Resp2;
            if native {
                out.push(5);
                out.put_u32(items.len() as u32);
            } else {
                line(out, b'*', (items.len() * if flat { 2 } else { 1 }) as i64);
            }
            for (member, score) in items {
                if native {
                    out.push(5);
                    out.put_u32(2);
                } else if !flat {
                    line(out, b'*', 2);
                }
                encode_reply(&Bulk(member.clone()), format, out);
                encode_reply(&Double(*score), format, out);
            }
        }
        Bulk(b) if native => native_bytes(out, 4, b),
        Bool(b) if format == Format::Resp3 => {
            out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" })
        }
        Bool(b) => encode_reply(&Int(i64::from(*b)), format, out),
        BigNumber(value) if format == Format::Resp3 => {
            out.push(b'(');
            out.extend_from_slice(value);
            out.extend_from_slice(b"\r\n");
        }
        Verbatim(tag, value) if format == Format::Resp3 => {
            line(out, b'=', (value.len() + 4) as i64);
            out.extend_from_slice(tag);
            out.push(b':');
            out.extend_from_slice(value);
            out.extend_from_slice(b"\r\n");
        }
        BigNumber(value) | Verbatim(_, value) => encode_reply(&Bulk(value.clone()), format, out),
        Null | NullArray if native => out.push(0),
        Simple(s) => {
            out.push(b'+');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        Status(s) => {
            out.push(b'+');
            out.extend(
                s.bytes()
                    .map(|b| if matches!(b, b'\r' | b'\n') { b' ' } else { b }),
            );
            out.extend_from_slice(b"\r\n");
        }
        Error(s) => {
            out.push(b'-');
            out.extend(
                s.bytes()
                    .map(|b| if matches!(b, b'\r' | b'\n') { b' ' } else { b }),
            );
            out.extend_from_slice(b"\r\n");
        }
        Int(n) => line(out, b':', *n),
        Bulk(b) => {
            line(out, b'$', b.len() as i64);
            out.extend_from_slice(b);
            out.extend_from_slice(b"\r\n");
        }
        Null | NullArray => out.extend_from_slice(if format == Format::Resp3 {
            b"_\r\n"
        } else if matches!(reply, NullArray) {
            b"*-1\r\n"
        } else {
            b"$-1\r\n"
        }),
        Map(pairs) | Streams(pairs) => {
            let nested = format == Format::Resp2 && matches!(reply, Streams(_));
            if native {
                out.push(6);
                out.put_u32(pairs.len() as u32);
            } else if format == Format::Resp3 {
                line(out, b'%', pairs.len() as i64);
            } else {
                line(out, b'*', (pairs.len() * if nested { 1 } else { 2 }) as i64);
            }
            for (k, v) in pairs {
                if nested {
                    line(out, b'*', 2);
                }
                encode_reply(k, format, out);
                encode_reply(v, format, out);
            }
        }
        Array(items) | Set(items) | Push(items) => {
            if native {
                out.push(match reply {
                    Set(_) => 7,
                    Push(_) => 8,
                    _ => 5,
                });
                out.put_u32(items.len() as u32);
            } else {
                let marker = if format == Format::Resp3 {
                    match reply {
                        Set(_) => b'~',
                        Push(_) => b'>',
                        _ => b'*',
                    }
                } else {
                    b'*'
                };
                line(out, marker, items.len() as i64);
            }
            for item in items {
                encode_reply(item, format, out);
            }
        }
    }
}
