use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io;
use std::ops::Range;

#[path = "wire/aggregate.rs"]
mod aggregate;
#[path = "wire/inline.rs"]
mod inline;
pub(super) use inline::split_arguments;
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
    Pfselftest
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
#[cold]
fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid or oversized request")
}
#[inline(always)]
fn decimal(buf: &[u8], pos: &mut usize, prefix: u8) -> io::Result<Option<usize>> {
    let Some((&marker, body)) = buf[*pos..].split_first() else {
        return Ok(None);
    };
    if marker != prefix {
        let got = char::from(marker);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected '{}', got '{}'",
                char::from(prefix),
                got.escape_default()
            ),
        ));
    }
    if let Some(&[a, b, c, d, e]) = body.first_chunk() {
        let x = a.wrapping_sub(b'0');
        let y = b.wrapping_sub(b'0');
        let z = c.wrapping_sub(b'0');
        if (x < 10) & (y < 10) & ([c, d] == *b"\r\n") {
            *pos += 5;
            return Ok(Some(usize::from(x * 10 + y)));
        }
        if (x < 10) & ([b, c] == *b"\r\n") {
            *pos += 4;
            return Ok(Some(usize::from(x)));
        }
        if (x < 10) & (y < 10) & (z < 10) & ([d, e] == *b"\r\n") {
            *pos += 6;
            return Ok(Some(usize::from(x) * 100 + usize::from(y * 10 + z)));
        }
    }
    long_decimal(body, pos).map_err(|_| {
        invalid(if prefix == b'*' {
            "invalid multibulk length"
        } else {
            "invalid bulk length"
        })
    })
}

#[cold]
fn long_decimal(body: &[u8], pos: &mut usize) -> io::Result<Option<usize>> {
    let Some(end) = body.iter().take(13).position(|b| *b == b'\r') else {
        return if body.len() > 12 {
            Err(bad())
        } else {
            Ok(None)
        };
    };
    let Some(&lf) = body.get(end + 1) else {
        return Ok(None);
    };
    if lf != b'\n' || end == 0 {
        return Err(bad());
    }
    let mut size = 0u64;
    for &byte in &body[..end] {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return Err(bad());
        }
        size = size * 10 + u64::from(digit);
    }
    *pos += end + 3;
    Ok(Some(usize::try_from(size).map_err(|_| bad())?))
}

#[inline(always)]
fn field<const NATIVE: bool>(buf: &[u8], pos: &mut usize) -> io::Result<Option<Range<usize>>> {
    let n = if NATIVE {
        let Some(header) = buf[*pos..].first_chunk::<4>() else {
            return Ok(None);
        };
        *pos += 4;
        u32::from_be_bytes(*header) as usize
    } else {
        let Some(n) = decimal(buf, pos, b'$')? else {
            return Ok(None);
        };
        n
    };
    let tail = if NATIVE { 0 } else { 2 };
    if *pos > MAX_FRAME - tail || n > MAX_FRAME - tail - *pos {
        return Err(invalid("invalid bulk length"));
    }
    let end = *pos + n;
    let next = end + tail;
    if buf.len() < next {
        return Ok(None);
    }
    if !NATIVE && &buf[end..next] != b"\r\n" {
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
    [frame.slice(key), last_field(frame, value)]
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
fn string_fields<const NATIVE: bool>(
    input: &[u8],
    mut pos: usize,
    set: bool,
) -> io::Result<Option<StringFrame>> {
    let Some(key) = field::<NATIVE>(input, &mut pos)? else {
        return Ok(None);
    };
    let value = if set {
        let Some(value) = field::<NATIVE>(input, &mut pos)? else {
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
        return match input.first_chunk::<3>() {
            Some(&[op, 0, 1]) if op == Op::Get as u8 => string_fields::<true>(input, 3, false),
            Some(&[op, 0, 2]) if op == Op::Set as u8 => string_fields::<true>(input, 3, true),
            _ => Ok(None),
        };
    }
    let Some(h) = input.first_chunk::<13>() else {
        return Ok(None);
    };
    let prefix = u64::from_le_bytes(h[..8].try_into().unwrap());
    let case_bits = u64::from_le_bytes([0, 0, 0, 32, 32, 32, 0, 0]);
    let command = u64::from_le_bytes(h[5..].try_into().unwrap()) | case_bits;
    let get = (prefix == u64::from_le_bytes(*b"*2\r\n$3\r\n"))
        & (command == u64::from_le_bytes(*b"3\r\nget\r\n"));
    let set = (prefix == u64::from_le_bytes(*b"*3\r\n$3\r\n"))
        & (command == u64::from_le_bytes(*b"3\r\nset\r\n"));
    if get | set {
        string_fields::<false>(input, 13, set)
    } else {
        Ok(None)
    }
}

fn framed<const NATIVE: bool>(
    buf: &mut BytesMut,
    mut pos: usize,
    argc: usize,
    mut op: Op,
    named: bool,
) -> io::Result<Option<Request>> {
    let max_args = if NATIVE {
        MAX_ARGS + usize::from(named)
    } else {
        1 << 20
    };
    if argc > max_args || named && argc == 0 {
        return Err(invalid("invalid multibulk length"));
    }
    let command = if named {
        let Some(range) = field::<NATIVE>(buf, &mut pos)? else {
            return Ok(None);
        };
        Some(range)
    } else {
        None
    };
    let count = argc - usize::from(named);
    let minimum = if NATIVE { 4 } else { 6 };
    let capacity = count.saturating_sub(1).min((buf.len() - pos) / minimum);
    let mut ranges = smallvec::SmallVec::<[(u32, u32); 4]>::with_capacity(capacity);
    for _ in 1..count {
        let Some(range) = field::<NATIVE>(buf, &mut pos)? else {
            return Ok(None);
        };
        ranges.push((range.start as u32, range.end as u32));
    }
    let last = if count > 0 {
        let Some(range) = field::<NATIVE>(buf, &mut pos)? else {
            return Ok(None);
        };
        Some(range)
    } else {
        None
    };
    let extension = command.filter(|r| {
        let name = &buf[r.clone()];
        op = Op::parse(name);
        op == Op::Unknown && name.contains(&b'.')
    });
    let frame = buf.split_to(pos).freeze();
    let mut args = smallvec::SmallVec::with_capacity(count + usize::from(extension.is_some()));
    if let Some(r) = extension {
        op = Op::Rvextension;
        args.push(frame.slice(r));
    }
    args.extend(
        ranges
            .iter()
            .map(|&(start, end)| frame.slice(start as usize..end as usize)),
    );
    if let Some(r) = last {
        args.push(last_field(frame, r));
    }
    Ok(Some(Request { op, args }))
}

pub fn request(buf: &mut BytesMut, native: bool) -> io::Result<Option<Request>> {
    if let Some(frame) = string_frame(buf, native)? {
        return Ok(Some(frame.take(buf)));
    }
    general_request(buf, native)
}

pub(crate) fn general_request(buf: &mut BytesMut, native: bool) -> io::Result<Option<Request>> {
    if native {
        let Some(&[code, high, low]) = buf.first_chunk() else {
            return Ok(None);
        };
        let argc = u16::from_be_bytes([high, low]) as usize;
        let op = Op::ALL
            .get(code.wrapping_sub(1) as usize)
            .copied()
            .unwrap_or(Op::Unknown);
        return framed::<true>(buf, 3, argc, op, code == 0);
    }
    if let Some(header) = buf.first_chunk::<13>()
        && matches!(&header[..2], b"*2" | b"*3")
        && &header[2..8] == b"\r\n$3\r\n"
        && &header[11..] == b"\r\n"
    {
        let op = Op::parse(&header[8..11]);
        if op != Op::Unknown {
            let arguments = usize::from(header[1] - b'1');
            return framed::<false>(buf, header.len(), arguments, op, false);
        }
    }
    loop {
        match buf.first() {
            None => return Ok(None),
            Some(b'*') => {
                if buf.starts_with(b"*0\r\n") {
                    buf.advance(4);
                } else if buf.starts_with(b"*-") {
                    let Some(end) = buf.iter().take(24).position(|b| *b == b'\n') else {
                        return if buf.len() < 24 {
                            Ok(None)
                        } else {
                            Err(invalid("invalid multibulk length"))
                        };
                    };
                    if end < 4
                        || buf[end - 1] != b'\r'
                        || buf[2] == b'0'
                        || std::str::from_utf8(&buf[1..end - 1])
                            .ok()
                            .is_none_or(|s| s.parse::<i64>().is_err())
                    {
                        return Err(invalid("invalid multibulk length"));
                    }
                    buf.advance(end + 1);
                } else {
                    let mut pos = 0;
                    let Some(argc) = decimal(buf, &mut pos, b'*')? else {
                        return Ok(None);
                    };
                    return framed::<false>(buf, pos, argc, Op::Unknown, true);
                }
            }
            Some(ch) if ch.is_ascii_whitespace() => {
                let before = buf.len();
                inline::skip_empty(buf);
                if buf.len() == before {
                    break;
                }
            }
            _ => break,
        }
    }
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
    inline::parse(line).map(Some)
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
    if (0..10).contains(&n) {
        out.extend_from_slice(&[marker, b'0' + n as u8, b'\r', b'\n']);
    } else if (10..100).contains(&n) {
        let n = n as u8;
        out.extend_from_slice(&[marker, b'0' + n / 10, b'0' + n % 10, b'\r', b'\n']);
    } else if (100..1000).contains(&n) {
        let n = n as u16;
        out.extend_from_slice(&[
            marker,
            b'0' + (n / 100) as u8,
            b'0' + (n / 10 % 10) as u8,
            b'0' + (n % 10) as u8,
            b'\r',
            b'\n',
        ]);
    } else {
        out.push(marker);
        out.extend_from_slice(itoa::Buffer::new().format(n).as_bytes());
        out.extend_from_slice(b"\r\n");
    }
}
fn native_bytes(out: &mut Vec<u8>, tag: u8, data: &[u8]) {
    let [a, b, c, d] = (data.len() as u32).to_be_bytes();
    out.reserve(5 + data.len());
    out.extend_from_slice(&[tag, a, b, c, d]);
    out.extend_from_slice(data);
}

pub(crate) fn bulk(out: &mut Vec<u8>, format: Format, data: &[u8]) {
    if format == Format::Native {
        native_bytes(out, 4, data);
    } else {
        out.reserve(data.len() + 15);
        line(out, b'$', data.len() as i64);
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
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
#[inline]
pub(crate) fn ok(format: Format, out: &mut Vec<u8>) {
    out.extend_from_slice(if format == Format::Native {
        b"\x01\0\0\0\x02OK"
    } else {
        b"+OK\r\n"
    });
}
pub fn encode(reply: &Reply, format: Format, out: &mut Vec<u8>) {
    const LIMIT: usize = 64 * 1024 * 1024;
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
        Bulk(b) => bulk(out, format, b),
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
