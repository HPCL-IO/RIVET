use super::{
    ARITY, Db, HashFields, Members, Object, Op, Reply, Result as CommandResult, SYNTAX, eq,
    integer, sorted::SortedSet,
};
use crate::server::{Config, Engine, persist};
use bytes::Bytes;
use imbl::Vector;
use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Write},
    path::Path,
};

mod encoding;
mod hash_fields;
mod json;
mod module;
pub(in crate::server::db) mod packed;
mod search;
mod series;
mod sketch;
mod vector;
use encoding::{CheckedIo, crc64};
pub(in crate::server::db) use encoding::{Reader, write_len, write_number, write_string};

fn version_for(object: &Object) -> u16 {
    match object {
        Object::HashWithExpiry(_) => 12,
        Object::Stream(s) => match s.rdb_kind() {
            15 => 9,
            19 => 10,
            _ => 11,
        },
        _ => 9,
    }
}
const OBJECT_LIMIT: usize = 256 * 1024 * 1024;
const RESTORE_LIMIT: usize = 64 * 1024 * 1024;

pub(in crate::server::db) fn invalid(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn object_type(object: &Object) -> io::Result<u8> {
    #[allow(unreachable_patterns)]
    match object {
        Object::String(_) => Ok(0),
        Object::List(_) => Ok(1),
        Object::Set(Members::Int(_)) => Ok(11),
        Object::Set(_) => Ok(2),
        Object::Hash(_) => Ok(4),
        Object::HashWithExpiry(_) => Ok(24),
        Object::Stream(s) => Ok(s.rdb_kind()),
        Object::Sorted(_) => Ok(5),
        Object::Json(_) | Object::Series(_) | Object::Sketch(_) | Object::Vector(_) => Ok(7),
        _ => Err(invalid("unsupported object type in RDB export")),
    }
}

fn encode(out: &mut impl Write, key: &Bytes, value: &Object, full: bool) -> io::Result<()> {
    #[allow(unreachable_patterns)]
    match value {
        Object::String(s) => write_string(out, &s.read().map_err(io::Error::other)?),
        Object::Json(doc) => json::encode(out, doc),
        Object::Stream(s) => s.write_rdb(out),
        Object::HashWithExpiry(hash) => hash_fields::encode(out, hash),
        Object::Series(s) => series::encode(out, key, s, full),
        Object::Sketch(s) => sketch::encode(out, s),
        Object::Vector(s) => vector::encode(out, s),
        Object::List(list) => {
            write_len(out, list.len())?;
            for item in list.iter() {
                write_string(out, &item.read().map_err(io::Error::other)?)?;
            }
            Ok(())
        }
        Object::Set(Members::Int(set)) => write_string(out, &set.raw()),
        Object::Set(set) => {
            write_len(out, set.len())?;
            for item in set.iter() {
                write_string(out, &item)?;
            }
            Ok(())
        }
        Object::Hash(hash) => {
            write_len(out, hash.len())?;
            for (field, value) in hash.iter() {
                write_string(out, &field)?;
                write_string(out, &value)?;
            }
            Ok(())
        }
        Object::Sorted(set) => {
            let set = set.expanded();
            write_len(out, set.order.len())?;
            for (member, score) in set.order.iter().rev() {
                write_string(out, member)?;
                out.write_all(&score.to_le_bytes())?;
            }
            Ok(())
        }
        _ => Err(invalid("unsupported object type in RDB export")),
    }
}

fn decimal_score(bytes: &[u8]) -> io::Result<f64> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| !v.is_nan())
        .ok_or_else(|| invalid("invalid RDB sorted set score"))
}

fn sorted_insert(set: &mut SortedSet, member: Bytes, score: f64) -> io::Result<()> {
    if score.is_nan() || set.scores.contains_key(&member) {
        return Err(invalid("invalid RDB sorted set entry"));
    }
    set.put(member, score);
    Ok(())
}

impl<R: Read> Reader<R> {
    fn module(&mut self) -> io::Result<Object> {
        if self.byte()? != 129 {
            return Err(invalid("unknown module encoding"));
        }
        let id = u64::from_be_bytes(self.fixed()?);
        if id == vector::TYPE {
            return vector::decode(self);
        }
        if matches!(
            id,
            sketch::BLOOM | sketch::CMS | sketch::CF | sketch::TOPK | sketch::DIGEST
        ) {
            return sketch::decode(self, id);
        }
        if id >> 10 == series::MODULE >> 10 {
            return series::decode(self, id & 1023);
        }
        json::decode(self, id)
    }
    fn decode(&mut self, kind: u8) -> io::Result<Object> {
        match kind {
            0 => Ok(Object::string(self.string()?)),
            15 | 19 | 21 | 26 | 27 => {
                super::stream::Stream::read_rdb(self, kind).map(|s| Object::Stream(Box::new(s)))
            }
            22..=25 => hash_fields::decode(self, kind),
            7 => self.module(),
            1..=5 => {
                let n = self.count(32)?;
                if n == 0 {
                    return Err(invalid("empty RDB collection"));
                }
                match kind {
                    1 => (0..n)
                        .map(|_| self.string().map(Into::into))
                        .collect::<io::Result<Vector<_>>>()
                        .map(Object::list),
                    2 => {
                        let mut set = Members::restoring();
                        for _ in 0..n {
                            if set.insert(self.string()?).is_some() {
                                return Err(invalid("duplicate set member"));
                            }
                        }
                        Ok(Object::Set(set))
                    }
                    4 => {
                        let mut hash = HashFields::new();
                        for _ in 0..n {
                            let field = self.string()?;
                            if hash.insert(field, self.string()?).is_some() {
                                return Err(invalid("duplicate hash field"));
                            }
                        }
                        Ok(Object::Hash(hash))
                    }
                    _ => {
                        let mut set = SortedSet::default();
                        for _ in 0..n {
                            let member = self.string()?;
                            let score = if kind == 5 {
                                f64::from_le_bytes(self.fixed()?)
                            } else {
                                match self.byte()? {
                                    253 => return Err(invalid("invalid sorted set NaN")),
                                    254 => f64::INFINITY,
                                    255 => f64::NEG_INFINITY,
                                    n => decimal_score(&self.bytes(n as usize)?)?,
                                }
                            };
                            sorted_insert(&mut set, member, score)?;
                        }
                        Ok(Object::Sorted(set.into()))
                    }
                }
            }
            9..=14 | 16..=18 | 20 => self.packed_object(kind),
            _ => Err(invalid(format!("unsupported RDB object encoding {kind}"))),
        }
    }
}

struct Payload(Vec<u8>, usize);

impl Write for Payload {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.1.saturating_sub(self.0.len() + 10) {
            return Err(invalid("DUMP payload exceeds frame limit"));
        }
        self.0.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(in crate::server) fn sync_image(
    engine: &Engine,
    now: i64,
    functions: bool,
) -> io::Result<Bytes> {
    let limit = if engine.admin.standalone_redis
        && engine.tenant_rate.is_none()
        && engine.cluster.is_none()
    {
        crate::protocol::MAX_REDIS_BULK
    } else {
        crate::protocol::MAX_FRAME
    };
    let mut buf = Payload(Vec::new(), limit);
    write_filtered(&mut buf, engine, now, functions)?;
    Ok(buf.0.into())
}

pub(in crate::server) fn payload(key: &Bytes, obj: &Object) -> CommandResult<Bytes> {
    sized_payload(key, obj, crate::protocol::MAX_FRAME)
}

fn sized_payload(key: &Bytes, obj: &Object, limit: usize) -> CommandResult<Bytes> {
    let mut out = Payload(
        vec![object_type(obj).map_err(|_| "ERR unsupported DUMP type")?],
        limit,
    );
    encode(&mut out, key, obj, false).map_err(|_| "ERR object exceeds DUMP limit")?;
    out.0.extend_from_slice(&version_for(obj).to_le_bytes());
    out.0.extend_from_slice(&crc64(0, &out.0).to_le_bytes());
    Ok(out.0.into())
}

impl Db {
    pub(super) fn dump_restore(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
        limit: usize,
    ) -> CommandResult<Reply> {
        if op == Op::Dump {
            let [key] = a else {
                return Err(ARITY);
            };
            let Some(obj) = self.get(key) else {
                return Ok(Reply::Null);
            };
            return sized_payload(key, obj, limit).map(Reply::Bulk);
        }
        let [key, ttl, value, options @ ..] = a else {
            return Err(ARITY);
        };
        let (mut replace, mut absolute) = (false, false);
        let (mut idle, mut frequency) = (None, None);
        let mut options = options.iter();
        while let Some(opt) = options.next() {
            if eq(opt, b"REPLACE") {
                replace = true;
            } else if eq(opt, b"ABSTTL") {
                absolute = true;
            } else if eq(opt, b"IDLETIME") && frequency.is_none() {
                idle = Some(
                    u64::try_from(integer(options.next().ok_or(SYNTAX)?)?)
                        .map_err(|_| "ERR Invalid IDLETIME value, must be >= 0")?,
                );
            } else if eq(opt, b"FREQ") && idle.is_none() {
                frequency = Some(
                    u8::try_from(integer(options.next().ok_or(SYNTAX)?)?)
                        .map_err(|_| "ERR Invalid FREQ value, must be >= 0 and <= 255")?,
                );
            } else {
                return Err(SYNTAX);
            }
        }
        if !replace && self.get(key).is_some() {
            return Err("BUSYKEY Target key name already exists.");
        }
        let ttl = integer(ttl)?;
        if ttl < 0 {
            return Err("ERR Invalid TTL value, must be >= 0");
        }
        let expires = if ttl == 0 {
            None
        } else if absolute {
            Some(ttl)
        } else {
            Some(now.checked_add(ttl).ok_or("ERR invalid expire time")?)
        };
        let invalid_payload = "ERR DUMP payload version or checksum are wrong";
        if value.len() < 11 {
            return Err(invalid_payload);
        }
        let checksum = value.len() - 8;
        let version = u16::from_le_bytes(value[checksum - 2..checksum].try_into().unwrap());
        if !(1..=15).contains(&version)
            || crc64(0, &value[..checksum])
                != u64::from_le_bytes(value[checksum..].try_into().unwrap())
        {
            return Err(invalid_payload);
        }
        let mut input = Reader::new(&value[1..checksum - 2], RESTORE_LIMIT.max(value.len()));
        let object = input
            .decode(value[0])
            .map_err(|_| "ERR Bad data format or unsupported object type")?;
        if !input.io.is_empty() {
            return Err(invalid_payload);
        }
        if expires.is_some_and(|at| at <= now) {
            self.delete(key);
        } else {
            self.store(key, object, expires);
            if idle.is_some() || frequency.is_some() {
                self.restore_access(key, idle, frequency);
            }
        }
        Ok(Reply::ok())
    }
}

fn conversion_engine(mut cfg: Config) -> io::Result<Engine> {
    cfg.snapshot = None;
    cfg.journal = None;
    Engine::new(&cfg)
}

pub fn import_file(source: &Path, output: &Path, cfg: Config) -> io::Result<()> {
    let _lock = persist::lock(output)?;
    let file = File::open(source)?;
    let mut engine = conversion_engine(cfg)?;
    read_dataset(BufReader::new(file), &mut engine)?;
    let now = engine.now();
    persist::write_snapshot(output, &mut engine, now, false)
}

pub(in crate::server) fn read_dataset(input: impl Read, engine: &mut Engine) -> io::Result<()> {
    read_snapshot(input, engine, None).map(drop)
}

pub(in crate::server) fn read_replica(
    input: impl Read,
    engine: &mut Engine,
    limit: u64,
) -> io::Result<usize> {
    engine.track_memory(true);
    read_snapshot(input, engine, Some(limit))
}

fn read_snapshot(input: impl Read, engine: &mut Engine, limit: Option<u64>) -> io::Result<usize> {
    let mut selected = 0;
    let mut data = Reader::new(CheckedIo::new(input), OBJECT_LIMIT);
    let header: [u8; 9] = data.fixed()?;
    if &header[..5] != b"REDIS" || !header[5..].iter().all(u8::is_ascii_digit) {
        return Err(invalid("invalid Redis RDB header"));
    }
    let version = std::str::from_utf8(&header[5..])
        .unwrap()
        .parse::<u16>()
        .map_err(invalid)?;
    if !(5..=15).contains(&version) {
        return Err(invalid("unsupported Redis RDB version"));
    }
    let mut index = 0;
    let mut deadline = None;
    let now = engine.now();
    loop {
        data.budget = limit.map_or(OBJECT_LIMIT, |max| {
            max.saturating_sub(engine.live_bytes())
                .min(OBJECT_LIMIT as u64) as usize
        });
        let kind = data.byte()?;
        match kind {
            244 => {
                data.len()?;
                data.len()?;
                data.len()?;
            }
            245 => {
                let source = data.string()?;
                engine
                    .function_command(&["LOAD".into(), source])
                    .map_err(invalid)?;
            }
            247 => search::import(
                &mut data,
                &mut engine.dbs[crate::server::search::CATALOG_DB],
            )?,
            248 => {
                data.len()?;
            }
            249 => {
                data.byte()?;
            }
            250 => {
                let name = data.string()?;
                let value = data.string()?;
                if limit.is_some() && name.as_ref() == b"repl-stream-db" {
                    selected = std::str::from_utf8(&value)
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .filter(|index| *index < 16)
                        .ok_or_else(|| invalid("invalid replication database"))?;
                }
            }
            251 => {
                data.len()?;
                data.len()?;
            }
            252 => {
                deadline = Some(i64::from_le_bytes(data.fixed()?));
            }
            253 => {
                deadline = Some(i64::from(i32::from_le_bytes(data.fixed()?)) * 1000);
            }
            254 => {
                index = data.len()?;
                if index >= 16 {
                    return Err(invalid("database index exceeds RIVET database count"));
                }
            }
            255 => break,
            _ => {
                let key = data.string()?;
                let object = data.decode(kind)?;
                let delay = engine.admin.key_load_delay();
                if !delay.is_zero() {
                    std::thread::sleep(delay);
                }
                if engine.dbs[index].get(&key).is_some() {
                    return Err(invalid("duplicate RDB key"));
                }
                if limit.is_some() || deadline.is_none_or(|at| at > now) {
                    engine.dbs[index].store(&key, object, deadline);
                }
                deadline = None;
            }
        }
        if limit.is_some_and(|max| engine.live_bytes() > max) {
            return Err(invalid("Redis snapshot exceeds replica memory limit"));
        }
    }
    let actual = data.io.crc;
    let expected = u64::from_le_bytes(data.fixed()?);
    if expected != 0 && actual != expected {
        return Err(invalid("Redis RDB checksum mismatch"));
    }
    if data.io.read(&mut [0u8; 1])? != 0 {
        return Err(invalid("trailing Redis RDB data"));
    }
    Ok(selected)
}

pub fn export_file(source: &Path, output: &Path, cfg: Config) -> io::Result<()> {
    let _source = persist::lock(source)?;
    let _target = persist::lock(output)?;
    File::open(source)?;
    let mut engine = conversion_engine(cfg)?;
    persist::load(source, &mut engine)?;
    let now = engine.now();
    let parent = persist::parent(output);
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    for db in &mut engine.dbs {
        db.expire_due(now, usize::MAX);
    }
    write_dataset(BufWriter::new(&mut tmp), &engine, now)?;
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(output).map_err(|e| e.error)?;
    persist::sync_directory(parent)
}

pub(in crate::server) fn write_dataset(
    output: impl Write,
    engine: &Engine,
    now: i64,
) -> io::Result<()> {
    write_filtered(output, engine, now, false)
}

pub(in crate::server) fn write_filtered(
    output: impl Write,
    engine: &Engine,
    now: i64,
    functions_only: bool,
) -> io::Result<()> {
    let mut out = CheckedIo::new(output);
    let private = crate::server::functions::CATALOG_DB;
    let definitions = if functions_only {
        Default::default()
    } else {
        crate::server::search::validate(&engine.dbs[crate::server::search::CATALOG_DB])?
    };
    let catalog = &engine.dbs[private];
    crate::server::functions::Catalog::recover(catalog).map_err(invalid)?;
    let mut version = if catalog.data.entries.is_empty() && definitions.is_empty() {
        9
    } else {
        10
    };
    for db in &engine.dbs[..private] {
        if functions_only {
            break;
        }
        for row in db.data.entries.values() {
            version = version.max(version_for(&row.value));
        }
    }
    write!(out, "REDIS{version:04}")?;
    search::export(&mut out, &definitions)?;
    let mut libraries = catalog.data.entries.iter().collect::<Vec<_>>();
    libraries.sort_unstable_by_key(|(name, _)| *name);
    for (_, entry) in libraries {
        let Object::String(source) = &entry.value else {
            return Err(invalid("invalid function source"));
        };
        out.write_all(&[245])?;
        write_string(&mut out, &source.read().map_err(io::Error::other)?)?;
    }
    for (index, db) in engine.dbs.iter().enumerate() {
        if functions_only {
            break;
        }
        if index == private
            || index == crate::server::search::CATALOG_DB
            || index == crate::server::cluster::RECEIPT_DB
            || db.data.entries.is_empty()
        {
            continue;
        }
        if index >= 16 {
            return Err(invalid("unsupported RIVET metadata in RDB export"));
        }
        out.write_all(&[254])?;
        write_len(&mut out, index)?;
        for (key, entry) in &db.data.entries {
            if let Some(at) = db.deadlines.get(key) {
                if *at <= now {
                    continue;
                }
                out.write_all(&[252])?;
                out.write_all(&at.to_le_bytes())?;
            }
            out.write_all(&[object_type(&entry.value)?])?;
            write_string(&mut out, key)?;
            encode(&mut out, key, &entry.value, true)?;
        }
    }
    out.write_all(&[255])?;
    out.io.write_all(&out.crc.to_le_bytes())?;
    out.io.flush()
}
