use super::{
    Engine,
    db::Object,
    encryption::{Decoder, Encoder, Key},
};
use bincode::Options;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

#[derive(Serialize, Deserialize)]
struct Row {
    db: u8,
    key: Bytes,
    object: Object,
    expires: Option<i64>,
}
const HEADER: &[u8] = b"RIVETDB\x01";
const ENCRYPTED: &[u8] = b"RIVETDB\x02";
fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    name.into()
}
pub(super) fn separate(snapshot: &Path, journal: &Path) -> io::Result<()> {
    fn resolve(path: &Path) -> io::Result<PathBuf> {
        match path.canonicalize() {
            Ok(path) => Ok(path),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(parent(path).canonicalize()?.join(
                path.file_name()
                    .ok_or_else(|| invalid("invalid persistence path"))?,
            )),
            Err(e) => Err(e),
        }
    }
    fn same(a: &Path, b: &Path) -> bool {
        #[cfg(windows)]
        {
            a.to_string_lossy().to_lowercase() == b.to_string_lossy().to_lowercase()
        }
        #[cfg(not(windows))]
        {
            a == b
        }
    }
    let log = [resolve(journal)?, resolve(&lock_path(journal))?];
    for file in [resolve(snapshot)?, resolve(&lock_path(snapshot))?] {
        if log.iter().any(|j| same(j, &file)) {
            return Err(invalid(
                "journal and snapshot require distinct data and lock files",
            ));
        }
    }
    Ok(())
}
pub(super) fn lock(path: &Path) -> io::Result<File> {
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path(path))?;
    file.try_lock()
        .map_err(|e| io::Error::other(format!("cannot lock snapshot {}: {e}", path.display())))?;
    Ok(file)
}
pub(super) fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(256 * 1024 * 1024)
}
fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}
pub(super) fn save(path: &Path, engine: &mut Engine) -> io::Result<()> {
    let now = engine.now();
    write_snapshot(path, engine, now, true)
}
pub(super) fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
pub(super) fn sync_directory(_parent: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(_parent)?.sync_all()?;
    Ok(())
}
pub(super) fn write_snapshot(
    path: &Path,
    engine: &mut Engine,
    now: i64,
    replace: bool,
) -> io::Result<()> {
    let parent = parent(path);
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    {
        let mut out = BufWriter::new(&mut tmp);
        for db in &mut engine.dbs {
            db.expire_due(now, usize::MAX);
        }
        if let Some(key) = &engine.storage_key {
            out.write_all(ENCRYPTED)?;
            let mut encoder = Encoder::new(out, key, ENCRYPTED)?;
            write_rows(&mut encoder, engine)?;
            encoder.finish()?;
        } else {
            out.write_all(HEADER)?;
            write_rows(&mut out, engine)?;
            out.flush()?;
        }
    }
    tmp.as_file().sync_all()?;
    if replace {
        tmp.persist(path)
    } else {
        tmp.persist_noclobber(path)
    }
    .map_err(|e| e.error)?;
    sync_directory(parent)?;
    engine.lastsave = now / 1000;
    Ok(())
}
fn write_rows(mut out: impl Write, engine: &Engine) -> io::Result<()> {
    let count: usize = engine.dbs.iter().map(|db| db.data.entries.len()).sum();
    out.write_all(&(count as u64).to_be_bytes())?;
    for (index, db) in engine.dbs.iter().enumerate() {
        for (key, entry) in &db.data.entries {
            let row = Row {
                db: index as u8,
                key: key.clone(),
                object: entry.value.clone(),
                expires: db.deadlines.get(key).copied(),
            };
            codec().serialize_into(&mut out, &row).map_err(invalid)?;
        }
    }
    Ok(())
}

pub fn encrypt_snapshot(source: &Path, output: &Path, key: &Path) -> io::Result<()> {
    let _source = lock(source)?;
    let _target = lock(output)?;
    let mut engine = Engine::new(&super::Config::default())?;
    File::open(source)?;
    load(source, &mut engine)?;
    engine.storage_key = Some(Key::load(key)?);
    let now = engine.now();
    write_snapshot(output, &mut engine, now, false)
}

pub(super) fn load(path: &Path, engine: &mut Engine) -> io::Result<()> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len();
    let mut input = BufReader::new(file);
    let mut h = [0; 8];
    input.read_exact(&mut h)?;
    let mut r: Box<dyn Read> = match (h.as_slice(), &engine.storage_key) {
        (HEADER, None) => Box::new(input),
        (ENCRYPTED, Some(key)) => Box::new(Decoder::new(input, len - 8, key, ENCRYPTED)?),
        (HEADER | ENCRYPTED, _) => {
            return Err(invalid(
                "snapshot encryption setting does not match storage key",
            ));
        }
        _ => return Err(invalid("invalid RIVET snapshot header")),
    };
    r.read_exact(&mut h)?;
    let count = u64::from_be_bytes(h);
    let now = engine.now();
    for _ in 0..count {
        let row: Row = codec().deserialize_from(&mut r).map_err(invalid)?;
        let db = engine
            .dbs
            .get_mut(row.db as usize)
            .ok_or_else(|| invalid("invalid database index"))?;
        if row.expires.is_none_or(|t| t > now) {
            db.store(&row.key, row.object, row.expires);
        }
    }
    if r.read(&mut h)? != 0 {
        return Err(invalid("trailing snapshot bytes"));
    }
    Ok(())
}
