use super::{Engine, db::Object};
use bincode::Options;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Write},
    path::Path,
};

#[derive(Serialize, Deserialize)]
struct Row {
    db: u8,
    key: Bytes,
    object: Object,
    expires: Option<i64>,
}
const HEADER: &[u8] = b"RIVETDB\x01";
pub(super) fn lock(path: &Path) -> io::Result<File> {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(name)?;
    file.try_lock()
        .map_err(|e| io::Error::other(format!("cannot lock snapshot {}: {e}", path.display())))?;
    Ok(file)
}
fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(256 * 1024 * 1024)
}
fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}
pub(super) fn save(path: &Path, engine: &mut Engine) -> io::Result<()> {
    let now = engine.now();
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    {
        let mut out = BufWriter::new(&mut tmp);
        for db in &mut engine.dbs {
            db.expire_due(now, usize::MAX);
        }
        out.write_all(HEADER)?;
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
        out.flush()?;
    }
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    engine.lastsave = now / 1000;
    Ok(())
}
pub(super) fn load(path: &Path, engine: &mut Engine) -> io::Result<()> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let mut r = BufReader::new(file);
    let mut h = [0; 8];
    r.read_exact(&mut h)?;
    if h != HEADER {
        return Err(invalid("invalid RIVET snapshot header"));
    }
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
