use super::{Storage, parse_int, slot};
use crate::{Error, Result, token_hex};
use bytes::Bytes;
use rusqlite::{Connection, OptionalExtension, params, types::Value as Sql};
use std::{io, path::Path, sync::Arc};

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct StorageFailure(#[from] pub rusqlite::Error);

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Io(io::Error::other(StorageFailure(error)))
    }
}

pub fn is_storage_failure(error: &Error) -> bool {
    matches!(error, Error::Io(inner) if inner.get_ref().is_some_and(|source| source.is::<StorageFailure>()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub ident: Vec<u8>,
    pub key: Vec<u8>,
    pub image: Vec<u8>,
    pub revision: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: Bytes,
    pub image: Option<Bytes>,
    pub revision: i64,
    pub deadline: Option<i64>,
}

impl Entry {
    pub fn absent(key: &[u8]) -> Self {
        Self {
            key: Bytes::copy_from_slice(key),
            image: None,
            revision: 0,
            deadline: None,
        }
    }
}

pub struct Volume {
    db: Connection,
    storage: Arc<Storage>,
}

const OBJECTS: &str = "CREATE TABLE IF NOT EXISTS objects(k BLOB PRIMARY KEY, slot INTEGER NOT NULL, image BLOB NOT NULL) WITHOUT ROWID";
const BY_SLOT: &str = "CREATE INDEX IF NOT EXISTS byslot ON objects(slot,k)";
const REVISION: &str = "ALTER TABLE objects ADD COLUMN revision INTEGER NOT NULL DEFAULT 0";
const DEADLINE: &str = "ALTER TABLE objects ADD COLUMN deadline INTEGER";
const DEADLINES: &str =
    "CREATE INDEX IF NOT EXISTS deadlines ON objects(deadline) WHERE deadline IS NOT NULL";
const METADATA: &str =
    "CREATE TABLE IF NOT EXISTS metadata(k TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID";

fn bytes_of(value: Sql) -> Vec<u8> {
    match value {
        Sql::Blob(data) => data,
        Sql::Text(text) => text.into_bytes(),
        Sql::Integer(n) => n.to_string().into_bytes(),
        Sql::Real(n) => n.to_string().into_bytes(),
        Sql::Null => Vec::new(),
    }
}

fn counter(value: Option<Vec<u8>>) -> Result<u64> {
    match value.filter(|raw| !raw.is_empty()) {
        None => Ok(0),
        Some(raw) => u64::try_from(parse_int(&raw)?)
            .map_err(|_| Error::invalid("invalid shard volume counter")),
    }
}

fn signed(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::invalid("shard revision out of range"))
}

impl Volume {
    pub fn open(path: &Path, storage: Arc<Storage>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.execute_batch(
            "PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL",
        )?;
        let volume = Self { db, storage };
        volume.transaction(Self::create)?;
        Ok(volume)
    }

    fn create(&self) -> Result<()> {
        self.db.execute_batch(OBJECTS)?;
        self.db.execute_batch(BY_SLOT)?;
        let columns = self
            .db
            .prepare("PRAGMA table_info(objects)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if !columns.iter().any(|name| name == "revision") {
            self.db.execute_batch(REVISION)?;
        }
        if !columns.iter().any(|name| name == "deadline") {
            self.db.execute_batch(DEADLINE)?;
        }
        self.db.execute_batch(DEADLINES)?;
        self.db.execute_batch(METADATA)?;
        self.db.execute(
            "INSERT OR IGNORE INTO metadata VALUES('volume',?)",
            [token_hex().as_bytes()],
        )?;
        Ok(())
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn begin(&self) -> Result<()> {
        self.rollback();
        self.db.execute_batch("BEGIN IMMEDIATE")?;
        Ok(())
    }

    pub fn commit(&self) -> Result<()> {
        if let Err(error) = self.db.execute_batch("COMMIT") {
            self.rollback();
            return Err(error.into());
        }
        Ok(())
    }

    pub fn rollback(&self) {
        if !self.db.is_autocommit() {
            let _ = self.db.execute_batch("ROLLBACK");
        }
    }

    pub fn transaction<T>(&self, work: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        self.begin()?;
        match work(self) {
            Ok(value) => {
                self.commit()?;
                Ok(value)
            }
            Err(error) => {
                self.rollback();
                Err(error)
            }
        }
    }

    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .db
            .prepare_cached("SELECT value FROM metadata WHERE k=?")?
            .query_row([key], |row| row.get::<_, Sql>(0))
            .optional()?
            .map(bytes_of))
    }

    pub fn set(&self, key: &str, value: &[u8]) -> Result<()> {
        self.db
            .prepare_cached("INSERT OR REPLACE INTO metadata VALUES(?,?)")?
            .execute(params![key, value])?;
        Ok(())
    }

    pub fn bind(&self, epoch: &str, seq: u64) -> Result<()> {
        match self.get("epoch")? {
            None => self.transaction(|volume| volume.set("epoch", epoch.as_bytes()))?,
            Some(current) if current != epoch.as_bytes() => {
                return Err(Error::unavailable(
                    "shard volume belongs to a different cluster epoch",
                ));
            }
            Some(_) => {}
        }
        if self.get("versions-ready")?.is_none() {
            let seq = signed(seq)?;
            self.transaction(|volume| {
                volume
                    .db
                    .execute("UPDATE objects SET revision=? WHERE revision=0", [seq])?;
                volume.set("versions-ready", b"1")
            })?;
        }
        Ok(())
    }

    pub fn generation(&self) -> Result<u64> {
        counter(self.get("generation")?)
    }

    pub fn sequence(&self) -> Result<u64> {
        counter(self.get("sequence")?)
    }

    pub fn advance(&self) -> Result<()> {
        self.set(
            "generation",
            (self.generation()? + 1).to_string().as_bytes(),
        )
    }

    pub fn apply(
        &self,
        key: &[u8],
        image: Option<&[u8]>,
        deadline: Option<i64>,
        revision: u64,
    ) -> Result<()> {
        match image {
            None => {
                self.db
                    .prepare_cached("DELETE FROM objects WHERE k=?")?
                    .execute([self.storage.identifier(key)])?;
            }
            Some(image) => {
                let (ident, sealed) = self.storage.encode_object(key, image);
                self.db
                    .prepare_cached(
                        "INSERT OR REPLACE INTO objects(k,slot,image,deadline,revision) VALUES(?,?,?,?,?)",
                    )?
                    .execute(params![ident, slot(key), sealed, deadline, signed(revision)?])?;
            }
        }
        Ok(())
    }

    pub fn delete_slot(&self, number: u16) -> Result<()> {
        self.db
            .execute("DELETE FROM objects WHERE slot=?", [number])?;
        Ok(())
    }

    pub fn set_deadline(&self, ident: &[u8], deadline: i64) -> Result<()> {
        self.db
            .prepare_cached("UPDATE objects SET deadline=? WHERE k=?")?
            .execute(params![deadline, ident])?;
        Ok(())
    }

    fn decode_rows(&self, sql: &str, arguments: &[&dyn rusqlite::ToSql]) -> Result<Vec<Row>> {
        let raw = self
            .db
            .prepare_cached(sql)?
            .query_map(arguments, |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        raw.into_iter()
            .map(|(ident, data, revision)| {
                let (key, image) = self.storage.decode_object(&ident, &data)?;
                Ok(Row {
                    ident,
                    key,
                    image,
                    revision,
                })
            })
            .collect()
    }

    pub fn rows(&self, after: Option<&[u8]>, limit: usize) -> Result<Vec<Row>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        match after {
            None => self.decode_rows(
                "SELECT k,image,revision FROM objects ORDER BY k LIMIT ?",
                &[&limit],
            ),
            Some(after) => self.decode_rows(
                "SELECT k,image,revision FROM objects WHERE k>? ORDER BY k LIMIT ?",
                &[&after, &limit],
            ),
        }
    }

    pub fn slot_rows(&self, number: u16, after: Option<&[u8]>, limit: usize) -> Result<Vec<Row>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        match after {
            None => self.decode_rows(
                "SELECT k,image,revision FROM objects WHERE slot=? ORDER BY k LIMIT ?",
                &[&number, &limit],
            ),
            Some(after) => self.decode_rows(
                "SELECT k,image,revision FROM objects WHERE slot=? AND k>? ORDER BY k LIMIT ?",
                &[&number, &after, &limit],
            ),
        }
    }

    pub fn count_slot(&self, number: u16) -> Result<i64> {
        Ok(self.db.query_row(
            "SELECT count(*) FROM objects WHERE slot=?",
            [number],
            |row| row.get(0),
        )?)
    }

    pub fn expired(&self, now: i64) -> Result<Vec<Vec<u8>>> {
        let raw = self
            .db
            .prepare_cached(
                "SELECT k,image FROM objects WHERE deadline<=? ORDER BY deadline LIMIT 64",
            )?
            .query_map([now], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        raw.into_iter()
            .map(|(ident, data)| Ok(self.storage.decode_object(&ident, &data)?.0))
            .collect()
    }

    pub fn page(&self, now: i64, after: Option<&[u8]>, limit: usize) -> Result<Vec<Row>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        match after {
            None => self.decode_rows(
                "SELECT k,image,revision FROM objects WHERE deadline IS NULL OR deadline>? ORDER BY k LIMIT ?",
                &[&now, &limit],
            ),
            Some(after) => self.decode_rows(
                "SELECT k,image,revision FROM objects WHERE k>? AND (deadline IS NULL OR deadline>?) ORDER BY k LIMIT ?",
                &[&after, &now, &limit],
            ),
        }
    }

    pub fn lookup(&self, key: &[u8], now: i64) -> Result<Entry> {
        let ident = self.storage.identifier(key);
        let found = self
            .db
            .prepare_cached("SELECT image,deadline,revision FROM objects WHERE k=?")?
            .query_row([&ident], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .optional()?;
        match found {
            Some((data, deadline, revision)) if deadline.is_none_or(|at| at > now) => Ok(Entry {
                key: Bytes::copy_from_slice(key),
                image: Some(Bytes::from(self.storage.decode_object(&ident, &data)?.1)),
                revision,
                deadline,
            }),
            _ => Ok(Entry::absent(key)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PYTHON_SCHEMA: [(&str, &str, &str); 4] = [
        (
            "table",
            "objects",
            "CREATE TABLE objects(k BLOB PRIMARY KEY, slot INTEGER NOT NULL, image BLOB NOT NULL, revision INTEGER NOT NULL DEFAULT 0, deadline INTEGER) WITHOUT ROWID",
        ),
        ("index", "byslot", "CREATE INDEX byslot ON objects(slot,k)"),
        (
            "index",
            "deadlines",
            "CREATE INDEX deadlines ON objects(deadline) WHERE deadline IS NOT NULL",
        ),
        (
            "table",
            "metadata",
            "CREATE TABLE metadata(k TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID",
        ),
    ];

    fn schema(path: &Path) -> Vec<(String, String, String)> {
        let db = Connection::open(path).unwrap();
        db.prepare("SELECT type,name,sql FROM sqlite_master ORDER BY rowid")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    fn plain() -> Arc<Storage> {
        Arc::new(Storage::plain("g"))
    }

    #[test]
    fn creates_the_python_schema() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("v.sqlite");
        let volume = Volume::open(&path, plain()).unwrap();
        let token = volume.get("volume").unwrap().unwrap();
        assert_eq!(token.len(), 32);
        let mode: String = volume
            .db
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        let kind: String = volume
            .db
            .query_row(
                "SELECT typeof(value) FROM metadata WHERE k='volume'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(kind, "blob");
        drop(volume);
        let expected: Vec<(String, String, String)> = PYTHON_SCHEMA
            .iter()
            .map(|(a, b, c)| ((*a).into(), (*b).into(), (*c).into()))
            .collect();
        assert_eq!(schema(&path), expected);
        let reopened = Volume::open(&path, plain()).unwrap();
        assert_eq!(reopened.get("volume").unwrap().unwrap(), token);
    }

    #[test]
    fn upgrades_volumes_without_revisions() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("old.sqlite");
        {
            let db = Connection::open(&path).unwrap();
            db.execute_batch(OBJECTS).unwrap();
            db.execute_batch(BY_SLOT).unwrap();
            db.execute_batch(METADATA).unwrap();
            db.execute(
                "INSERT INTO objects VALUES(?,?,?)",
                params![b"k".as_slice(), slot(b"k"), b"img".as_slice()],
            )
            .unwrap();
            db.execute(
                "INSERT INTO metadata VALUES('volume',?)",
                [b"old-volume".as_slice()],
            )
            .unwrap();
        }
        let volume = Volume::open(&path, plain()).unwrap();
        assert_eq!(volume.get("volume").unwrap().unwrap(), b"old-volume");
        volume.bind("epoch", 7).unwrap();
        assert_eq!(volume.lookup(b"k", 0).unwrap().revision, 7);
        assert_eq!(volume.get("versions-ready").unwrap().unwrap(), b"1");
        assert!(volume.bind("other", 7).is_err());
        drop(volume);
        let mut expected: Vec<(String, String, String)> = PYTHON_SCHEMA
            .iter()
            .map(|(a, b, c)| ((*a).into(), (*b).into(), (*c).into()))
            .collect();
        let mut found = schema(&path);
        found.sort();
        expected.sort();
        assert_eq!(found, expected);
    }

    #[test]
    fn stores_objects_and_metadata() {
        let folder = tempfile::tempdir().unwrap();
        let volume = Volume::open(&folder.path().join("v.sqlite"), plain()).unwrap();
        assert_eq!(volume.generation().unwrap(), 0);
        assert_eq!(volume.sequence().unwrap(), 0);
        volume
            .transaction(|v| {
                v.apply(b"{a}1", Some(b"one"), None, 3)?;
                v.apply(b"{a}2", Some(b"two"), Some(1_000), 4)?;
                v.apply(b"b", Some(b"three"), Some(5_000), 5)?;
                v.set("sequence", b"5")?;
                v.advance()
            })
            .unwrap();
        assert_eq!(volume.generation().unwrap(), 1);
        assert_eq!(volume.sequence().unwrap(), 5);
        let typed: String = volume
            .db
            .query_row(
                "SELECT typeof(value) FROM metadata WHERE k='generation'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(typed, "blob");
        let number = slot(b"{a}1");
        assert_eq!(volume.count_slot(number).unwrap(), 2);
        let keys: Vec<Vec<u8>> = volume
            .slot_rows(number, None, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.key)
            .collect();
        assert_eq!(keys, vec![b"{a}1".to_vec(), b"{a}2".to_vec()]);
        let after = volume.slot_rows(number, Some(b"{a}1"), 10).unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].revision, 4);
        assert_eq!(volume.rows(None, 1).unwrap()[0].key, b"b");
        assert_eq!(volume.rows(Some(b"b"), 10).unwrap().len(), 2);
        assert_eq!(volume.expired(999).unwrap(), Vec::<Vec<u8>>::new());
        assert_eq!(
            volume.expired(5_000).unwrap(),
            vec![b"{a}2".to_vec(), b"b".to_vec()]
        );
        assert_eq!(
            volume.lookup(b"{a}2", 999).unwrap(),
            Entry {
                key: Bytes::from_static(b"{a}2"),
                image: Some(Bytes::from_static(b"two")),
                revision: 4,
                deadline: Some(1_000),
            }
        );
        assert_eq!(
            volume.lookup(b"{a}2", 1_000).unwrap(),
            Entry::absent(b"{a}2")
        );
        assert_eq!(volume.lookup(b"zz", 0).unwrap(), Entry::absent(b"zz"));
        let live: Vec<Vec<u8>> = volume
            .page(1_000, None, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.ident)
            .collect();
        assert_eq!(live, vec![b"b".to_vec(), b"{a}1".to_vec()]);
        assert_eq!(volume.page(1_000, Some(b"b"), 10).unwrap().len(), 1);
        volume.set_deadline(b"{a}1", 10).unwrap();
        assert_eq!(volume.lookup(b"{a}1", 11).unwrap().image, None);
        volume
            .transaction(|v| v.apply(b"b", None, None, 6))
            .unwrap();
        assert_eq!(volume.lookup(b"b", 0).unwrap().image, None);
        volume.transaction(|v| v.delete_slot(number)).unwrap();
        assert_eq!(volume.count_slot(number).unwrap(), 0);
    }

    #[test]
    fn rolls_back_failed_transactions() {
        let folder = tempfile::tempdir().unwrap();
        let volume = Volume::open(&folder.path().join("v.sqlite"), plain()).unwrap();
        let failed: Result<()> = volume.transaction(|v| {
            v.set("imported", b"x")?;
            Err(Error::unavailable("stop"))
        });
        assert!(failed.is_err());
        assert_eq!(volume.get("imported").unwrap(), None);
        volume.begin().unwrap();
        volume.set("imported", b"y").unwrap();
        volume.begin().unwrap();
        volume.commit().unwrap();
        assert_eq!(volume.get("imported").unwrap(), None);
    }

    #[test]
    fn encrypts_stored_objects() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("v.sqlite");
        let storage = Arc::new(Storage::with_key("g", &[3; 32]).unwrap());
        let volume = Volume::open(&path, storage.clone()).unwrap();
        volume
            .transaction(|v| v.apply(b"secret-key", Some(b"secret-value"), None, 1))
            .unwrap();
        let entry = volume.lookup(b"secret-key", 0).unwrap();
        assert_eq!(entry.image.as_deref(), Some(b"secret-value".as_slice()));
        let row = &volume.rows(None, 10).unwrap()[0];
        assert_eq!(row.ident, storage.identifier(b"secret-key"));
        assert_eq!(row.key, b"secret-key");
        drop(volume);
        let raw = std::fs::read(&path).unwrap();
        let wal = std::fs::read(folder.path().join("v.sqlite-wal")).unwrap_or_default();
        for data in [raw, wal] {
            assert!(!data.windows(10).any(|w| w == b"secret-key"));
            assert!(!data.windows(12).any(|w| w == b"secret-value"));
        }
    }

    #[test]
    fn classifies_storage_failures() {
        let failure = Error::from(rusqlite::Error::InvalidQuery);
        assert!(failure.is_transport());
        assert!(is_storage_failure(&failure));
        assert!(!is_storage_failure(&Error::Io(io::Error::other("worker"))));
        assert!(!is_storage_failure(&Error::unavailable("x")));
    }
}
