use crate::json::{Part, digest};
use anyhow::{Context, Result, bail};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use std::{path::Path, time::Duration};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS checkpoint(slot INTEGER PRIMARY KEY CHECK(slot=1), identity TEXT, epoch BLOB, revision INTEGER)";
const ADOPT: &str = "UPDATE checkpoint SET identity=? WHERE slot=1 AND identity=?";
const READ: &str = "SELECT identity,epoch,revision FROM checkpoint WHERE slot=1";
const WRITE: &str = "INSERT OR REPLACE INTO checkpoint VALUES (1,?,?,?)";

pub struct Store {
    connection: Connection,
}

pub struct Session<'a> {
    transaction: Transaction<'a>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub identity: Option<String>,
    pub epoch: Option<Vec<u8>>,
    pub revision: Option<i64>,
}

pub struct Owner<'a> {
    pub sink: &'a str,
    pub source: &'a str,
    pub database: u8,
    pub pattern: &'a str,
    pub topic: &'a str,
    pub target: &'a str,
}

impl Owner<'_> {
    fn tail(&self) -> [Part<'_>; 4] {
        [
            Part::Integer(i64::from(self.database)),
            Part::Text(self.pattern),
            Part::Text(self.topic),
            Part::Text(self.target),
        ]
    }

    pub fn identity(&self) -> String {
        let mut parts = vec![
            Part::Text("rivet-cdc-2"),
            Part::Text(self.sink),
            Part::Text(self.source),
        ];
        parts.extend_from_slice(&self.tail());
        digest(&parts)
    }

    pub fn legacy_identity(&self, host: &str, port: u16) -> String {
        let mut parts = vec![
            Part::Text(self.sink),
            Part::Text(self.source),
            Part::Text(host),
            Part::Integer(i64::from(port)),
        ];
        parts.extend_from_slice(&self.tail());
        digest(&parts)
    }
}

impl Record {
    pub fn position(&self) -> Result<(Vec<u8>, i64)> {
        match (&self.epoch, self.revision) {
            (Some(epoch), Some(revision)) => Ok((epoch.clone(), revision)),
            _ => bail!("checkpoint has no epoch or revision"),
        }
    }
}

impl Store {
    pub fn open(path: &Path, timeout: Duration) -> Result<Self> {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let connection = Connection::open_with_flags(path, flags)
            .with_context(|| format!("cannot open checkpoint {}", path.display()))?;
        connection.busy_timeout(timeout)?;
        connection.execute_batch(SCHEMA)?;
        Ok(Self { connection })
    }

    pub fn adopt(&self, identity: &str, legacy: &str) -> Result<()> {
        self.connection.execute(ADOPT, (identity, legacy))?;
        Ok(())
    }

    pub fn begin(&mut self) -> Result<Session<'_>> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Ok(Session { transaction })
    }
}

fn text(value: ValueRef<'_>) -> Option<String> {
    match value {
        ValueRef::Text(bytes) => String::from_utf8(bytes.to_vec()).ok(),
        _ => None,
    }
}

fn blob(value: ValueRef<'_>) -> Option<Vec<u8>> {
    match value {
        ValueRef::Blob(bytes) | ValueRef::Text(bytes) => Some(bytes.to_vec()),
        _ => None,
    }
}

fn number(value: ValueRef<'_>) -> Option<i64> {
    match value {
        ValueRef::Integer(number) => Some(number),
        _ => None,
    }
}

impl Session<'_> {
    pub fn read(&self) -> Result<Option<Record>> {
        let record = self
            .transaction
            .query_row(READ, [], |row| {
                Ok(Record {
                    identity: text(row.get_ref(0)?),
                    epoch: blob(row.get_ref(1)?),
                    revision: number(row.get_ref(2)?),
                })
            })
            .optional()?;
        Ok(record)
    }

    pub fn write(&self, identity: &str, epoch: &[u8], revision: i64) -> Result<()> {
        self.transaction
            .execute(WRITE, (identity, epoch, revision))?;
        Ok(())
    }

    pub fn commit(self) -> Result<()> {
        self.transaction.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identities_match_python_digests() {
        let owner = Owner {
            sink: "webhook",
            source: "test",
            database: 0,
            pattern: "data:*",
            topic: "rivet.changes",
            target: "http://127.0.0.1:8080/events",
        };
        assert_eq!(
            owner.identity(),
            "b215561b5a21cb86546f30bba031075f152855644aac2a0d81677d463a74eac4"
        );
        assert_eq!(
            owner.legacy_identity("127.0.0.1", 6380),
            "3d523cc32490f430d2617d170cc7dc9f071d200cd63f7d4992266b750845990e"
        );
        let unicode = Owner {
            sink: "kafka",
            source: "caf\u{e9} \u{2615} \"q\"\n\u{1f600}",
            database: 3,
            pattern: "d\u{e4}t\u{e4}:*",
            topic: "t\u{f6}pic",
            target: "broker:9092",
        };
        assert_eq!(
            unicode.identity(),
            "51e2e66f6e52463a68bc1180dd805671952b60467071e28374d4265e2173db0b"
        );
    }

    fn store(path: &Path) -> Store {
        Store::open(path, Duration::from_secs(5)).unwrap()
    }

    #[test]
    fn writes_commit_and_rollback() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("checkpoint.sqlite");
        let mut first = store(&path);
        {
            let session = first.begin().unwrap();
            assert_eq!(session.read().unwrap(), None);
            session.write("identity", b"e1", 7).unwrap();
            session.commit().unwrap();
        }
        {
            let session = first.begin().unwrap();
            session.write("identity", b"e2", 9).unwrap();
        }
        let mut second = store(&path);
        let session = second.begin().unwrap();
        let record = session.read().unwrap().unwrap();
        assert_eq!(record.identity.as_deref(), Some("identity"));
        assert_eq!(record.position().unwrap(), (b"e1".to_vec(), 7));
    }

    #[test]
    fn reads_python_rows_and_adopts_legacy_identity() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("checkpoint.sqlite");
        {
            let connection = Connection::open(&path).unwrap();
            connection.execute_batch(SCHEMA).unwrap();
            connection
                .execute(
                    "INSERT INTO checkpoint VALUES (1,?,?,?)",
                    ("legacy", b"epoch".as_slice(), 42),
                )
                .unwrap();
        }
        let mut store = store(&path);
        store.adopt("current", "other").unwrap();
        assert_eq!(
            store
                .begin()
                .unwrap()
                .read()
                .unwrap()
                .unwrap()
                .identity
                .as_deref(),
            Some("legacy")
        );
        store.adopt("current", "legacy").unwrap();
        let session = store.begin().unwrap();
        let record = session.read().unwrap().unwrap();
        assert_eq!(record.identity.as_deref(), Some("current"));
        assert_eq!(record.position().unwrap(), (b"epoch".to_vec(), 42));
        let kind: String = session
            .transaction
            .query_row("SELECT typeof(epoch) FROM checkpoint", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kind, "blob");
    }

    #[test]
    fn immediate_transactions_exclude_each_other() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("checkpoint.sqlite");
        let mut first = store(&path);
        let mut second = Store::open(&path, Duration::from_millis(50)).unwrap();
        let session = first.begin().unwrap();
        assert!(second.begin().is_err());
        drop(session);
        assert!(second.begin().is_ok());
    }
}
