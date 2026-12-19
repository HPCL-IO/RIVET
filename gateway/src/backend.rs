use crate::failure::Failure;
use crate::grpc::proto;
use crate::input::{Credentials, checked, encode_base64, validate_frame};
use crate::telemetry::Operation;
use crate::values::{json_value, proto_value};
use bytes::Bytes;
use opentelemetry::{Context, KeyValue};
use rivet_wire::rvt1::{Client, Cursor, Value};
use rivet_wire::upstream::Upstream;
use serde_json::{Value as Json, json};

pub const CHANGE_LIMIT: usize = 256;
pub const MAX_COMMANDS: usize = 4096;

pub struct Command {
    pub name: String,
    pub args: Vec<Vec<u8>>,
}

pub struct Backend {
    upstream: Upstream,
}

fn database_number(database: i128) -> Result<u8, Failure> {
    u8::try_from(database)
        .ok()
        .filter(|number| *number < 16)
        .ok_or_else(|| Failure::input("database must be between 0 and 15"))
}

fn references(args: &[Vec<u8>]) -> Vec<&[u8]> {
    args.iter().map(Vec::as_slice).collect()
}

impl Backend {
    pub fn new(upstream: Upstream) -> Self {
        Self { upstream }
    }

    pub async fn connect(
        &self,
        database: i128,
        auth: Option<&Credentials>,
    ) -> Result<Client, Failure> {
        let number = database_number(database)?;
        Ok(self
            .upstream
            .connect(number, auth.map(Credentials::pair))
            .await?)
    }

    pub async fn execute(
        &self,
        database: i128,
        auth: Option<&Credentials>,
        name: &str,
        args: &[Vec<u8>],
        parent: &Context,
    ) -> Result<Value, Failure> {
        checked(name)?;
        validate_frame(name, args)?;
        let operation = Operation::start(
            "rivet.execute",
            vec![
                KeyValue::new("db.system.name", "rivet"),
                KeyValue::new("db.operation.name", name.to_ascii_uppercase()),
                KeyValue::new("db.namespace", database.to_string()),
            ],
            parent,
        );
        let outcome = async {
            let mut client = self.connect(database, auth).await?;
            Ok(client.call(name, &references(args)).await?)
        }
        .await;
        operation.finish(&outcome);
        outcome
    }

    pub async fn transact(
        &self,
        database: i128,
        auth: Option<&Credentials>,
        commands: &[Command],
        rollback: bool,
        parent: &Context,
    ) -> Result<Value, Failure> {
        if !(1..=MAX_COMMANDS).contains(&commands.len()) {
            return Err(Failure::input("expected between 1 and 4096 commands"));
        }
        for command in commands {
            checked(&command.name)?;
            validate_frame(&command.name, &command.args)?;
        }
        let operation = Operation::start(
            "rivet.transaction",
            vec![
                KeyValue::new("db.system.name", "rivet"),
                KeyValue::new("db.namespace", database.to_string()),
                KeyValue::new("db.operation.batch.size", commands.len() as i64),
            ],
            parent,
        );
        let outcome = async {
            let mut client = self.connect(database, auth).await?;
            let mode: &[&[u8]] = if rollback { &[b"ROLLBACK"] } else { &[] };
            client.call("MULTI", mode).await?;
            for command in commands {
                client
                    .call(&command.name, &references(&command.args))
                    .await?;
            }
            Ok(client.call("EXEC", &[]).await?)
        }
        .await;
        operation.finish(&outcome);
        outcome
    }
}

#[derive(Debug, PartialEq)]
pub struct Change {
    pub revision: u64,
    pub key: Bytes,
    pub value: Value,
}

#[derive(Debug, PartialEq)]
pub struct Batch {
    pub snapshot: bool,
    pub epoch: Bytes,
    pub revision: u64,
    pub changes: Vec<Change>,
}

fn revision_of(value: &Value) -> Option<u64> {
    value.int().and_then(|number| u64::try_from(number).ok())
}

fn key_of(value: &Value) -> Option<Bytes> {
    value.text().map(Bytes::copy_from_slice)
}

pub fn parse_snapshot(reply: Value) -> Result<Batch, Failure> {
    let invalid = || Failure::malformed("invalid snapshot reply");
    let Some([epoch, revision, entries]) = reply.items() else {
        return Err(invalid());
    };
    let epoch = key_of(epoch).ok_or_else(invalid)?;
    let revision = revision_of(revision).ok_or_else(invalid)?;
    let changes = entries
        .pairs()
        .ok_or_else(invalid)?
        .iter()
        .map(|(key, value)| {
            Ok(Change {
                revision,
                key: key_of(key).ok_or_else(invalid)?,
                value: value.clone(),
            })
        })
        .collect::<Result<_, Failure>>()?;
    Ok(Batch {
        snapshot: true,
        epoch,
        revision,
        changes,
    })
}

pub fn parse_changes(cursor: Cursor, rows: Vec<Value>) -> Result<Batch, Failure> {
    let invalid = || Failure::malformed("invalid change row");
    let changes = rows
        .into_iter()
        .map(|row| match row.into_items().as_deref() {
            Some([revision, key, value]) => Ok(Change {
                revision: revision_of(revision).ok_or_else(invalid)?,
                key: key_of(key).ok_or_else(invalid)?,
                value: value.clone(),
            }),
            _ => Err(invalid()),
        })
        .collect::<Result<_, Failure>>()?;
    Ok(Batch {
        snapshot: false,
        epoch: cursor.epoch,
        revision: cursor.revision,
        changes,
    })
}

pub async fn read_batch(
    client: &mut Client,
    pattern: &[u8],
    epoch: &Bytes,
    revision: u64,
) -> Result<Batch, Failure> {
    if epoch.is_empty() {
        let reply = client.call("RVSNAPSHOT", &[b"MATCH", pattern]).await?;
        return parse_snapshot(reply);
    }
    let start = Cursor {
        epoch: epoch.clone(),
        revision,
    };
    let (cursor, rows) = client.changes(&start, CHANGE_LIMIT, Some(pattern)).await?;
    parse_changes(cursor, rows)
}

impl Batch {
    pub fn advances(&self, epoch: &Bytes, revision: u64) -> bool {
        self.snapshot || self.revision != revision || self.epoch != epoch
    }

    pub fn json(&self) -> Json {
        json!({
            "snapshot": self.snapshot,
            "epoch": String::from_utf8_lossy(&self.epoch),
            "revision": self.revision.to_string(),
            "changes": self
                .changes
                .iter()
                .map(|change| json!({
                    "revision": change.revision.to_string(),
                    "key": encode_base64(&change.key),
                    "value": json_value(&change.value),
                }))
                .collect::<Vec<_>>(),
        })
    }

    pub fn proto(&self) -> proto::ChangeBatch {
        proto::ChangeBatch {
            snapshot: self.snapshot,
            epoch: self.epoch.to_vec(),
            revision: self.revision,
            changes: self
                .changes
                .iter()
                .map(|change| proto::Change {
                    revision: change.revision,
                    key: change.key.to_vec(),
                    value: Some(proto_value(&change.value)),
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(data: &[u8]) -> Value {
        Value::Bulk(Bytes::copy_from_slice(data))
    }

    #[test]
    fn checks_database_range() {
        assert_eq!(database_number(0).unwrap(), 0);
        assert_eq!(database_number(15).unwrap(), 15);
        for invalid in [-1, 16, 256, i128::MAX] {
            assert_eq!(
                database_number(invalid).unwrap_err().message(),
                "database must be between 0 and 15"
            );
        }
    }

    #[test]
    fn encodes_snapshot_batches() {
        let reply = Value::Array(vec![
            bulk(b"abc-0"),
            Value::Int(15),
            Value::Map(vec![
                (bulk(b"snap:b"), bulk(b"2")),
                (bulk(b"snap:a"), bulk(b"\x01")),
            ]),
        ]);
        let batch = parse_snapshot(reply).unwrap();
        assert_eq!(
            serde_json::to_string(&batch.json()).unwrap(),
            concat!(
                r#"{"snapshot":true,"epoch":"abc-0","revision":"15","changes":["#,
                r#"{"revision":"15","key":"c25hcDpi","value":{"bytes":"Mg=="}},"#,
                r#"{"revision":"15","key":"c25hcDph","value":{"bytes":"AQ=="}}]}"#
            )
        );
        assert!(batch.advances(&Bytes::from_static(b"abc-0"), 15));
    }

    #[test]
    fn encodes_change_batches() {
        let cursor = Cursor {
            epoch: Bytes::from_static(b"abc-0"),
            revision: 17,
        };
        let rows = vec![
            Value::Array(vec![Value::Int(16), bulk(b"k"), bulk(b"new")]),
            Value::Array(vec![Value::Int(17), bulk(b"k"), Value::Null]),
        ];
        let batch = parse_changes(cursor, rows).unwrap();
        assert_eq!(
            batch.json(),
            json!({
                "snapshot": false,
                "epoch": "abc-0",
                "revision": "17",
                "changes": [
                    {"revision": "16", "key": "aw==", "value": {"bytes": "bmV3"}},
                    {"revision": "17", "key": "aw==", "value": null}
                ]
            })
        );
        assert!(batch.advances(&Bytes::from_static(b"abc-0"), 15));
        assert!(!batch.advances(&Bytes::from_static(b"abc-0"), 17));
        assert!(batch.advances(&Bytes::from_static(b"other-0"), 17));
        let message = batch.proto();
        assert!(!message.snapshot);
        assert_eq!(message.revision, 17);
        assert_eq!(message.changes[0].key, b"k");
        assert_eq!(message.changes.len(), 2);
    }

    #[test]
    fn rejects_malformed_replies() {
        assert!(
            parse_snapshot(Value::Array(vec![
                bulk(b"e"),
                Value::Int(-1),
                Value::Map(vec![])
            ]))
            .is_err()
        );
        assert!(parse_snapshot(Value::Status("OK".into())).is_err());
        let cursor = Cursor {
            epoch: Bytes::from_static(b"e"),
            revision: 1,
        };
        assert!(parse_changes(cursor, vec![Value::Array(vec![Value::Int(1)])]).is_err());
    }
}
