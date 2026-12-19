use crate::checkpoint::Store;
use crate::event::{Event, Kind, Scope, ascii_epoch, sorted_entries};
use anyhow::anyhow;
use bytes::Bytes;
use rivet_wire::rvt1::{self, Client, Cursor, Value};

#[derive(Debug)]
pub enum Failure {
    Unavailable,
    Fatal(anyhow::Error),
}

impl<E: Into<anyhow::Error>> From<E> for Failure {
    fn from(error: E) -> Self {
        Self::Fatal(error.into())
    }
}

pub fn source_failure(error: rvt1::Error) -> Failure {
    match error {
        rvt1::Error::Io(_) => Failure::Unavailable,
        rvt1::Error::Server(text) | rvt1::Error::Lagged(text) => Failure::Fatal(anyhow!(text)),
    }
}

pub trait Origin {
    async fn changes(
        &mut self,
        cursor: &Cursor,
        limit: usize,
        pattern: &[u8],
    ) -> rvt1::Result<(Cursor, Vec<Value>)>;

    async fn snapshot(&mut self, pattern: &[u8]) -> rvt1::Result<Value>;
}

impl Origin for Client {
    async fn changes(
        &mut self,
        cursor: &Cursor,
        limit: usize,
        pattern: &[u8],
    ) -> rvt1::Result<(Cursor, Vec<Value>)> {
        Client::changes(self, cursor, limit, Some(pattern)).await
    }

    async fn snapshot(&mut self, pattern: &[u8]) -> rvt1::Result<Value> {
        self.call("RVSNAPSHOT", &[b"MATCH", pattern]).await
    }
}

pub trait Deliver {
    async fn deliver(&mut self, event: &Event) -> anyhow::Result<()>;
}

pub struct Feed<'a> {
    pub scope: Scope<'a>,
    pub batch: usize,
    pub resnapshot: bool,
    pub identity: &'a str,
}

fn exactly<const N: usize>(value: Value, what: &str) -> Result<[Value; N], Failure> {
    value
        .into_items()
        .and_then(|items| <[Value; N]>::try_from(items).ok())
        .ok_or_else(|| Failure::Fatal(anyhow!("invalid {what}")))
}

impl Feed<'_> {
    pub async fn advance(
        &self,
        store: &mut Store,
        origin: &mut impl Origin,
        sink: &mut impl Deliver,
    ) -> Result<bool, Failure> {
        let session = store.begin()?;
        let record = session.read()?;
        if let Some(record) = &record
            && record.identity.as_deref() != Some(self.identity)
        {
            return Err(Failure::Fatal(anyhow!(
                "checkpoint belongs to another source, filter or destination"
            )));
        }
        let mut previous = None;
        let mut position = None;
        if let Some(record) = &record {
            let (epoch, revision) = record.position()?;
            previous = Some(revision);
            let cursor = Cursor {
                epoch: Bytes::from(epoch),
                revision: u64::try_from(revision)
                    .map_err(|_| anyhow!("checkpoint revision {revision} is negative"))?,
            };
            match origin
                .changes(&cursor, self.batch, self.scope.pattern.as_bytes())
                .await
            {
                Ok((next, rows)) => {
                    let revision = i64::try_from(next.revision)?;
                    let epoch = ascii_epoch(&next.epoch)?;
                    for row in rows {
                        self.change(epoch, row, sink).await?;
                    }
                    position = Some((next.epoch.to_vec(), revision));
                }
                Err(rvt1::Error::Lagged(_)) if self.resnapshot => {}
                Err(error) => return Err(source_failure(error)),
            }
        }
        let snapshot = position.is_none();
        let (epoch, revision) = match position {
            Some(position) => position,
            None => self.snapshot(origin, sink).await?,
        };
        session.write(self.identity, &epoch, revision)?;
        session.commit()?;
        Ok(snapshot || previous != Some(revision))
    }

    async fn change(
        &self,
        epoch: &str,
        row: Value,
        sink: &mut impl Deliver,
    ) -> Result<(), Failure> {
        let [revision, key, value] = exactly(row, "change row")?;
        let revision = revision
            .int()
            .ok_or_else(|| anyhow!("invalid change revision {revision:?}"))?;
        let kind = if value.is_null() {
            Kind::Delete
        } else {
            Kind::Put
        };
        let entry = match &key {
            Value::Bulk(key) => Some((key.as_ref(), &value)),
            Value::Null => None,
            other => return Err(Failure::Fatal(anyhow!("invalid change key {other:?}"))),
        };
        let event = self.scope.event(epoch, revision, kind, entry)?;
        sink.deliver(&event).await?;
        Ok(())
    }

    async fn snapshot(
        &self,
        origin: &mut impl Origin,
        sink: &mut impl Deliver,
    ) -> Result<(Vec<u8>, i64), Failure> {
        let reply = origin
            .snapshot(self.scope.pattern.as_bytes())
            .await
            .map_err(source_failure)?;
        let [epoch, revision, values] = exactly(reply, "snapshot reply")?;
        let epoch = epoch
            .into_bulk()
            .ok_or_else(|| anyhow!("invalid snapshot epoch"))?;
        let revision = revision
            .int()
            .ok_or_else(|| anyhow!("invalid snapshot revision {revision:?}"))?;
        let pairs = values
            .pairs()
            .ok_or_else(|| anyhow!("invalid snapshot values"))?;
        let text = ascii_epoch(&epoch)?;
        let entries = sorted_entries(pairs)?;
        sink.deliver(
            &self
                .scope
                .event(text, revision, Kind::SnapshotBegin, None)?,
        )
        .await?;
        for (key, value) in entries {
            let event = self
                .scope
                .event(text, revision, Kind::SnapshotRow, Some((key, value)))?;
            sink.deliver(&event).await?;
        }
        sink.deliver(&self.scope.event(text, revision, Kind::SnapshotEnd, None)?)
            .await?;
        Ok((epoch.to_vec(), revision))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::VecDeque, path::Path, time::Duration};

    #[derive(Default)]
    struct Scripted {
        changes: VecDeque<rvt1::Result<(Cursor, Vec<Value>)>>,
        snapshots: VecDeque<rvt1::Result<Value>>,
        requested: Vec<Cursor>,
    }

    impl Origin for Scripted {
        async fn changes(
            &mut self,
            cursor: &Cursor,
            _limit: usize,
            _pattern: &[u8],
        ) -> rvt1::Result<(Cursor, Vec<Value>)> {
            self.requested.push(cursor.clone());
            self.changes.pop_front().unwrap()
        }

        async fn snapshot(&mut self, _pattern: &[u8]) -> rvt1::Result<Value> {
            self.snapshots.pop_front().unwrap()
        }
    }

    #[derive(Default)]
    struct Collected {
        bodies: Vec<String>,
        fail_after: Option<usize>,
    }

    impl Deliver for Collected {
        async fn deliver(&mut self, event: &Event) -> anyhow::Result<()> {
            if self.fail_after == Some(self.bodies.len()) {
                anyhow::bail!("destination refused");
            }
            assert!(event.body.ends_with(&format!(",\"id\":\"{}\"}}", event.id)));
            self.bodies.push(event.body.clone());
            Ok(())
        }
    }

    fn bulk(data: &[u8]) -> Value {
        Value::Bulk(Bytes::copy_from_slice(data))
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn store(path: &Path) -> Store {
        Store::open(path, Duration::from_secs(5)).unwrap()
    }

    const PYTHON_SNAPSHOT: &str = r#"{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_begin","id":"85a07cbeb83c1684d5f48e35e385920d40fa532d83f9daac1e37b432dda39aea"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTph","value":{"map":[["ZjI=",{"bytes":"eA=="}],["ZmllbGQ=",{"bytes":"/w=="}]]},"id":"7bbab4a3cfb6d8c42789bbc77ef5b0e86ad89f2119484fb8f54ee9a0f73bb84e"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTpi","value":{"bytes":"AA=="},"id":"5b6551da59463c2b7ded6434d12ab6e61a0a7c740826cb58ba7f178160d60315"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTpl","value":{"set":[]},"id":"ab643caae6182487e9722e29e1efc38e81122f265f70fa9ba3e2710e4b4a17fa"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTps","value":[{"bytes":"eA=="},5,null,"st\u2713"],"id":"2d44a9b77205d5b5830e816c9d198c440f527d60a780417cdc797b5446482a44"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTpu","value":42,"id":"b5358b70f418692debf386a24d8dc0db7d77d91c360390cfec502a5a34c8f97e"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTpz","value":{"set":[{"bytes":"bTE="},{"bytes":"bTI="}]},"id":"347210f2e31e71a3b36866892b18c349cff35fb96b406ce4eacb92ad2725c385"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTp6","value":{"map":[]},"id":"3fc21139638222f922be9f82b848be1ef543f9f4fd29f4367c6d3723b8ce9f4c"}
{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_end","id":"5ba398f0318fb8de1d1d73007d3da4eba8f66877ba42a73cb8435ad75d87318e"}"#;

    const PYTHON_CHANGES: &str = r#"{"source":"caf\u00e9 \u2615 \"q\"\n\ud83d\ude00","database":3,"pattern":"d\u00e4t\u00e4:*","epoch":"e2","revision":8,"kind":"put","key":"azE=","value":{"bytes":"dg=="},"id":"c16b1433c2e855d33ac571acd50a84952c93c39136900433023f1ce21499e8d8"}
{"source":"caf\u00e9 \u2615 \"q\"\n\ud83d\ude00","database":3,"pattern":"d\u00e4t\u00e4:*","epoch":"e2","revision":9,"kind":"delete","key":"azI=","value":null,"id":"a76455ca3eb981640c7d2a231e1d8c288252ad5bd6663979d516dced31e84b67"}"#;

    fn python_snapshot_values() -> Value {
        Value::Map(vec![
            (bulk(b"data:b"), bulk(b"\x00")),
            (
                bulk(b"data:a"),
                Value::Map(vec![
                    (bulk(b"field"), bulk(b"\xff")),
                    (bulk(b"f2"), bulk(b"x")),
                ]),
            ),
            (bulk(b"data:s"), Value::Set(vec![bulk(b"m2"), bulk(b"m1")])),
            (
                bulk(b"data:l"),
                Value::Array(vec![
                    bulk(b"x"),
                    Value::Int(5),
                    Value::Null,
                    Value::Status("st\u{2713}".into()),
                ]),
            ),
            (bulk(b"data:n"), Value::Int(42)),
            (bulk(b"data:e"), Value::Set(vec![])),
            (bulk(b"data:z"), Value::Map(vec![])),
        ])
    }

    #[test]
    fn snapshot_events_match_python_byte_for_byte() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = store(&directory.path().join("c.sqlite"));
        let feed = Feed {
            scope: Scope {
                source: "test",
                database: 0,
                pattern: "data:*",
            },
            batch: 256,
            resnapshot: false,
            identity: "ident",
        };
        let mut origin = Scripted::default();
        origin.snapshots.push_back(Ok(Value::Array(vec![
            bulk(b"e1"),
            Value::Int(7),
            python_snapshot_values(),
        ])));
        let mut sink = Collected::default();
        assert!(block_on(feed.advance(&mut store, &mut origin, &mut sink)).unwrap());
        assert_eq!(sink.bodies.join("\n"), PYTHON_SNAPSHOT);
        let record = store.begin().unwrap().read().unwrap().unwrap();
        assert_eq!(record.identity.as_deref(), Some("ident"));
        assert_eq!(record.position().unwrap(), (b"e1".to_vec(), 7));
    }

    #[test]
    fn change_events_match_python_and_follow_new_epoch() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = store(&directory.path().join("c.sqlite"));
        {
            let session = store.begin().unwrap();
            session.write("ident", b"e1", 7).unwrap();
            session.commit().unwrap();
        }
        let feed = Feed {
            scope: Scope {
                source: "caf\u{e9} \u{2615} \"q\"\n\u{1f600}",
                database: 3,
                pattern: "d\u{e4}t\u{e4}:*",
            },
            batch: 256,
            resnapshot: false,
            identity: "ident",
        };
        let mut origin = Scripted::default();
        let rows = vec![
            Value::Array(vec![Value::Int(8), bulk(b"k1"), bulk(b"v")]),
            Value::Array(vec![Value::Int(9), bulk(b"k2"), Value::Null]),
        ];
        origin.changes.push_back(Ok((
            Cursor {
                epoch: Bytes::from_static(b"e2"),
                revision: 9,
            },
            rows,
        )));
        origin.changes.push_back(Ok((
            Cursor {
                epoch: Bytes::from_static(b"e2"),
                revision: 9,
            },
            vec![],
        )));
        let mut sink = Collected::default();
        assert!(block_on(feed.advance(&mut store, &mut origin, &mut sink)).unwrap());
        assert_eq!(sink.bodies.join("\n"), PYTHON_CHANGES);
        assert!(!block_on(feed.advance(&mut store, &mut origin, &mut sink)).unwrap());
        assert_eq!(
            origin.requested,
            [
                Cursor {
                    epoch: Bytes::from_static(b"e1"),
                    revision: 7
                },
                Cursor {
                    epoch: Bytes::from_static(b"e2"),
                    revision: 9
                }
            ]
        );
    }

    #[test]
    fn failed_delivery_keeps_the_checkpoint() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = store(&directory.path().join("c.sqlite"));
        let feed = Feed {
            scope: Scope {
                source: "s",
                database: 0,
                pattern: "*",
            },
            batch: 1,
            resnapshot: false,
            identity: "ident",
        };
        let mut origin = Scripted::default();
        origin.snapshots.push_back(Ok(Value::Array(vec![
            bulk(b"e1"),
            Value::Int(3),
            Value::Map(vec![(bulk(b"k"), bulk(b"v"))]),
        ])));
        let mut sink = Collected {
            fail_after: Some(1),
            ..Default::default()
        };
        assert!(matches!(
            block_on(feed.advance(&mut store, &mut origin, &mut sink)),
            Err(Failure::Fatal(_))
        ));
        assert_eq!(store.begin().unwrap().read().unwrap(), None);
    }

    #[test]
    fn lag_requires_resnapshot_and_identity_must_match() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = store(&directory.path().join("c.sqlite"));
        {
            let session = store.begin().unwrap();
            session.write("ident", b"e1", 7).unwrap();
            session.commit().unwrap();
        }
        let mut feed = Feed {
            scope: Scope {
                source: "s",
                database: 0,
                pattern: "*",
            },
            batch: 16,
            resnapshot: false,
            identity: "other",
        };
        let mut sink = Collected::default();
        let mut origin = Scripted::default();
        match block_on(feed.advance(&mut store, &mut origin, &mut sink)) {
            Err(Failure::Fatal(error)) => assert_eq!(
                error.to_string(),
                "checkpoint belongs to another source, filter or destination"
            ),
            other => panic!("unexpected {other:?}"),
        }
        feed.identity = "ident";
        origin
            .changes
            .push_back(Err(rvt1::Error::Lagged("LAGGED gap".into())));
        match block_on(feed.advance(&mut store, &mut origin, &mut sink)) {
            Err(Failure::Fatal(error)) => assert_eq!(error.to_string(), "LAGGED gap"),
            other => panic!("unexpected {other:?}"),
        }
        feed.resnapshot = true;
        origin
            .changes
            .push_back(Err(rvt1::Error::Lagged("LAGGED gap".into())));
        origin.snapshots.push_back(Ok(Value::Array(vec![
            bulk(b"e9"),
            Value::Int(7),
            Value::Map(vec![]),
        ])));
        assert!(block_on(feed.advance(&mut store, &mut origin, &mut sink)).unwrap());
        assert_eq!(sink.bodies.len(), 2);
        let record = store.begin().unwrap().read().unwrap().unwrap();
        assert_eq!(record.position().unwrap(), (b"e9".to_vec(), 7));
        origin
            .changes
            .push_back(Err(rvt1::Error::Io(std::io::Error::other("closed"))));
        assert!(matches!(
            block_on(feed.advance(&mut store, &mut origin, &mut sink)),
            Err(Failure::Unavailable)
        ));
    }
}
