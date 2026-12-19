use super::{Member, Shards, node::view, now_ms, sha256_hex, slot};
use crate::{Error, Result};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use rivet_wire::{
    resp::{self, Resp},
    rvt1::{self, Value},
    tls::{self, Connector},
};
use rustls::ClientConfig;
use std::{
    io,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

pub const CUT_CHANGED: &str = "cluster cut changed";
pub const PARALLEL: usize = 8;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const CALL_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_ATTEMPTS: usize = 8;
const PART_ROWS: usize = 64;
const PART_BYTES: usize = 4 << 20;

pub fn cut_changed() -> Error {
    Error::unavailable(CUT_CHANGED)
}

pub fn is_cut_changed(error: &Error) -> bool {
    matches!(error, Error::Unavailable(message) if message == CUT_CHANGED)
}

fn peer_unavailable() -> Error {
    Error::unavailable("shard peer unavailable")
}

pub type PeerTls = std::result::Result<Arc<ClientConfig>, String>;

pub struct Peers {
    addresses: Vec<(String, u16)>,
    password: Option<Vec<u8>>,
    tls: Option<PeerTls>,
    idle: Vec<Mutex<Vec<resp::Client>>>,
}

impl Peers {
    pub fn new(members: &[Member], password: Option<Vec<u8>>, tls: Option<PeerTls>) -> Self {
        Self {
            addresses: members
                .iter()
                .map(|member| (member.host.clone(), member.port))
                .collect(),
            password,
            tls,
            idle: members.iter().map(|_| Mutex::new(Vec::new())).collect(),
        }
    }

    async fn connect(&self, index: usize) -> Result<resp::Client> {
        let (host, port) = &self.addresses[index];
        let connector = match &self.tls {
            None => None,
            Some(Ok(config)) => Some(Connector::new(config.clone(), host.clone())),
            Some(Err(_)) => return Err(peer_unavailable()),
        };
        let stream = tls::connect(host, *port, connector.as_ref(), Some(CONNECT_TIMEOUT))
            .await
            .map_err(|_| peer_unavailable())?;
        let mut client = resp::Client::open(stream, Some(CALL_TIMEOUT));
        if let Some(password) = &self.password {
            client
                .authenticate(Some(b"admin"), password)
                .await
                .map_err(|_| peer_unavailable())?;
        }
        Ok(client)
    }

    fn checkout(&self, index: usize) -> Option<resp::Client> {
        self.idle[index]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
    }

    fn checkin(&self, index: usize, client: resp::Client) {
        if client.is_broken() {
            return;
        }
        let mut idle = self.idle[index]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if idle.len() < PARALLEL {
            idle.push(client);
        }
    }

    pub async fn call(&self, index: usize, op: &str, args: &[&[u8]]) -> Result<Value> {
        let mut command: Vec<&[u8]> = Vec::with_capacity(args.len() + 2);
        command.push(b"RVCLUSTER");
        command.push(op.as_bytes());
        command.extend_from_slice(args);
        let (mut client, mut reused) = match self.checkout(index) {
            Some(client) => (client, true),
            None => (self.connect(index).await?, false),
        };
        let outcome = loop {
            let outcome = client.call(&command).await;
            match &outcome {
                Err(rvt1::Error::Io(error))
                    if reused && error.kind() != io::ErrorKind::TimedOut =>
                {
                    client = self.connect(index).await?;
                    reused = false;
                }
                _ => break outcome,
            }
        };
        self.checkin(index, client);
        match outcome {
            Ok(value) => Ok(value),
            Err(rvt1::Error::Server(text)) if text.starts_with("TRYAGAIN") => {
                Err(if text.contains(CUT_CHANGED) {
                    cut_changed()
                } else {
                    Error::unavailable("participant unavailable")
                })
            }
            Err(_) => Err(peer_unavailable()),
        }
    }
}

pub struct SnapshotCut {
    pub epoch: String,
    pub revision: u64,
    pub stamp: String,
    pub now: i64,
}

impl SnapshotCut {
    pub fn reply(&self) -> Vec<u8> {
        Resp::Array(vec![
            Resp::from(self.epoch.as_str()),
            Resp::from(self.revision),
            Resp::from(self.stamp.as_str()),
            Resp::from(self.now),
        ])
        .to_vec()
    }
}

pub fn part_reply(cursor: Option<Vec<u8>>, rows: Vec<(Bytes, Resp)>) -> Vec<u8> {
    Resp::Array(vec![
        Resp::from(cursor),
        Resp::Array(
            rows.into_iter()
                .map(|(key, value)| Resp::Array(vec![Resp::Bulk(key), value]))
                .collect(),
        ),
    ])
    .to_vec()
}

fn decode_part(reply: Value) -> Result<(Option<Vec<u8>>, Vec<Resp>)> {
    let invalid = || Error::invalid("invalid snapshot part");
    let [cursor, batch]: [Value; 2] = reply
        .into_items()
        .and_then(|items| items.try_into().ok())
        .ok_or_else(invalid)?;
    let cursor = match cursor {
        Value::Null => None,
        other => Some(other.text().ok_or_else(invalid)?.to_vec()),
    };
    let mut items = Vec::new();
    for row in batch.into_items().ok_or_else(invalid)? {
        items.extend(
            row.into_items()
                .ok_or_else(invalid)?
                .into_iter()
                .map(Resp::from),
        );
    }
    Ok((cursor, items))
}

impl Shards {
    pub async fn cut_info(&self) -> Result<SnapshotCut> {
        let mut local = self.local.lock().await;
        let cut = self.cut(&mut local).await?;
        Ok(SnapshotCut {
            epoch: cut.state.epoch().to_owned(),
            revision: cut.state.seq(),
            stamp: sha256_hex(&cut.head),
            now: now_ms(),
        })
    }

    pub async fn part(
        &self,
        stamp: &[u8],
        now: i128,
        cursor: &[u8],
    ) -> Result<(Option<Vec<u8>>, Vec<(Bytes, Resp)>)> {
        let now = i64::try_from(now)
            .ok()
            .filter(|now| *now > 0 && (cursor == b"0" || cursor.starts_with(b"1")))
            .ok_or_else(|| Error::invalid("invalid snapshot cursor"))?;
        let mut local = self.local.lock().await;
        let cut = self.cut(&mut local).await?;
        if stamp != sha256_hex(&cut.head).as_bytes() {
            return Err(cut_changed());
        }
        let after = (cursor != b"0").then(|| &cursor[1..]);
        let page = local.volume.page(now, after, PART_ROWS + 1)?;
        let mut rows = Vec::new();
        let mut last = Vec::new();
        let mut size = 0usize;
        for (count, row) in page.into_iter().enumerate() {
            if count == PART_ROWS || size > PART_BYTES {
                return Ok((Some([b"1".as_slice(), &last].concat()), rows));
            }
            last = row.ident;
            if cut.state.owner(slot(&row.key)) == self.member {
                let value = view(&mut local.worker, &row.image).await?;
                size += row.key.len() + row.image.len();
                rows.push((Bytes::from(row.key), value));
            }
        }
        Ok((None, rows))
    }

    async fn collect(&self, index: usize, stamp: &str, now: i64) -> Result<Vec<Resp>> {
        let mut cursor = Some(b"0".to_vec());
        let mut items = Vec::new();
        let moment = now.to_string();
        while let Some(current) = cursor {
            if index == self.member {
                let (next, rows) = self
                    .part(stamp.as_bytes(), i128::from(now), &current)
                    .await?;
                items.extend(
                    rows.into_iter()
                        .flat_map(|(key, value)| [Resp::Bulk(key), value]),
                );
                cursor = next;
            } else {
                let reply = self
                    .peers
                    .call(
                        index,
                        "SNAPSHOTPART",
                        &[stamp.as_bytes(), moment.as_bytes(), &current],
                    )
                    .await?;
                let (next, batch) = decode_part(reply)?;
                items.extend(batch);
                cursor = next;
            }
        }
        Ok(items)
    }

    pub async fn snapshot(&self) -> Result<Vec<u8>> {
        for _ in 0..SNAPSHOT_ATTEMPTS {
            let cut = self.cut_info().await?;
            let collected = stream::iter(
                (0..self.members.len()).map(|index| self.collect(index, &cut.stamp, cut.now)),
            )
            .buffered(PARALLEL)
            .try_collect::<Vec<_>>()
            .await;
            let groups = match collected {
                Err(error) if is_cut_changed(&error) => continue,
                other => other?,
            };
            if self.cut_info().await?.stamp == cut.stamp {
                return Ok(Resp::Array(vec![
                    Resp::from(cut.epoch),
                    Resp::from(cut.revision),
                    Resp::Array(groups.into_iter().flatten().collect()),
                ])
                .to_vec());
            }
        }
        Err(Error::unavailable(
            "snapshot interrupted by concurrent commits",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognises_cut_changes() {
        assert!(is_cut_changed(&cut_changed()));
        assert_eq!(cut_changed().reply(), b"-TRYAGAIN cluster cut changed\r\n");
        assert!(!is_cut_changed(&Error::unavailable(
            "participant unavailable"
        )));
        assert!(!is_cut_changed(&Error::invalid(CUT_CHANGED)));
    }

    #[test]
    fn encodes_snapshot_replies() {
        let cut = SnapshotCut {
            epoch: "e".into(),
            revision: 4,
            stamp: "ab".into(),
            now: 9,
        };
        assert_eq!(cut.reply(), b"*4\r\n$1\r\ne\r\n:4\r\n$2\r\nab\r\n:9\r\n");
        assert_eq!(
            part_reply(
                Some(b"1k".to_vec()),
                vec![(Bytes::from_static(b"k"), Resp::Nil)]
            ),
            b"*2\r\n$2\r\n1k\r\n*1\r\n*2\r\n$1\r\nk\r\n$-1\r\n"
        );
        assert_eq!(part_reply(None, vec![]), b"*2\r\n$-1\r\n*0\r\n");
    }

    #[test]
    fn decodes_peer_parts() {
        let reply = Value::Array(vec![
            Value::Bulk(Bytes::from_static(b"1x")),
            Value::Array(vec![Value::Array(vec![
                Value::Bulk(Bytes::from_static(b"k")),
                Value::Array(vec![Value::Bulk(Bytes::from_static(b"f"))]),
            ])]),
        ]);
        let (cursor, items) = decode_part(reply).unwrap();
        assert_eq!(cursor.as_deref(), Some(b"1x".as_slice()));
        assert_eq!(
            items,
            vec![
                Resp::Bulk(Bytes::from_static(b"k")),
                Resp::Array(vec![Resp::Bulk(Bytes::from_static(b"f"))])
            ]
        );
        let (cursor, items) =
            decode_part(Value::Array(vec![Value::Null, Value::Array(vec![])])).unwrap();
        assert!(cursor.is_none() && items.is_empty());
        assert!(decode_part(Value::Array(vec![Value::Null])).is_err());
        assert!(decode_part(Value::Int(1)).is_err());
    }

    #[tokio::test]
    async fn reports_unreachable_peers() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let members = vec![Member {
            name: "a".into(),
            host: "127.0.0.1".into(),
            port,
        }];
        let peers = Peers::new(&members, None, None);
        assert_eq!(
            peers.call(0, "FETCH", &[]).await.unwrap_err().reply(),
            b"-TRYAGAIN shard peer unavailable\r\n"
        );
        let insecure = Peers::new(&members, None, Some(Err("no roots".into())));
        assert!(insecure.call(0, "GET", &[]).await.is_err());
    }
}
