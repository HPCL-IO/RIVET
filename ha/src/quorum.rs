use crate::{
    Error, Result,
    etcd::{Etcd, EtcdArgs, Head, Image},
    session::{Backend, Mode, bulk},
    token_hex,
    worker::{Worker, WorkerArgs},
};
use bytes::Bytes;
use rivet_wire::rvt1::Value;
use tokio::sync::Mutex;

pub const ATTEMPTS: usize = 32;

pub struct Node {
    pub store: Etcd,
    pub worker: Mutex<Worker>,
}

pub fn head_reply(head: &Head) -> Vec<u8> {
    let mut out = b"*2\r\n".to_vec();
    out.extend(bulk(head.epoch.as_bytes()));
    out.extend(format!(":{}\r\n", head.seq).into_bytes());
    out
}

pub fn decode_plan(reply: Value) -> Result<(Bytes, Vec<Image>)> {
    let invalid = || Error::invalid("invalid quorum worker plan");
    let mut parts = reply.into_items().ok_or_else(invalid)?;
    if parts.len() != 2 {
        return Err(invalid());
    }
    let images = parts
        .pop()
        .and_then(Value::into_items)
        .ok_or_else(invalid)?;
    let reply = parts.pop().and_then(Value::into_bulk).ok_or_else(invalid)?;
    let images = images
        .into_iter()
        .map(|row| match row.into_items().as_deref() {
            Some([Value::Bulk(key), Value::Bulk(image)]) => Ok((key.clone(), Some(image.clone()))),
            Some([Value::Bulk(key), Value::Null]) => Ok((key.clone(), None)),
            _ => Err(invalid()),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((reply, images))
}

async fn apply(worker: &mut Worker, database: u8, images: &[Image]) -> Result<()> {
    for (key, image) in images {
        worker
            .patch(u64::from(database), key, image.as_deref())
            .await?;
    }
    Ok(())
}

impl Node {
    pub fn new(etcd: &EtcdArgs, worker: &WorkerArgs) -> Result<Self> {
        Ok(Self {
            store: Etcd::quorum(etcd)?,
            worker: Mutex::new(Worker::new(worker)?),
        })
    }

    async fn attempt(
        &self,
        worker: &mut Worker,
        database: u8,
        frames: &[u8],
        mode: Mode,
        token: &str,
    ) -> Result<Vec<u8>> {
        let database_name = database.to_string();
        for _ in 0..ATTEMPTS {
            let head = self.store.head().await?;
            worker.sync(&self.store, &head).await?;
            if mode == Mode::Head {
                return Ok(head_reply(&head));
            }
            let plan = worker
                .call(
                    "RVREPL",
                    &[
                        b"PLAN",
                        database_name.as_bytes(),
                        mode.name().as_bytes(),
                        frames,
                    ],
                )
                .await?;
            let (reply, images) = decode_plan(plan)?;
            if images.is_empty() {
                return Ok(reply.to_vec());
            }
            if self.store.commit(&head, database, &images, token).await? {
                worker.position = None;
                match apply(worker, database, &images).await {
                    Ok(()) => worker.position = Some((head.epoch.clone(), head.seq + 1)),
                    Err(_) => worker.close(),
                }
                return Ok(reply.to_vec());
            }
        }
        Err(Error::unavailable("quorum write contention"))
    }
}

impl Backend for Node {
    async fn call(&self, database: u8, frames: Vec<u8>, mode: Mode) -> Result<Vec<u8>> {
        let token = token_hex();
        let mut worker = self.worker.lock().await;
        match self
            .attempt(&mut worker, database, &frames, mode, &token)
            .await
        {
            Err(error) if error.is_transport() => {
                worker.close();
                Err(Error::unavailable("local RIVET worker unavailable"))
            }
            outcome => outcome,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_revision_replies() {
        let head = Head {
            epoch: "abc".into(),
            seq: 42,
            revision: 7,
            blob: Vec::new(),
        };
        assert_eq!(head_reply(&head), b"*2\r\n$3\r\nabc\r\n:42\r\n");
    }

    #[test]
    fn decodes_worker_plans() {
        let plan = Value::Array(vec![
            Value::Bulk(Bytes::from_static(b"+OK\r\n")),
            Value::Array(vec![
                Value::Array(vec![
                    Value::Bulk(Bytes::from_static(b"k")),
                    Value::Bulk(Bytes::from_static(b"img")),
                ]),
                Value::Array(vec![Value::Bulk(Bytes::from_static(b"d")), Value::Null]),
            ]),
        ]);
        let (reply, images) = decode_plan(plan).unwrap();
        assert_eq!(reply.as_ref(), b"+OK\r\n");
        assert_eq!(
            images,
            vec![
                (Bytes::from_static(b"k"), Some(Bytes::from_static(b"img"))),
                (Bytes::from_static(b"d"), None),
            ]
        );
        assert!(decode_plan(Value::Array(vec![Value::Null])).is_err());
        assert!(decode_plan(Value::Int(1)).is_err());
        assert!(
            decode_plan(Value::Array(vec![
                Value::Bulk(Bytes::new()),
                Value::Array(vec![Value::Int(1)])
            ]))
            .is_err()
        );
    }
}
