use crate::{
    Error, Result,
    etcd::{Etcd, Head, RETENTION, raw, upper},
};
use clap::Args;
use rivet_wire::rvt1::{Client, Endpoint, Value};
use serde_json::Value as Json;
use std::{io, path::PathBuf};

#[derive(Args, Clone, Debug)]
pub struct WorkerArgs {
    #[arg(long, default_value = "127.0.0.1")]
    pub worker_host: String,
    #[arg(long, default_value_t = 6380)]
    pub worker_port: u16,
    #[arg(long, required = true)]
    pub worker_password_file: PathBuf,
}

pub struct Worker {
    endpoint: Endpoint,
    password: Vec<u8>,
    pub client: Option<Client>,
    pub position: Option<(String, u64)>,
}

impl Worker {
    pub fn new(args: &WorkerArgs) -> io::Result<Self> {
        Ok(Self::with_password(
            Endpoint::new(args.worker_host.clone(), args.worker_port),
            crate::cli::read_secret(&args.worker_password_file)?,
        ))
    }

    pub fn with_password(endpoint: Endpoint, password: Vec<u8>) -> Self {
        Self {
            endpoint,
            password,
            client: None,
            position: None,
        }
    }

    pub fn close(&mut self) {
        self.client = None;
        self.position = None;
    }

    pub async fn attach(&mut self) -> Result<()> {
        if self.client.is_some() {
            return Ok(());
        }
        let mut client = Client::connect(&self.endpoint).await?;
        client.call("AUTH", &[&self.password]).await?;
        client.call("RVREPL", &[b"ATTACH"]).await?;
        self.client = Some(client);
        Ok(())
    }

    pub fn client(&mut self) -> Result<&mut Client> {
        self.client.as_mut().ok_or_else(|| {
            Error::Io(io::Error::new(
                io::ErrorKind::NotConnected,
                "worker is not attached",
            ))
        })
    }

    pub async fn call(&mut self, name: &str, args: &[&[u8]]) -> Result<Value> {
        Ok(self.client()?.call(name, args).await?)
    }

    pub async fn patch(&mut self, database: u64, key: &[u8], image: Option<&[u8]>) -> Result<()> {
        let database = database.to_string();
        let mut args: Vec<&[u8]> = vec![b"PATCH", database.as_bytes(), key];
        args.extend(image);
        self.call("RVREPL", &args).await.map(drop)
    }

    pub async fn sync(&mut self, store: &Etcd, head: &Head) -> Result<()> {
        let current = self.position.clone();
        self.attach().await?;
        if current
            .as_ref()
            .is_some_and(|(epoch, seq)| *epoch == head.epoch && *seq == head.seq)
        {
            return Ok(());
        }
        self.position = None;
        match current {
            Some((epoch, seen))
                if epoch == head.epoch
                    && head
                        .seq
                        .checked_sub(seen)
                        .is_some_and(|gap| gap <= RETENTION) =>
            {
                self.replay(store, head, seen).await?;
            }
            _ => self.rebuild(store, head).await?,
        }
        self.position = Some((head.epoch.clone(), head.seq));
        Ok(())
    }

    async fn rebuild(&mut self, store: &Etcd, head: &Head) -> Result<()> {
        self.call("RVREPL", &[b"RESET"]).await?;
        let prefix = store.objects();
        let mut rows = store.scan(prefix.clone(), upper(&prefix), head.revision, 16);
        while let Some((key, image)) = rows.next().await? {
            let Some((&database, ident)) = key[prefix.len().min(key.len())..].split_first() else {
                return Err(Error::invalid("invalid quorum object key"));
            };
            self.patch(u64::from(database), ident, Some(&image)).await?;
        }
        Ok(())
    }

    async fn replay(&mut self, store: &Etcd, head: &Head, seen: u64) -> Result<()> {
        let mut position = seen;
        let mut rows = store.scan(
            store.event(seen + 1),
            store.event(head.seq + 1),
            head.revision,
            8,
        );
        while let Some((key, blob)) = rows.next().await? {
            position += 1;
            if key != store.event(position) {
                return Err(Error::unavailable("incomplete committed journal"));
            }
            let (database, images) = decode_record(&blob)?;
            for (key, image) in images {
                self.patch(database, &key, image.as_deref()).await?;
            }
        }
        if position != head.seq {
            return Err(Error::unavailable("missing quorum history"));
        }
        Ok(())
    }
}

pub type Record = (u64, Vec<(Vec<u8>, Option<Vec<u8>>)>);

pub fn decode_record(blob: &[u8]) -> Result<Record> {
    let invalid = || Error::invalid("invalid quorum journal record");
    let parsed: Json = serde_json::from_slice(blob).map_err(|_| invalid())?;
    let Some([_, database, images]) = parsed.as_array().map(Vec::as_slice) else {
        return Err(invalid());
    };
    let database = database.as_u64().ok_or_else(invalid)?;
    let mut rows = Vec::new();
    for row in images.as_array().ok_or_else(invalid)? {
        let Some([Json::String(key), image]) = row.as_array().map(Vec::as_slice) else {
            return Err(invalid());
        };
        let image = match image {
            Json::Null => None,
            Json::String(image) => Some(raw(image)?),
            _ => return Err(invalid()),
        };
        rows.push((raw(key)?, image));
    }
    Ok((database, rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_journal_records() {
        let (database, rows) =
            decode_record(b"[\"tok\",2,[[\"aw==\",\"aW1n\"],[\"Z29uZQ==\",null]]]").unwrap();
        assert_eq!(database, 2);
        assert_eq!(
            rows,
            vec![
                (b"k".to_vec(), Some(b"img".to_vec())),
                (b"gone".to_vec(), None)
            ]
        );
        assert!(decode_record(b"[\"tok\",2]").is_err());
        assert!(decode_record(b"[\"tok\",2,[[\"aw==\",1]]]").is_err());
        assert!(decode_record(b"[\"tok\",2,[[\"a\",null]]]").is_err());
    }

    #[tokio::test]
    async fn reports_detached_worker_as_transport_failure() {
        let mut worker = Worker::with_password(Endpoint::new("127.0.0.1", 1), Vec::new());
        assert!(worker.call("PING", &[]).await.unwrap_err().is_transport());
        assert!(
            worker
                .patch(0, b"k", None)
                .await
                .unwrap_err()
                .is_transport()
        );
    }
}
