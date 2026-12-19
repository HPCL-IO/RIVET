use super::{Shards, parse_int, peers::part_reply, transactions::entries_reply};
use crate::{
    Error, Result,
    session::{Handler, Session, bulk, password_matches},
};
use bytes::Bytes;
use std::sync::Arc;

const OK: &[u8] = b"+OK\r\n";

pub struct Connection {
    pub session: Session,
    pub admin: bool,
}

pub struct Service {
    pub node: Arc<Shards>,
    password: Option<Vec<u8>>,
    admin: Option<Vec<u8>>,
}

impl Service {
    pub fn new(node: Arc<Shards>, password: Option<Vec<u8>>, admin: Option<Vec<u8>>) -> Self {
        Self {
            node,
            password,
            admin,
        }
    }

    async fn rvcluster(&self, admin: bool, args: &[Bytes]) -> Result<Vec<u8>> {
        let restricted = self.admin.is_some() && !admin;
        let sub = args
            .get(1)
            .map(|a| a.to_ascii_uppercase())
            .unwrap_or_default();
        match (sub.as_slice(), args.len()) {
            (b"FETCH", count) if count >= 5 => {
                if restricted {
                    return Ok(b"-NOPERM shard peer credentials required\r\n".to_vec());
                }
                let rows = self
                    .node
                    .fetch(&args[2], parse_int(&args[3])?, &args[4..])
                    .await?;
                Ok(entries_reply(&rows))
            }
            (b"GET", 3) => self.node.get_key(&args[2]).await,
            (b"SNAPSHOT", 2) => self.node.snapshot().await,
            (b"SNAPSHOTCUT", 2) => Ok(self.node.cut_info().await?.reply()),
            (b"SNAPSHOTPART", 5) => {
                let (cursor, rows) = self
                    .node
                    .part(&args[2], parse_int(&args[3])?, &args[4])
                    .await?;
                Ok(part_reply(cursor, rows))
            }
            (b"MOVE", 4) => {
                if restricted {
                    return Ok(b"-NOPERM administrator required\r\n".to_vec());
                }
                self.node.initiate(parse_int(&args[2])?, &args[3]).await
            }
            _ => self.node.feed(&args[1..]).await,
        }
    }

    async fn dispatch(&self, state: &mut Connection, args: &[Bytes]) -> Result<Vec<u8>> {
        let op = args[0].to_ascii_uppercase();
        if op == b"AUTH" && args.len() == 3 && args[1].as_ref() == b"admin" {
            state.admin = password_matches(self.admin.as_deref(), &args[2]);
            state.session.authed = state.admin;
            return Ok(if state.admin {
                OK.to_vec()
            } else {
                b"-WRONGPASS invalid credentials\r\n".to_vec()
            });
        }
        if op == b"AUTH" {
            state.admin = false;
        }
        if state.session.authed && state.session.queue.is_none() {
            match op.as_slice() {
                b"CLUSTER" => return self.node.cluster(&args[1..]).await,
                b"RVCLUSTER" => return self.rvcluster(state.admin, args).await,
                b"SELECT" if args.len() != 2 || args[1].as_ref() != b"0" => {
                    return Ok(b"-ERR cluster mode supports database zero\r\n".to_vec());
                }
                b"READONLY" | b"READWRITE" => return Ok(OK.to_vec()),
                b"INFO" => return Ok(bulk(b"cluster_enabled:1\r\n")),
                b"COMMAND" => return self.node.command_info(&args[1..]).await,
                _ => {}
            }
        }
        state
            .session
            .command(&*self.node, self.password.as_deref(), args)
            .await
    }
}

impl Handler for Service {
    type State = Connection;

    fn open(&self) -> Connection {
        Connection {
            session: Session::new(self.password.as_deref()),
            admin: false,
        }
    }

    async fn command(&self, state: &mut Connection, args: Vec<Bytes>) -> Result<Vec<u8>> {
        match self.dispatch(state, &args).await {
            Err(error) if error.is_transport() => {
                self.node.detach().await;
                Err(Error::unavailable("shard storage or worker unavailable"))
            }
            outcome => outcome,
        }
    }
}
