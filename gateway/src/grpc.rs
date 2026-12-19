use crate::backend::{Backend, Command as Operation, read_batch};
use crate::failure::Failure;
use crate::input::credentials;
use crate::listen;
use crate::telemetry;
use crate::values::proto_value;
use bytes::Bytes;
use std::{io, path::Path, sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Request, Response, Status,
    metadata::MetadataMap,
    transport::{Identity, Server, ServerTlsConfig},
};

#[allow(clippy::all, clippy::pedantic)]
pub mod proto {
    tonic::include_proto!("rivet.v1");
}

use proto::store_server::{Store, StoreServer};

pub const RECEIVE_LIMIT: usize = 16 << 20;
pub const SEND_LIMIT: usize = 64 << 20;
pub const STOP_GRACE: Duration = Duration::from_secs(3);

pub struct StoreService {
    backend: Arc<Backend>,
}

fn last_authorization(metadata: &MetadataMap) -> Option<&[u8]> {
    metadata
        .get_all("authorization")
        .iter()
        .next_back()
        .map(|value| value.as_bytes())
}

fn database_of(number: u32) -> i128 {
    i128::from(number)
}

#[tonic::async_trait]
impl Store for StoreService {
    async fn execute(
        &self,
        request: Request<proto::Command>,
    ) -> Result<Response<proto::Value>, Status> {
        let parent = telemetry::grpc_context(request.metadata());
        let auth = credentials(last_authorization(request.metadata()))?;
        let command = request.into_inner();
        let reply = self
            .backend
            .execute(
                database_of(command.database),
                auth.as_ref(),
                &command.name,
                &command.args,
                &parent,
            )
            .await?;
        Ok(Response::new(proto_value(&reply)))
    }

    async fn transact(
        &self,
        request: Request<proto::Transaction>,
    ) -> Result<Response<proto::Value>, Status> {
        let database = request.get_ref().database;
        if request
            .get_ref()
            .commands
            .iter()
            .any(|command| command.database != 0 && command.database != database)
        {
            return Err(
                Failure::input("command database conflicts with transaction database").into(),
            );
        }
        let parent = telemetry::grpc_context(request.metadata());
        let auth = credentials(last_authorization(request.metadata()))?;
        let transaction = request.into_inner();
        let operations: Vec<Operation> = transaction
            .commands
            .into_iter()
            .map(|command| Operation {
                name: command.name,
                args: command.args,
            })
            .collect();
        let reply = self
            .backend
            .transact(
                database_of(database),
                auth.as_ref(),
                &operations,
                transaction.rollback,
                &parent,
            )
            .await?;
        Ok(Response::new(proto_value(&reply)))
    }

    type WatchStream = ReceiverStream<Result<proto::ChangeBatch, Status>>;

    async fn watch(
        &self,
        request: Request<proto::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let authorization = last_authorization(request.metadata()).map(<[u8]>::to_vec);
        let (sender, receiver) = mpsc::channel(4);
        tokio::spawn(stream_batches(
            self.backend.clone(),
            request.into_inner(),
            authorization,
            sender,
        ));
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

async fn follow(
    backend: &Backend,
    request: proto::WatchRequest,
    authorization: Option<Vec<u8>>,
    sender: &mpsc::Sender<Result<proto::ChangeBatch, Status>>,
) -> Result<(), Failure> {
    let auth = credentials(authorization.as_deref())?;
    let mut client = backend
        .connect(database_of(request.database), auth.as_ref())
        .await?;
    let pattern = if request.pattern.is_empty() {
        b"*".to_vec()
    } else {
        request.pattern
    };
    let mut epoch = Bytes::from(request.epoch);
    let mut revision = request.revision;
    while !sender.is_closed() {
        let batch = read_batch(&mut client, &pattern, &epoch, revision).await?;
        if batch.advances(&epoch, revision) {
            if sender.send(Ok(batch.proto())).await.is_err() {
                break;
            }
        } else {
            tokio::select! {
                _ = sender.closed() => break,
                _ = tokio::time::sleep(crate::http::POLL_INTERVAL) => {}
            }
        }
        epoch = batch.epoch;
        revision = batch.revision;
    }
    Ok(())
}

async fn stream_batches(
    backend: Arc<Backend>,
    request: proto::WatchRequest,
    authorization: Option<Vec<u8>>,
    sender: mpsc::Sender<Result<proto::ChangeBatch, Status>>,
) {
    if let Err(failure) = follow(&backend, request, authorization, &sender).await {
        let _ = sender.send(Err(failure.into())).await;
    }
}

pub struct Listener {
    pub listeners: Vec<tokio::net::TcpListener>,
    pub identity: Option<Identity>,
}

pub async fn bind(address: &str, tls: Option<(&Path, &Path)>) -> io::Result<Listener> {
    let unavailable = || io::Error::other("could not bind gRPC listener");
    let (host, port) = listen::split_address(address).ok_or_else(unavailable)?;
    let listeners = listen::bind_any(host, port)
        .await
        .map_err(|_| unavailable())?;
    let identity = match tls {
        Some((cert, key)) => Some(Identity::from_pem(
            std::fs::read(cert)?,
            std::fs::read(key)?,
        )),
        None => None,
    };
    Ok(Listener {
        listeners,
        identity,
    })
}

pub async fn serve(
    listener: Listener,
    backend: Arc<Backend>,
    shutdown: watch::Receiver<bool>,
) -> Result<(), tonic::transport::Error> {
    let server_signal = shutdown.clone();
    let mut builder = Server::builder();
    if let Some(identity) = listener.identity {
        builder = builder.tls_config(ServerTlsConfig::new().identity(identity))?;
    }
    let service = StoreServer::new(StoreService { backend })
        .max_decoding_message_size(RECEIVE_LIMIT)
        .max_encoding_message_size(SEND_LIMIT);
    let mut stopping = shutdown;
    let server = builder.add_service(service).serve_with_incoming_shutdown(
        listen::incoming(listener.listeners),
        async move {
            listen::stopped(&mut stopping).await;
        },
    );
    let mut stopped = server_signal;
    tokio::pin!(server);
    tokio::select! {
        outcome = &mut server => return outcome,
        _ = listen::stopped(&mut stopped) => {}
    }
    match tokio::time::timeout(STOP_GRACE, server).await {
        Ok(outcome) => outcome,
        Err(_) => Ok(()),
    }
}
