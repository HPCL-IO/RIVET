use super::acquire;
use crate::server::native::NativeSession;
use crate::{
    kernel::{Failure, Fault, MAX_FRAME},
    rvt2::{self, Command, Request, Response},
    server::tenants::Endpoint,
};
use bytes::{BufMut, Bytes, BytesMut};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time,
};

pub(super) async fn receive(
    stream: &mut (impl AsyncRead + Unpin),
    input: &mut BytesMut,
) -> io::Result<Option<Request>> {
    loop {
        if let Some(frame) = rvt2::decode(input)? {
            return Ok(Some(frame));
        }
        let available = (MAX_FRAME - input.len()).min(65536);
        if available == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversized request",
            ));
        }
        if input.capacity() == input.len() {
            input.reserve(available.min(8192))
        }
        if stream.read_buf(&mut (&mut *input).limit(available)).await? == 0 {
            if input.is_empty() {
                return Ok(None);
            }
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
}

fn error(id: u64, fault: Fault) -> Response {
    Response {
        id,
        epoch: Bytes::new(),
        result: Err(Failure::global(fault)),
    }
}
async fn send(stream: &mut (impl AsyncWrite + Unpin), response: &Response) -> io::Result<()> {
    time::timeout(Duration::from_secs(5), async {
        rvt2::write_response(stream, response).await?;
        stream.flush().await
    })
    .await
    .map_err(io::Error::other)?
}
pub(super) async fn reject(
    stream: &mut (impl AsyncWrite + Unpin),
    id: u64,
    fault: Fault,
) -> io::Result<()> {
    send(stream, &error(id, fault)).await
}

async fn execute(endpoint: &Endpoint, s: &mut NativeSession, request: Request) -> Response {
    let Request {
        id,
        database,
        command,
    } = request;
    let db = usize::from(database);
    if db >= 16 {
        return error(id, Fault::Invalid);
    }
    if let Some(rate) = &endpoint.rate {
        let units = match &command {
            Command::Batch { items, .. } | Command::ClusterBatch { items, .. } => {
                items.len().max(1)
            }
            _ => 1,
        };
        if rate.take_many(units).is_err() {
            return error(id, Fault::Capacity);
        }
    }
    match command {
        Command::Auth { mut user, password } => {
            if user.is_empty() {
                user = Bytes::from_static(b"default")
            }
            if let Some(pos) = user.iter().position(|b| *b == b'/') {
                if endpoint.name.as_deref() != Some(&user[..pos]) {
                    return error(id, Fault::Auth);
                }
                user = user.slice(pos + 1..);
            }
            let engine = acquire(&endpoint.engine).await;
            if !engine.acl.credentials(&user, &password, s.addr) {
                return error(id, Fault::Auth);
            }
            s.user = Bytes::copy_from_slice(&user);
            engine.acl.bind(s.id, &s.user);
            s.authed = true;
            s.db = 0;
            Response {
                id,
                epoch: Bytes::new(),
                result: Ok(Vec::new()),
            }
        }
        Command::ClusterBatch { epoch, items } => {
            if !s.authed {
                return error(id, Fault::Auth);
            }
            if db != 0 {
                return error(id, Fault::Invalid);
            }
            let Some(local) = acquire(&endpoint.engine).await.cluster.clone() else {
                return error(id, Fault::Unsupported);
            };
            let result =
                if let Some(result) = local.try_native_read(&s.user, s.addr, &epoch, &items) {
                    result
                } else {
                    let user = s.user.clone();
                    let addr = s.addr;
                    let client = s.id;
                    let worker = local.clone();
                    let Ok(result) = tokio::task::spawn_blocking(move || {
                        worker.native_batch(client, &user, addr, &epoch, &items)
                    })
                    .await
                    else {
                        return error(id, Fault::Unavailable);
                    };
                    result
                };
            let epoch = if matches!(
                result,
                Err(Failure {
                    fault: Fault::Auth | Fault::Denied,
                    ..
                })
            ) {
                Bytes::new()
            } else {
                local.epoch().clone()
            };
            Response { id, epoch, result }
        }
        Command::Batch { epoch, items } => {
            if !s.authed {
                return error(id, Fault::Auth);
            }
            let writes = items.iter().any(|item| item.op.writes());
            loop {
                let (until, mut paused) = {
                    let mut engine = acquire(&endpoint.engine).await;
                    if let Some(wait) = engine.admin.native_pause(writes) {
                        wait
                    } else {
                        let result = engine.execute_native(s, db, &epoch, &items, writes);
                        let epoch = if engine.stale_replica()
                            || matches!(
                                result,
                                Err(Failure {
                                    fault: Fault::Denied | Fault::Auth,
                                    ..
                                })
                            ) {
                            Bytes::new()
                        } else {
                            engine.dbs[db].epoch().clone()
                        };
                        return Response { id, epoch, result };
                    }
                };
                tokio::select! {
                    _=time::sleep_until(until.into())=>{},
                    _=paused.changed()=>{},
                }
            }
        }
    }
}

pub(super) async fn run(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    endpoint: &Endpoint,
    s: &mut NativeSession,
    mut input: BytesMut,
    mut first: Option<Request>,
    activity: Option<&super::NetworkActivity>,
) -> io::Result<()> {
    let mut budget = 0;
    loop {
        let request = if let Some(request) = first.take() {
            request
        } else if let Some(request) = receive(stream, &mut input).await? {
            request
        } else {
            return Ok(());
        };
        if let Some(activity) = activity {
            activity.received();
        }
        let response = execute(endpoint, s, request).await;
        send(stream, &response).await?;
        if matches!(
            response.result,
            Err(Failure {
                fault: Fault::Auth,
                ..
            })
        ) {
            return Ok(());
        }
        budget += 1;
        if budget == 128 {
            tokio::task::yield_now().await;
            budget = 0;
        }
    }
}
