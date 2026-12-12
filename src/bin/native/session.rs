use super::{
    config::Config,
    worker::{Router, failure},
};
use bytes::{Bytes, BytesMut};
use rivet_kv::{
    kernel::Fault,
    rvt2::{self, Command, Response},
};
use std::{io, sync::Arc};
use tokio::{
    io::{AsyncReadExt, BufReader},
    net::{TcpStream, tcp::OwnedReadHalf},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::timeout,
};

const HEADER: usize = 16;

#[derive(Clone)]
pub struct Limits {
    frames: Arc<Semaphore>,
    inflight: Arc<Semaphore>,
}
impl Limits {
    pub fn new(cfg: &Config) -> Self {
        Self {
            frames: Arc::new(Semaphore::new(cfg.bytes)),
            inflight: Arc::new(Semaphore::new(cfg.inflight)),
        }
    }
}

struct Frame {
    id: u64,
    database: u16,
    auth: bool,
    bytes: BytesMut,
    memory: OwnedSemaphorePermit,
    _inflight: OwnedSemaphorePermit,
}

enum Input {
    Frame(Frame),
    End,
    Reject(Response),
}

async fn read_frame(
    reader: &mut BufReader<OwnedReadHalf>,
    limits: &Limits,
    authorized: bool,
) -> io::Result<Input> {
    let mut header = [0; HEADER];
    if reader.read(&mut header[..1]).await? == 0 {
        return Ok(Input::End);
    }
    reader.read_exact(&mut header[1..]).await?;
    let (size, database) =
        rvt2::frame_meta(&header)?.ok_or_else(|| io::Error::other("incomplete RVT/2 header"))?;
    let id = u64::from_be_bytes(header[4..12].try_into().unwrap());
    let auth = header[14] == 1;
    if !authorized && size > 4096 {
        return Ok(Input::Reject(failure(id, Fault::Auth)));
    }
    let Ok(inflight) = limits.inflight.clone().try_acquire_owned() else {
        return Ok(Input::Reject(failure(id, Fault::Capacity)));
    };
    let Ok(memory) = limits.frames.clone().try_acquire_many_owned(size as u32) else {
        return Ok(Input::Reject(failure(id, Fault::Capacity)));
    };
    let mut bytes = BytesMut::with_capacity(size);
    bytes.extend_from_slice(&header);
    let body = (size - HEADER) as u64;
    let mut input = reader.take(body);
    while input.limit() != 0 {
        if input.read_buf(&mut bytes).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(Input::Frame(Frame {
        id,
        database,
        auth,
        bytes,
        memory,
        _inflight: inflight,
    }))
}

pub async fn run(
    socket: TcpStream,
    router: Router,
    cfg: Arc<Config>,
    limits: Limits,
    mut quit: watch::Receiver<bool>,
) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let (reader, mut writer) = socket.into_split();
    let mut reader = BufReader::new(reader);
    let mut magic = [0; 4];
    tokio::select! {
        biased;
        _=quit.changed()=>return Ok(()),
        result=timeout(cfg.deadline,reader.read_exact(&mut magic))=>{result??;}
    }
    if &magic != rvt2::MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid native protocol magic",
        ));
    }
    let mut authorized = cfg.password.is_none();
    let mut current_db = 0;
    loop {
        let input = tokio::select! {
            biased;
            _=quit.changed()=>return Ok(()),
            result=timeout(cfg.deadline,read_frame(&mut reader,&limits,authorized))=>result??,
        };
        let frame = match input {
            Input::End => return Ok(()),
            Input::Reject(error) => {
                timeout(cfg.deadline, rvt2::write_response(&mut writer, &error)).await??;
                return Ok(());
            }
            Input::Frame(frame) => frame,
        };
        let Frame {
            id,
            database,
            auth,
            mut bytes,
            memory,
            _inflight,
        } = frame;
        let response = if auth {
            let request =
                rvt2::decode(&mut bytes)?.ok_or_else(|| io::Error::other("incomplete AUTH"))?;
            let Command::Auth { user, password } = request.command else {
                return Err(io::Error::other("unexpected authentication command"));
            };
            authorized = cfg
                .password
                .as_ref()
                .is_none_or(|secret| secret.accepts(&user, &password));
            if cfg.password.is_some() && authorized {
                Response {
                    id,
                    epoch: Bytes::new(),
                    result: Ok(Vec::new()),
                }
            } else {
                failure(id, Fault::Auth)
            }
        } else if authorized {
            let response = router
                .execute(id, database, bytes, memory, current_db)
                .await?;
            if response.result.is_ok() {
                current_db = usize::from(database);
            }
            response
        } else {
            failure(id, Fault::Auth)
        };
        timeout(cfg.deadline, rvt2::write_response(&mut writer, &response)).await??;
    }
}
