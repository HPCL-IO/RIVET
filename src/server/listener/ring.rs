use super::Stream;
use std::{
    io,
    net::{Shutdown, SocketAddr},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    sync::{mpsc, oneshot},
};
use tokio_uring::{
    buf::BoundedBuf,
    net::{TcpListener, TcpStream},
};

type Accepted = io::Result<(Stream, SocketAddr)>;
pub(in crate::server) struct Listener {
    pub addr: SocketAddr,
    incoming: mpsc::Receiver<Accepted>,
}

impl Listener {
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = std::net::TcpListener::bind(addr)?;
        let addr = socket.local_addr()?;
        let (tx, incoming) = mpsc::channel(32);
        let (ready, started) = oneshot::channel();
        std::thread::Builder::new()
            .name("rivet-uring".into())
            .spawn(move || {
                tokio_uring::start(async move {
                    let listener = TcpListener::from_std(socket);
                    if ready.send(()).is_err() {
                        return;
                    }
                    loop {
                        let result = tokio::select! {
                            _=tx.closed()=>break,
                            result=listener.accept()=>result
                        };
                        let (client, peer) = match result {
                            Ok(pair) => pair,
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                break;
                            }
                        };
                        if client.set_nodelay(true).is_err() {
                            continue;
                        }
                        let (front, back) = tokio::io::duplex(65536);
                        if tx.send(Ok((Stream::Ring(front), peer))).await.is_err() {
                            break;
                        }
                        tokio_uring::spawn(async move {
                            let _ = bridge(client, back).await;
                        });
                    }
                })
            })?;
        started.await.map_err(|_| {
            io::Error::other(
                "failed to initialize io_uring; check kernel support and service permissions",
            )
        })?;
        Ok(Self { addr, incoming })
    }
    pub async fn accept(&mut self) -> Accepted {
        self.incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("io_uring listener stopped"))?
    }
}

pub(in crate::server) struct Streams {
    sockets: mpsc::UnboundedSender<(std::net::TcpStream, DuplexStream)>,
}
impl Streams {
    pub async fn start() -> io::Result<Self> {
        let (sockets, mut incoming) =
            mpsc::unbounded_channel::<(std::net::TcpStream, DuplexStream)>();
        let (ready, started) = oneshot::channel();
        std::thread::Builder::new()
            .name("rivet-uring-streams".into())
            .spawn(move || {
                tokio_uring::start(async move {
                    if ready.send(()).is_err() {
                        return;
                    }
                    while let Some((socket, pipe)) = incoming.recv().await {
                        let socket = TcpStream::from_std(socket);
                        tokio_uring::spawn(async move {
                            let _ = bridge(socket, pipe).await;
                        });
                    }
                })
            })?;
        started.await.map_err(|_| {
            io::Error::other("failed to initialize io_uring for inherited listeners")
        })?;
        Ok(Self { sockets })
    }
    pub fn attach(&self, socket: tokio::net::TcpStream) -> io::Result<Stream> {
        let socket = socket.into_std()?;
        socket.set_nodelay(true)?;
        socket.set_nonblocking(false)?;
        let (front, back) = tokio::io::duplex(65536);
        self.sockets
            .send((socket, back))
            .map_err(|_| io::Error::other("io_uring stream worker stopped"))?;
        Ok(Stream::Ring(front))
    }
}

async fn bridge(socket: TcpStream, pipe: DuplexStream) -> io::Result<()> {
    let (mut source, mut sink) = tokio::io::split(pipe);
    let receive = async {
        let mut buffer = vec![0; 16384];
        loop {
            let (result, next) = socket.read(buffer).await;
            buffer = next;
            let n = result?;
            if n == 0 {
                return sink.shutdown().await;
            }
            sink.write_all(&buffer[..n]).await?;
        }
    };
    let send = async {
        let mut buffer = vec![0; 16384];
        loop {
            let n = source.read(&mut buffer).await?;
            if n == 0 {
                return socket.shutdown(Shutdown::Write);
            }
            let (result, part) = socket.write_all(buffer.slice(..n)).await;
            result?;
            buffer = part.into_inner();
        }
    };
    tokio::pin!(send);
    tokio::select! {
        result=receive=>{result?; send.await}
        result=&mut send=>result,
    }
}
