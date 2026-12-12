use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};

#[cfg(all(target_os = "linux", feature = "uring-network"))]
mod ring;

pub(super) enum Listener {
    Tcp(TcpListener),
    #[cfg(all(target_os = "linux", feature = "uring-network"))]
    Ring(ring::Listener),
    #[cfg(all(target_os = "linux", feature = "uring-network"))]
    InheritedRing(TcpListener, ring::Streams),
}

impl Listener {
    pub async fn bind(addr: SocketAddr, ring: bool) -> io::Result<Self> {
        if ring {
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            {
                return Ok(Self::Ring(ring::Listener::bind(addr).await?));
            }
            #[cfg(not(all(target_os = "linux", feature = "uring-network")))]
            {
                return Err(io::Error::other(
                    "io_uring networking requires a Linux build with uring-network",
                ));
            }
        }
        Ok(Self::Tcp(TcpListener::bind(addr).await?))
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(t) => t.local_addr(),
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            Self::Ring(r) => Ok(r.addr),
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            Self::InheritedRing(t, _) => t.local_addr(),
        }
    }
    #[cfg(unix)]
    pub async fn inherited(socket: std::net::TcpListener, ring: bool) -> io::Result<Self> {
        let listener = TcpListener::from_std(socket)?;
        if ring {
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            return Ok(Self::InheritedRing(listener, ring::Streams::start().await?));
            #[cfg(not(all(target_os = "linux", feature = "uring-network")))]
            return Err(io::Error::other(
                "io_uring networking requires a Linux build with uring-network",
            ));
        }
        Ok(Self::Tcp(listener))
    }
    pub async fn accept(&mut self) -> io::Result<(Stream, SocketAddr)> {
        match self {
            Self::Tcp(t) => {
                let (s, a) = t.accept().await?;
                s.set_nodelay(true)?;
                Ok((Stream::Tcp(s), a))
            }
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            Self::Ring(r) => r.accept().await,
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            Self::InheritedRing(t, streams) => {
                let (socket, peer) = t.accept().await?;
                Ok((streams.attach(socket)?, peer))
            }
        }
    }
}

pub(super) enum Stream {
    Tcp(TcpStream),
    #[cfg(all(target_os = "linux", feature = "uring-network"))]
    Ring(tokio::io::DuplexStream),
}

macro_rules! poll_stream {
    ($stream:expr,$method:ident,$cx:expr $(,$buf:expr)?)=>{
        match $stream.get_mut(){
            Self::Tcp(s)=>Pin::new(s).$method($cx $(,$buf)?),
            #[cfg(all(target_os="linux",feature="uring-network"))]
            Self::Ring(s)=>Pin::new(s).$method($cx $(,$buf)?),
        }
    };
}
impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        poll_stream!(self, poll_read, cx, buf)
    }
}
impl AsyncWrite for Stream {
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(s) => s.is_write_vectored(),
            #[cfg(all(target_os = "linux", feature = "uring-network"))]
            Self::Ring(s) => s.is_write_vectored(),
        }
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        poll_stream!(self, poll_write_vectored, cx, buf)
    }
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        poll_stream!(self, poll_write, cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        poll_stream!(self, poll_flush, cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        poll_stream!(self, poll_shutdown, cx)
    }
}
