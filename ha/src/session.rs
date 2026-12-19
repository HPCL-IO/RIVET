use crate::Result;
use bytes::Bytes;
use rivet_wire::{resp, tls::Stream};
use std::{future::Future, io, net::SocketAddr, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncBufRead, AsyncWriteExt, BufStream},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

pub use rivet_wire::resp::{LIMIT, MAX_ARGS, bulk};

pub const QUEUE_LIMIT: usize = 1024;
pub const DATABASES: u8 = 16;
pub const IDLE: Duration = Duration::from_secs(60);
pub const HANDSHAKE: Duration = Duration::from_secs(5);

const OK: &[u8] = b"+OK\r\n";

pub fn request_frame<A: AsRef<[u8]>>(args: &[A]) -> Vec<u8> {
    resp::command(args)
}

pub async fn read_args<R: AsyncBufRead + Unpin>(reader: &mut R) -> io::Result<Option<Vec<Bytes>>> {
    resp::read_command(reader, MAX_ARGS, LIMIT).await
}

pub fn parse_frames(frames: &[u8]) -> io::Result<Vec<Vec<Bytes>>> {
    resp::parse_commands(frames)
}

pub fn password_matches(expected: Option<&[u8]>, candidate: &[u8]) -> bool {
    expected.is_some_and(|expected| bool::from(expected.ct_eq(candidate)))
}

pub fn database(raw: &[u8]) -> Option<u8> {
    if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let significant = &raw[raw.iter().position(|b| *b != b'0').unwrap_or(raw.len())..];
    let value = significant
        .iter()
        .try_fold(0u8, |n, digit| n.checked_mul(10)?.checked_add(digit - b'0'))?;
    (value < DATABASES).then_some(value)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    One,
    Multi,
    Rollback,
    Head,
}

impl Mode {
    pub const fn name(self) -> &'static str {
        match self {
            Self::One => "ONE",
            Self::Multi => "MULTI",
            Self::Rollback => "ROLLBACK",
            Self::Head => "HEAD",
        }
    }
}

pub trait Backend: Send + Sync {
    fn call(
        &self,
        database: u8,
        frames: Vec<u8>,
        mode: Mode,
    ) -> impl Future<Output = Result<Vec<u8>>> + Send;
}

pub struct Session {
    pub database: u8,
    pub authed: bool,
    pub queue: Option<Vec<Vec<u8>>>,
    pub queued_size: usize,
    pub dirty: bool,
    pub mode: Mode,
}

impl Session {
    pub fn new(password: Option<&[u8]>) -> Self {
        Self {
            database: 0,
            authed: password.is_none(),
            queue: None,
            queued_size: 0,
            dirty: false,
            mode: Mode::Multi,
        }
    }

    pub async fn command<B: Backend>(
        &mut self,
        backend: &B,
        password: Option<&[u8]>,
        args: &[Bytes],
    ) -> Result<Vec<u8>> {
        let Some((first, tail)) = args.split_first() else {
            return Ok(b"-ERR empty command\r\n".to_vec());
        };
        let op = first.to_ascii_uppercase();
        let op = op.as_slice();
        if op == b"AUTH" {
            let Some(secret) = tail.last().filter(|_| tail.len() <= 2) else {
                return Ok(b"-ERR wrong number of arguments\r\n".to_vec());
            };
            self.authed = (tail.len() == 1 || tail[0].as_ref() == b"default")
                && password_matches(password, secret);
            return Ok(if self.authed {
                OK.to_vec()
            } else {
                b"-WRONGPASS invalid credentials\r\n".to_vec()
            });
        }
        if !self.authed {
            return Ok(b"-NOAUTH authentication required\r\n".to_vec());
        }
        if op == b"PING" {
            return Ok(match tail.first() {
                Some(message) => bulk(message),
                None => b"+PONG\r\n".to_vec(),
            });
        }
        if op == b"QUIT"
            || op == b"CLIENT"
                && tail
                    .first()
                    .is_some_and(|s| s.eq_ignore_ascii_case(b"SETINFO"))
        {
            return Ok(OK.to_vec());
        }
        if op == b"SELECT" && self.queue.is_none() {
            let Some(selected) = tail
                .first()
                .filter(|_| tail.len() == 1)
                .and_then(|n| database(n))
            else {
                return Ok(b"-ERR invalid database\r\n".to_vec());
            };
            self.database = selected;
            return Ok(OK.to_vec());
        }
        if op == b"RVQUORUMREV" && tail.is_empty() && self.queue.is_none() {
            return backend.call(self.database, Vec::new(), Mode::Head).await;
        }
        if op == b"MULTI" {
            let rollback = match tail {
                [] => false,
                [flag] if flag.eq_ignore_ascii_case(b"ROLLBACK") => true,
                _ => return Ok(b"-ERR invalid MULTI\r\n".to_vec()),
            };
            if self.queue.is_some() {
                return Ok(b"-ERR invalid MULTI\r\n".to_vec());
            }
            self.mode = if rollback {
                Mode::Rollback
            } else {
                Mode::Multi
            };
            self.queue = Some(Vec::new());
            self.queued_size = 0;
            self.dirty = false;
            return Ok(OK.to_vec());
        }
        if op == b"EXEC" || op == b"DISCARD" {
            let frames = self.queue.take();
            let Some(frames) = frames.filter(|_| tail.is_empty()) else {
                return Ok(b"-ERR no active transaction\r\n".to_vec());
            };
            if op == b"DISCARD" {
                return Ok(OK.to_vec());
            }
            if self.dirty {
                return Ok(b"-EXECABORT transaction discarded\r\n".to_vec());
            }
            return backend
                .call(self.database, frames.concat(), self.mode)
                .await;
        }
        let frame = request_frame(args);
        if let Some(queue) = &mut self.queue {
            self.queued_size += frame.len();
            if queue.len() >= QUEUE_LIMIT || self.queued_size > LIMIT {
                self.dirty = true;
                return Ok(b"-ERR transaction exceeds request budget\r\n".to_vec());
            }
            queue.push(frame);
            return Ok(b"+QUEUED\r\n".to_vec());
        }
        backend.call(self.database, frame, Mode::One).await
    }
}

pub trait Handler: Send + Sync + 'static {
    type State: Send;

    fn open(&self) -> Self::State;

    fn command(
        &self,
        state: &mut Self::State,
        args: Vec<Bytes>,
    ) -> impl Future<Output = Result<Vec<u8>>> + Send;
}

pub struct Listener {
    socket: TcpListener,
    tls: Option<TlsAcceptor>,
}

impl Listener {
    pub async fn bind(address: SocketAddr, tls: Option<TlsAcceptor>) -> io::Result<Self> {
        Ok(Self {
            socket: TcpListener::bind(address).await?,
            tls,
        })
    }

    pub fn secure(mut self, tls: TlsAcceptor) -> Self {
        self.tls = Some(tls);
        self
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub async fn serve<H: Handler>(self, handler: Arc<H>) {
        loop {
            match self.socket.accept().await {
                Ok((stream, _)) => {
                    tokio::spawn(connection(handler.clone(), stream, self.tls.clone()));
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }
}

async fn connection<H: Handler>(handler: Arc<H>, stream: TcpStream, tls: Option<TlsAcceptor>) {
    let _ = stream.set_nodelay(true);
    let stream: Box<dyn Stream> = match tls {
        Some(acceptor) => match timeout(HANDSHAKE, acceptor.accept(stream)).await {
            Ok(Ok(secured)) => Box::new(secured),
            _ => return,
        },
        None => Box::new(stream),
    };
    let mut io = BufStream::new(stream);
    let mut state = handler.open();
    while let Ok(Ok(Some(args))) = timeout(IDLE, read_args(&mut io)).await {
        let quit = args[0].eq_ignore_ascii_case(b"QUIT");
        let reply = handler
            .command(&mut state, args)
            .await
            .unwrap_or_else(|error| error.reply());
        let written = timeout(IDLE, async {
            io.write_all(&reply).await?;
            io.flush().await
        })
        .await;
        if quit || !matches!(written, Ok(Ok(()))) {
            break;
        }
    }
    let _ = timeout(Duration::from_secs(1), io.shutdown()).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, BufReader};

    #[derive(Default)]
    struct Recorder {
        calls: Mutex<Vec<(u8, Vec<u8>, Mode)>>,
    }

    impl Backend for Recorder {
        async fn call(&self, database: u8, frames: Vec<u8>, mode: Mode) -> Result<Vec<u8>> {
            self.calls.lock().unwrap().push((database, frames, mode));
            if mode == Mode::Head {
                return Err(Error::unavailable("etcd quorum unavailable"));
            }
            Ok(b"+DONE\r\n".to_vec())
        }
    }

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
    }

    async fn run(
        session: &mut Session,
        backend: &Recorder,
        password: Option<&[u8]>,
        parts: &[&str],
    ) -> Vec<u8> {
        session
            .command(backend, password, &args(parts))
            .await
            .unwrap_or_else(|error| error.reply())
    }

    #[test]
    fn parses_database_numbers() {
        assert_eq!(database(b"0"), Some(0));
        assert_eq!(database(b"15"), Some(15));
        assert_eq!(database(b"0015"), Some(15));
        assert_eq!(database(b"16"), None);
        assert_eq!(database(b"99999999999999999999"), None);
        assert_eq!(database(b""), None);
        assert_eq!(database(b"-1"), None);
        assert_eq!(database(b"+1"), None);
        assert_eq!(database(b" 1"), None);
    }

    #[test]
    fn compares_passwords() {
        assert!(password_matches(Some(b"secret"), b"secret"));
        assert!(!password_matches(Some(b"secret"), b"secreT"));
        assert!(!password_matches(Some(b"secret"), b"secret2"));
        assert!(!password_matches(None, b""));
    }

    #[tokio::test]
    async fn authenticates_like_the_python_endpoint() {
        let backend = Recorder::default();
        let password = Some(b"pw".as_slice());
        let mut session = Session::new(password);
        assert_eq!(
            run(&mut session, &backend, password, &["GET", "k"]).await,
            b"-NOAUTH authentication required\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["QUIT"]).await,
            b"-NOAUTH authentication required\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["AUTH"]).await,
            b"-ERR wrong number of arguments\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["AUTH", "a", "b", "c"]).await,
            b"-ERR wrong number of arguments\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["AUTH", "pw"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["AUTH", "other", "pw"]).await,
            b"-WRONGPASS invalid credentials\r\n"
        );
        assert!(!session.authed);
        assert_eq!(
            run(&mut session, &backend, password, &["auth", "default", "pw"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["PING"]).await,
            b"+PONG\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["ping", "hi"]).await,
            b"$2\r\nhi\r\n"
        );
        assert_eq!(
            run(
                &mut session,
                &backend,
                password,
                &["CLIENT", "setinfo", "lib-name", "x"]
            )
            .await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, password, &["QUIT"]).await,
            b"+OK\r\n"
        );
        let mut open = Session::new(None);
        assert!(open.authed);
        assert_eq!(
            run(&mut open, &backend, None, &["AUTH", "x"]).await,
            b"-WRONGPASS invalid credentials\r\n"
        );
        assert!(backend.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn selects_databases_and_forwards_commands() {
        let backend = Recorder::default();
        let mut session = Session::new(None);
        assert_eq!(
            run(&mut session, &backend, None, &["SELECT", "16"]).await,
            b"-ERR invalid database\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["SELECT"]).await,
            b"-ERR invalid database\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["SELECT", "3"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["SET", "k", "v"]).await,
            b"+DONE\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["RVQUORUMREV"]).await,
            b"-TRYAGAIN etcd quorum unavailable\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["RVQUORUMREV", "x"]).await,
            b"+DONE\r\n"
        );
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls[0], (3, request_frame(&["SET", "k", "v"]), Mode::One));
        assert_eq!(calls[1], (3, Vec::new(), Mode::Head));
        assert_eq!(
            calls[2],
            (3, request_frame(&["RVQUORUMREV", "x"]), Mode::One)
        );
    }

    #[tokio::test]
    async fn queues_transactions_within_limits() {
        let backend = Recorder::default();
        let mut session = Session::new(None);
        assert_eq!(
            run(&mut session, &backend, None, &["EXEC"]).await,
            b"-ERR no active transaction\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["MULTI", "NOW"]).await,
            b"-ERR invalid MULTI\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["multi", "rollback"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["MULTI"]).await,
            b"-ERR invalid MULTI\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["SELECT", "2"]).await,
            b"+QUEUED\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["INCR", "n"]).await,
            b"+QUEUED\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["EXEC"]).await,
            b"+DONE\r\n"
        );
        {
            let calls = backend.calls.lock().unwrap();
            let mut expected = request_frame(&["SELECT", "2"]);
            expected.extend(request_frame(&["INCR", "n"]));
            assert_eq!(calls[0], (0, expected, Mode::Rollback));
        }
        assert_eq!(
            run(&mut session, &backend, None, &["MULTI"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["DISCARD", "x"]).await,
            b"-ERR no active transaction\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["DISCARD"]).await,
            b"-ERR no active transaction\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["MULTI"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["DISCARD"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["MULTI"]).await,
            b"+OK\r\n"
        );
        for _ in 0..QUEUE_LIMIT {
            assert_eq!(
                run(&mut session, &backend, None, &["INCR", "n"]).await,
                b"+QUEUED\r\n"
            );
        }
        assert_eq!(
            run(&mut session, &backend, None, &["INCR", "n"]).await,
            b"-ERR transaction exceeds request budget\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["EXEC"]).await,
            b"-EXECABORT transaction discarded\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["MULTI"]).await,
            b"+OK\r\n"
        );
        let large = "x".repeat(LIMIT - 64);
        assert_eq!(
            run(&mut session, &backend, None, &["SET", "k", &large]).await,
            b"+QUEUED\r\n"
        );
        assert_eq!(
            run(
                &mut session,
                &backend,
                None,
                &["SET", "k", "0123456789012345678901234567890123456789"]
            )
            .await,
            b"-ERR transaction exceeds request budget\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["EXEC"]).await,
            b"-EXECABORT transaction discarded\r\n"
        );
        assert_eq!(backend.calls.lock().unwrap().len(), 1);
        assert_eq!(
            run(&mut session, &backend, None, &["MULTI"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            run(&mut session, &backend, None, &["EXEC"]).await,
            b"+DONE\r\n"
        );
        assert_eq!(
            backend.calls.lock().unwrap()[1],
            (0, Vec::new(), Mode::Multi)
        );
    }

    #[tokio::test]
    async fn reads_bounded_requests() {
        let mut data = request_frame(&["SET", "k", "v"]);
        data.extend_from_slice(b"*0\r\n");
        let mut reader = BufReader::new(data.as_slice());
        assert_eq!(
            read_args(&mut reader).await.unwrap().unwrap(),
            args(&["SET", "k", "v"])
        );
        assert!(read_args(&mut reader).await.is_err());
        let mut empty = BufReader::new(&b""[..]);
        assert!(read_args(&mut empty).await.unwrap().is_none());
        assert_eq!(
            parse_frames(&request_frame(&["A"])).unwrap(),
            vec![args(&["A"])]
        );
    }

    struct Echo;

    impl Handler for Echo {
        type State = Session;

        fn open(&self) -> Session {
            Session::new(Some(b"pw"))
        }

        async fn command(&self, state: &mut Session, args: Vec<Bytes>) -> Result<Vec<u8>> {
            state
                .command(&Recorder::default(), Some(b"pw"), &args)
                .await
        }
    }

    #[tokio::test]
    async fn serves_connections_until_quit() {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), None)
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(listener.serve(Arc::new(Echo)));
        let mut client = TcpStream::connect(address).await.unwrap();
        let mut request = request_frame(&["PING"]);
        request.extend(request_frame(&["AUTH", "pw"]));
        request.extend(request_frame(&["SET", "k", "v"]));
        request.extend(request_frame(&["QUIT"]));
        client.write_all(&request).await.unwrap();
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).await.unwrap();
        assert_eq!(
            reply,
            b"-NOAUTH authentication required\r\n+OK\r\n+DONE\r\n+OK\r\n"
        );
        let mut invalid = TcpStream::connect(address).await.unwrap();
        invalid.write_all(b"*1\r\n$99999999999\r\n").await.unwrap();
        let mut reply = Vec::new();
        invalid.read_to_end(&mut reply).await.unwrap();
        assert!(reply.is_empty());
        server.abort();
    }
}
