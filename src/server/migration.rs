use super::{
    Engine, Reply,
    db::{self, SYNTAX, eq, integer},
};
use bytes::Bytes;
use std::{
    collections::{HashMap, HashSet},
    io::{self, BufRead, BufReader, Write},
    net::{IpAddr, SocketAddr, TcpStream},
    time::{Duration, Instant},
};

const MAX_KEYS: usize = 1024;
const MAX_BYTES: usize = 64 << 20;
const MAX_CACHED: usize = 16;
const KEEPALIVE: Duration = Duration::from_secs(10);

pub(super) struct Plan<'a> {
    target: SocketAddr,
    database: usize,
    timeout: Duration,
    pub keys: &'a [Bytes],
    pub copy: bool,
    replace: bool,
    credentials: Option<&'a [Bytes]>,
}

impl<'a> Plan<'a> {
    pub(super) fn parse(args: &'a [Bytes]) -> Result<Self, &'static str> {
        let [host, port, key, database, timeout, options @ ..] = args else {
            return Err(db::ARITY);
        };
        let mut options = options;
        let ip = if eq(host, b"localhost") {
            IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        } else {
            std::str::from_utf8(host)
                .ok()
                .and_then(|v| v.parse::<IpAddr>().ok())
                .ok_or("ERR MIGRATE requires a numeric IP address or localhost")?
        };
        let port = u16::try_from(integer(port)?)
            .ok()
            .filter(|p| *p > 0)
            .ok_or("ERR Invalid target port")?;
        let database = usize::try_from(integer(database)?)
            .ok()
            .filter(|n| *n < 16)
            .ok_or("ERR DB index is out of range")?;
        let millis = integer(timeout)?;
        if millis > 30_000 {
            return Err("ERR MIGRATE timeout exceeds 30000 milliseconds");
        }
        let mut plan = Self {
            target: SocketAddr::new(ip, port),
            database,
            timeout: Duration::from_millis(if millis <= 0 { 1000 } else { millis as u64 }),
            keys: std::slice::from_ref(key),
            copy: false,
            replace: false,
            credentials: None,
        };
        while let Some((option, tail)) = options.split_first() {
            options = tail;
            if eq(option, b"COPY") {
                plan.copy = true;
            } else if eq(option, b"REPLACE") {
                plan.replace = true;
            } else if eq(option, b"KEYS") {
                if !key.is_empty() {
                    return Err(
                        "ERR When using MIGRATE KEYS option, the key argument must be an empty string",
                    );
                }
                plan.keys = tail;
                break;
            } else if eq(option, b"AUTH") || eq(option, b"AUTH2") {
                let count = 1 + usize::from(eq(option, b"AUTH2"));
                let (auth, rest) = tail.split_at_checked(count).ok_or(SYNTAX)?;
                plan.credentials = Some(auth);
                options = rest;
            } else {
                return Err(SYNTAX);
            }
        }
        if plan.keys.len() > MAX_KEYS {
            return Err("ERR MIGRATE key limit exceeded");
        }
        Ok(plan)
    }
}

struct Socket {
    stream: BufReader<TcpStream>,
    used: Instant,
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "migration deadline reached"))
}

impl Socket {
    fn connect(target: SocketAddr, deadline: Instant) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&target, remaining(deadline)?)?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream: BufReader::new(stream),
            used: Instant::now(),
        })
    }

    fn command(&mut self, args: &[&[u8]], deadline: Instant) -> Result<(), String> {
        let stream = self.stream.get_mut();
        let mut packet = Vec::new();
        write!(&mut packet, "*{}\r\n", args.len()).unwrap();
        for arg in args {
            write!(&mut packet, "${}\r\n", arg.len()).unwrap();
            packet.extend_from_slice(arg);
            packet.extend_from_slice(b"\r\n");
        }
        let mut left = packet.as_slice();
        while !left.is_empty() {
            stream
                .set_write_timeout(Some(remaining(deadline).map_err(io_error)?))
                .map_err(io_error)?;
            let written = stream.write(left).map_err(io_error)?;
            if written == 0 {
                return Err("IOERR target closed the migration connection".into());
            }
            left = &left[written..];
        }
        let mut reply = Vec::new();
        loop {
            self.stream
                .get_ref()
                .set_read_timeout(Some(remaining(deadline).map_err(io_error)?))
                .map_err(io_error)?;
            let bytes = self.stream.fill_buf().map_err(io_error)?;
            if bytes.is_empty() {
                return Err("IOERR target closed the migration connection".into());
            }
            let end = bytes.iter().position(|b| *b == b'\n');
            let take = end.map_or(bytes.len(), |i| i + 1);
            if reply.len() + take > 8192 {
                return Err("IOERR invalid target response".into());
            }
            reply.extend_from_slice(&bytes[..take]);
            self.stream.consume(take);
            if end.is_some() {
                break;
            }
        }
        if !self.stream.buffer().is_empty() {
            return Err("IOERR unexpected extra target response".into());
        }
        if reply == b"+OK\r\n" {
            return Ok(());
        }
        if let Some(reason) = reply
            .strip_prefix(b"-")
            .and_then(|r| r.strip_suffix(b"\r\n"))
            && !reason.iter().any(|b| b.is_ascii_control())
        {
            return Err(format!(
                "ERR Target instance replied with error: {}",
                String::from_utf8_lossy(reason)
            ));
        }
        Err("IOERR invalid target response".into())
    }
}

fn io_error(error: io::Error) -> String {
    format!("IOERR migration connection: {error}")
}

pub(super) struct Connections {
    allowed: HashSet<SocketAddr>,
    idle: HashMap<SocketAddr, Socket>,
}

impl Connections {
    pub fn new(targets: &[SocketAddr]) -> Self {
        Self {
            allowed: targets.iter().copied().collect(),
            idle: HashMap::new(),
        }
    }
    pub fn len(&self) -> usize {
        self.idle.len()
    }
    pub fn prune(&mut self) {
        self.idle
            .retain(|_, socket| socket.used.elapsed() < KEEPALIVE);
    }

    fn transfer(
        &mut self,
        plan: &Plan<'_>,
        records: &[(&Bytes, Bytes, i64)],
        deadline: Instant,
    ) -> Result<(), String> {
        self.prune();
        let database = plan.database.to_string();
        let select = [b"SELECT".as_slice(), database.as_bytes()];
        let cached = plan
            .credentials
            .is_none()
            .then(|| self.idle.remove(&plan.target))
            .flatten();
        let mut socket = match cached
            .and_then(|mut socket| socket.command(&select, deadline).ok().map(|_| socket))
        {
            Some(cached) => cached,
            _ => {
                let mut socket = Socket::connect(plan.target, deadline).map_err(io_error)?;
                if let Some(auth) = plan.credentials {
                    let mut args = vec![b"AUTH".as_slice()];
                    args.extend(auth.iter().map(Bytes::as_ref));
                    socket.command(&args, deadline)?;
                }
                socket.command(&select, deadline)?;
                socket
            }
        };
        for (key, payload, expires) in records {
            let time = expires.to_string();
            let mut args = vec![
                b"RESTORE".as_slice(),
                key.as_ref(),
                time.as_bytes(),
                payload.as_ref(),
                b"ABSTTL",
            ];
            if plan.replace {
                args.push(b"REPLACE");
            }
            socket.command(&args, deadline)?;
        }
        if plan.credentials.is_none() {
            if self.idle.len() == MAX_CACHED
                && let Some(oldest) = self
                    .idle
                    .iter()
                    .min_by_key(|(_, s)| s.used)
                    .map(|(k, _)| *k)
            {
                self.idle.remove(&oldest);
            }
            socket.used = Instant::now();
            self.idle.insert(plan.target, socket);
        }
        Ok(())
    }
}

impl Engine {
    pub(super) fn migrate(&mut self, index: usize, args: &[Bytes]) -> Reply {
        let plan = match Plan::parse(args) {
            Ok(p) => p,
            Err(e) => return Reply::error(e),
        };
        let allowed = self.migration.allowed.contains(&plan.target);
        if self.cluster.is_some() {
            return Reply::error("ERR use cluster slot migration on a clustered server");
        }
        let deadline = Instant::now() + plan.timeout;
        let now = self.now();
        let db = &mut self.dbs[index];
        let mut seen = HashSet::new();
        let mut records = Vec::new();
        let mut size = 0usize;
        for key in plan.keys {
            if !seen.insert(key) {
                continue;
            }
            db.expire_key(key, now);
            if let Some(entry) = db.data.entries.get(key) {
                if !allowed {
                    return Reply::error("NOPERM migration destination is not enabled");
                }
                let payload = match db::rdb::payload(key, &entry.value) {
                    Ok(v) => v,
                    Err(e) => return Reply::error(e),
                };
                size = size.saturating_add(key.len()).saturating_add(payload.len());
                if size > MAX_BYTES {
                    return Reply::error("ERR MIGRATE transfer exceeds 64 MiB");
                }
                records.push((key, payload, db.deadlines.get(key).copied().unwrap_or(0)));
            }
        }
        if records.is_empty() {
            return Reply::Simple("NOKEY");
        }
        if let Err(error) = self.migration.transfer(&plan, &records, deadline) {
            return Reply::Error(error);
        }
        if !plan.copy {
            for (key, _, _) in records {
                db.delete(key);
            }
        }
        Reply::ok()
    }
}
