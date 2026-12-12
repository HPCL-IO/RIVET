use super::DEFAULT_BACKLOG;
use bytes::{Buf, Bytes};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Write},
    time::Instant,
};
use tokio::sync::watch;

struct Frame {
    end: u64,
    bytes: Bytes,
}

const FRAME_INDEX_COST: usize = std::mem::size_of::<Frame>() + std::mem::size_of::<(u64, u64)>();

pub(super) struct Reader {
    pub port: u16,
    pub ack: Option<u64>,
    pub applied: Option<u64>,
    pub durable: Option<u64>,
    pub at: Instant,
    offered: u64,
    baseline: (u64, u64),
}

pub(in crate::server) struct Session {
    pub header: String,
    pub next: u64,
    pub changed: watch::Receiver<u64>,
}

pub(super) struct Feed {
    pub id: Option<Bytes>,
    pub offset: u64,
    pub readers: HashMap<u64, Reader>,
    pub full: u64,
    pub partial: u64,
    pub missed: u64,
    pub idle_since: Option<Instant>,
    frames: VecDeque<Frame>,
    commits: VecDeque<(u64, u64)>,
    floor: (u64, u64),
    pub selected: Option<u8>,
    used: usize,
    limit: usize,
    changed: watch::Sender<u64>,
    pub ping: Instant,
}

impl Default for Feed {
    fn default() -> Self {
        Self {
            id: None,
            offset: 0,
            readers: HashMap::new(),
            full: 0,
            partial: 0,
            missed: 0,
            idle_since: None,
            frames: VecDeque::new(),
            commits: VecDeque::new(),
            floor: (0, 0),
            selected: None,
            used: 0,
            limit: DEFAULT_BACKLOG,
            changed: watch::channel(0).0,
            ping: Instant::now(),
        }
    }
}

impl Feed {
    pub fn start(&mut self, revision: u64) -> Result<(), &'static str> {
        if self.id.is_none() {
            let mut nonce = [0; 20];
            getrandom::fill(&mut nonce).map_err(|_| "ERR random source unavailable")?;
            self.id = Some(
                nonce
                    .iter()
                    .map(|v| format!("{v:02x}"))
                    .collect::<String>()
                    .into(),
            );
            self.floor = (0, revision);
        }
        Ok(())
    }

    pub fn reset(&mut self) {
        self.id = None;
        self.idle_since = None;
        self.frames = VecDeque::new();
        self.commits = VecDeque::new();
        self.readers = HashMap::new();
        self.used = 0;
        self.offset = 0;
        self.selected = None;
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub fn first(&self) -> u64 {
        self.frames
            .front()
            .map_or(self.offset + 1, |f| f.end + 1 - f.bytes.len() as u64)
    }

    pub fn resumable(&self, id: &[u8], next: u64) -> bool {
        self.id.as_deref() == Some(id) && (self.first()..=self.offset + 1).contains(&next)
    }

    pub fn join(
        &mut self,
        conn: u64,
        port: u16,
        resume: Option<u64>,
        revision: u64,
        psync2: bool,
    ) -> Session {
        let id = String::from_utf8_lossy(self.id.as_ref().unwrap());
        let (next, header, baseline) = match resume {
            Some(next) => {
                self.partial += 1;
                (
                    next,
                    if psync2 {
                        format!("+CONTINUE {id}\r\n")
                    } else {
                        "+CONTINUE\r\n".into()
                    },
                    (next - 1, self.revision_at(next - 1)),
                )
            }
            None => {
                self.full += 1;
                self.selected = None;
                (
                    self.offset + 1,
                    format!("+FULLRESYNC {id} {}\r\n", self.offset),
                    (self.offset, revision),
                )
            }
        };
        self.idle_since = None;
        self.readers.insert(
            conn,
            Reader {
                port,
                ack: None,
                applied: None,
                durable: None,
                at: Instant::now(),
                offered: next - 1,
                baseline,
            },
        );
        Session {
            header,
            next,
            changed: self.changed.subscribe(),
        }
    }

    pub fn snapshot_only(&mut self, epoch: &Bytes) -> Session {
        self.full += 1;
        let id = String::from_utf8_lossy(self.id.as_ref().unwrap_or(epoch));
        Session {
            header: format!("+FULLRESYNC {id} {}\r\n", self.offset),
            next: self.offset + 1,
            changed: self.changed.subscribe(),
        }
    }

    pub fn disconnect(&mut self, conn: u64) {
        if self.readers.remove(&conn).is_some() && self.readers.is_empty() {
            self.idle_since = Some(Instant::now());
        }
    }

    pub fn capacity(&self) -> usize {
        self.limit
    }

    pub fn resize(&mut self, limit: usize) {
        self.limit = limit.min(DEFAULT_BACKLOG);
        while self.used > self.limit {
            let frame = self.frames.pop_front().unwrap();
            self.used -= frame.bytes.len() + FRAME_INDEX_COST;
        }
        self.prune();
    }

    fn prune(&mut self) {
        let first = self.first();
        while self.commits.front().is_some_and(|(end, _)| *end < first) {
            self.floor = self.commits.pop_front().unwrap();
        }
    }

    pub fn append(&mut self, args: &[Bytes]) {
        if self.id.is_none() {
            return;
        }
        let digits = |v: usize| if v == 0 { 1 } else { v.ilog10() as usize + 1 };
        let size = args.iter().fold(3 + digits(args.len()), |n, v| {
            n + v.len() + 5 + digits(v.len())
        });
        self.offset = self
            .offset
            .checked_add(size as u64)
            .expect("Redis byte offset exhausted");
        let charge = size + FRAME_INDEX_COST;
        if charge <= self.limit {
            let mut buf = Vec::with_capacity(size);
            write!(buf, "*{}\r\n", args.len()).unwrap();
            for a in args {
                write!(buf, "${}\r\n", a.len()).unwrap();
                buf.extend_from_slice(a);
                buf.extend_from_slice(b"\r\n");
            }
            debug_assert_eq!(buf.len(), size);
            self.used += charge;
            self.frames.push_back(Frame {
                end: self.offset,
                bytes: buf.into(),
            });
        } else {
            self.frames.clear();
            self.used = 0;
        }
        self.resize(self.limit);
        self.changed.send_replace(self.offset);
    }

    pub fn mark(&mut self, revision: u64) {
        if self.id.is_none() {
            return;
        }
        if self
            .commits
            .back()
            .is_some_and(|(end, _)| *end == self.offset)
        {
            self.commits.pop_back();
        }
        self.commits.push_back((self.offset, revision));
        self.prune();
    }

    fn revision_at(&self, offset: u64) -> u64 {
        let index = self.commits.partition_point(|(end, _)| *end <= offset);
        index
            .checked_sub(1)
            .map_or(self.floor.1, |i| self.commits[i].1)
    }

    pub fn chunk(&mut self, conn: u64, next: u64) -> io::Result<Option<Bytes>> {
        if !self.readers.contains_key(&conn) || next < self.first() {
            return Err(io::Error::other(
                "Redis replication history no longer available",
            ));
        }
        let index = self.frames.partition_point(|f| f.end < next);
        let Some(frame) = self.frames.get(index) else {
            return Ok(None);
        };
        let mut bytes = frame.bytes.clone();
        bytes.advance((next + bytes.len() as u64 - 1 - frame.end) as usize);
        bytes.truncate(64 << 10);
        self.readers.get_mut(&conn).unwrap().offered = next + bytes.len() as u64 - 1;
        Ok(Some(bytes))
    }

    pub fn ack(&mut self, conn: u64, args: &[Bytes]) -> bool {
        let [kind, raw, rest @ ..] = args else {
            return false;
        };
        if !kind.eq_ignore_ascii_case(b"ACK") {
            return false;
        }
        let number = |b: &Bytes| std::str::from_utf8(b).ok()?.parse::<u64>().ok();
        let Some(n) = number(raw) else { return false };
        let durable = match rest {
            [] => None,
            [kind, raw] if kind.eq_ignore_ascii_case(b"FACK") => match number(raw) {
                Some(d) if d <= n => Some(d),
                _ => return false,
            },
            _ => return false,
        };
        let Some(reader) = self.readers.get(&conn) else {
            return false;
        };
        if n > reader.offered {
            return false;
        }
        let logical = |pos: u64| {
            let baseline = (pos >= reader.baseline.0).then_some(reader.baseline.1);
            let known = (pos >= self.floor.0).then(|| self.revision_at(pos));
            baseline.max(known)
        };
        let applied = logical(n);
        let durable = durable.and_then(logical);
        let reader = self.readers.get_mut(&conn).unwrap();
        reader.ack = reader.ack.max(Some(n));
        reader.applied = reader.applied.max(applied);
        reader.durable = reader.durable.max(durable);
        reader.at = Instant::now();
        true
    }
}
