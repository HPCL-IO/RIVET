use crate::server::{db::integer, memory::size_limit};
use parking_lot::Mutex;
use std::{
    fmt, io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(in crate::server) enum Class {
    #[default]
    Normal,
    Replica,
    Pubsub,
}
#[derive(Clone, Copy, Default, Eq, PartialEq)]
struct Limit {
    hard: u64,
    soft: u64,
    seconds: u64,
}
#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::server) struct Limits([Limit; 3]);

impl Default for Limits {
    fn default() -> Self {
        Self([
            Limit::default(),
            Limit {
                hard: 256 << 20,
                soft: 64 << 20,
                seconds: 60,
            },
            Limit {
                hard: 32 << 20,
                soft: 8 << 20,
                seconds: 60,
            },
        ])
    }
}

impl Limits {
    pub(super) fn update(&mut self, raw: &[u8]) -> Result<(), &'static str> {
        let fields: Vec<_> = raw
            .split(u8::is_ascii_whitespace)
            .filter(|f| !f.is_empty())
            .collect();
        let groups = fields.chunks_exact(4);
        if fields.is_empty() || !groups.remainder().is_empty() {
            return Err("ERR Wrong number of arguments for buffer limits");
        }
        let mut next = *self;
        for group in groups {
            let class = if group[0].eq_ignore_ascii_case(b"normal") {
                Class::Normal
            } else if group[0].eq_ignore_ascii_case(b"slave")
                || group[0].eq_ignore_ascii_case(b"replica")
            {
                Class::Replica
            } else if group[0].eq_ignore_ascii_case(b"pubsub") {
                Class::Pubsub
            } else {
                return Err("ERR Invalid client class");
            };
            next.0[class as usize] = Limit {
                hard: size_limit(group[1]).map_err(|_| "ERR Error in hard limit")?,
                soft: size_limit(group[2]).map_err(|_| "ERR Error in soft limit")?,
                seconds: integer(group[3])
                    .ok()
                    .and_then(|n| u64::try_from(n).ok())
                    .ok_or("ERR Error in soft_seconds")?,
            };
        }
        *self = next;
        Ok(())
    }
    pub(super) fn for_backlog(mut self, backlog: usize) -> Self {
        let hard = &mut self.0[Class::Replica as usize].hard;
        if *hard != 0 {
            *hard = (*hard).max(backlog as u64);
        }
        self
    }
}
impl fmt::Display for Limits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, class) in ["normal", "slave", "pubsub"].iter().enumerate() {
            let Limit {
                hard,
                soft,
                seconds,
            } = self.0[i];
            if i != 0 {
                f.write_str(" ")?;
            }
            write!(f, "{class} {hard} {soft} {seconds}")?;
        }
        Ok(())
    }
}
#[derive(Default)]
struct State {
    policy: Option<Limits>,
    class: Class,
    queued: usize,
    writing: usize,
    stream: usize,
    since: Option<Instant>,
}
impl State {
    fn usage(&self) -> usize {
        self.queued.saturating_add(self.writing).max(self.stream)
    }
    fn limit(&self) -> Limit {
        self.policy
            .map_or_else(Limit::default, |p| p.0[self.class as usize])
    }
    fn exceeded(&mut self, now: Instant) -> bool {
        let limit = self.limit();
        let used = self.usage() as u64;
        if limit.hard > 0 && used >= limit.hard {
            return true;
        }
        if limit.soft == 0 || used < limit.soft {
            self.since = None;
            return false;
        }
        now.duration_since(*self.since.get_or_insert(now)) >= Duration::from_secs(limit.seconds)
    }
}
#[derive(Default)]
pub(in crate::server) struct Pressure {
    limited: AtomicBool,
    discarded_reply: AtomicBool,
    state: Mutex<State>,
}

impl Pressure {
    pub(in crate::server) fn limited(&self) -> bool {
        self.limited.load(Ordering::Acquire)
    }
    pub(in crate::server) fn configure(&self, policy: Limits, close: &watch::Sender<bool>) {
        let mut state = self.state.lock();
        state.policy = Some(policy);
        self.refresh(&mut state, close);
    }
    pub(in crate::server) fn classify(&self, class: Class, close: &watch::Sender<bool>) {
        let mut state = self.state.lock();
        if state.class != class {
            state.class = class;
            state.since = None;
            self.refresh(&mut state, close);
        }
    }
    fn refresh(&self, state: &mut State, close: &watch::Sender<bool>) {
        let limit = state.limit();
        self.limited
            .store(limit.hard != 0 || limit.soft != 0, Ordering::Release);
        if state.exceeded(Instant::now()) {
            close.send_replace(true);
        }
    }
    pub(in crate::server) fn rejected_sample(&self, args: &[bytes::Bytes]) {
        if !self.limited() {
            return;
        }
        let Some(count) = args.get(1).and_then(|n| integer(n).ok()).filter(|n| *n < 0) else {
            return;
        };
        // Even an empty RESP bulk string occupies six bytes on the wire.
        let minimum = count.unsigned_abs().saturating_mul(6);
        let hard = self.state.lock().limit().hard;
        if hard != 0 && minimum >= hard && minimum > 16 << 10 {
            self.discarded_reply.store(true, Ordering::Release);
        }
    }
    pub(in crate::server) fn dropped_reply(&self) -> bool {
        self.discarded_reply.load(Ordering::Acquire)
            && self.discarded_reply.swap(false, Ordering::AcqRel)
    }
    pub(in crate::server) fn flush_at(&self) -> usize {
        if !self.limited() {
            return 65536;
        }
        (self.state.lock().limit().hard.clamp(65536, 16 << 20)) as usize
    }
    pub(in crate::server) fn timeout(&self) -> Duration {
        Duration::from_secs(
            self.state
                .lock()
                .limit()
                .seconds
                .saturating_add(5)
                .clamp(5, 86400),
        )
    }
    pub(in crate::server) fn memory(&self, buffer_capacity: usize) -> (usize, usize) {
        let state = self.state.lock();
        let allocated = state
            .queued
            .saturating_add(buffer_capacity.max(state.writing));
        (state.usage(), allocated.max(state.stream))
    }
    pub(in crate::server) fn check(&self, close: &watch::Sender<bool>) {
        if self.limited() && self.state.lock().exceeded(Instant::now()) {
            close.send_replace(true);
        }
    }
    pub(in crate::server) fn queue(
        self: &Arc<Self>,
        cost: usize,
        close: &watch::Sender<bool>,
    ) -> Queued {
        let mut state = self.state.lock();
        state.queued += cost;
        if state.exceeded(Instant::now()) {
            close.send_replace(true);
        }
        Queued(self.clone(), cost)
    }
    pub(in crate::server) fn output(
        &self,
        bytes: usize,
        close: &watch::Sender<bool>,
    ) -> io::Result<()> {
        let mut state = self.state.lock();
        state.writing = if bytes > 16 << 10 { bytes } else { 0 };
        if state.exceeded(Instant::now()) {
            close.send_replace(true);
            Err(io::Error::other("client output buffer limit reached"))
        } else {
            Ok(())
        }
    }
    pub(in crate::server) fn backlog(&self, end: u64, next: u64, close: &watch::Sender<bool>) {
        let bytes =
            usize::try_from(end.saturating_add(1).saturating_sub(next)).unwrap_or(usize::MAX);
        let mut state = self.state.lock();
        state.stream = bytes;
        if state.exceeded(Instant::now()) {
            close.send_replace(true);
        }
    }
}
pub(in crate::server) struct Queued(Arc<Pressure>, usize);
impl Drop for Queued {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.queued -= self.1;
        state.exceeded(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn soft_deadline_requires_one_unbroken_period() {
        let mut limits = Limits::default();
        limits.update(b"normal 0 100 3").unwrap();
        let start = Instant::now();
        let mut state = State {
            policy: Some(limits),
            queued: 101,
            ..State::default()
        };
        assert!(!state.exceeded(start));
        assert!(!state.exceeded(start + Duration::from_secs(2)));
        state.queued = 99;
        assert!(!state.exceeded(start + Duration::from_secs(2)));
        state.queued = 101;
        assert!(!state.exceeded(start + Duration::from_secs(3)));
        assert!(!state.exceeded(start + Duration::from_secs(5)));
        assert!(state.exceeded(start + Duration::from_secs(6)));
    }

    #[test]
    fn invalid_later_class_preserves_all_limits() {
        let mut limits = Limits::default();
        let before = limits.to_string();
        assert!(limits.update(b"normal 5 0 0 pubsub invalid 0 0").is_err());
        assert_eq!(limits.to_string(), before);
        limits.update(b"replica 1000 50 1").unwrap();
        let effective = limits.for_backlog(4096);
        assert_eq!(effective.0[Class::Replica as usize].hard, 4096);
        assert_eq!(limits.0[Class::Replica as usize].hard, 1000);
    }
}
