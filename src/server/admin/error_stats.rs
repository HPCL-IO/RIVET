use crate::server::{Format, Op, Reply};
use parking_lot::Mutex;
use std::{collections::BTreeMap, fmt::Write};

#[derive(Default)]
pub(in crate::server) struct ErrorStats {
    pub total: u64,
    counts: BTreeMap<String, u64>,
    disabled: bool,
}

impl ErrorStats {
    pub fn record(&mut self, message: &str) {
        self.total = self.total.saturating_add(1);
        if self.disabled {
            return;
        }
        let code = message
            .split_once(' ')
            .map(|(code, _)| code)
            .filter(|code| {
                !code.is_empty()
                    && code.len() < 31
                    && code
                        .bytes()
                        .all(|b| b.is_ascii_graphic() && b != b':' && b != b'#')
            })
            .unwrap_or("ERR");
        if let Some(count) = self.counts.get_mut(code) {
            *count = count.saturating_add(1);
        } else if self.counts.len() < 128 {
            self.counts.insert(code.to_string(), 1);
        } else {
            self.counts.clear();
            self.counts.insert("ERRORSTATS_DISABLED".into(), 1);
            self.disabled = true;
        }
    }
    pub fn write(&self, out: &mut String) {
        for (code, count) in &self.counts {
            writeln!(out, "errorstat_{code}:count={count}\r").unwrap();
        }
    }
    pub fn response(stats: &Mutex<Self>, reply: &Reply, op: Op, format: Format) {
        if let Some(message) = reply.error_message() {
            stats.lock().record(&message);
        } else if matches!(
            op,
            Op::Exec
                | Op::Rvcas
                | Op::Eval
                | Op::Evalsha
                | Op::EvalRo
                | Op::EvalshaRo
                | Op::Fcall
                | Op::FcallRo
        ) {
            Self::nested(stats, reply, format);
        }
    }
    fn nested(stats: &Mutex<Self>, value: &Reply, format: Format) {
        match value {
            Reply::Array(items) | Reply::Set(items) | Reply::Push(items) => {
                for item in items {
                    Self::nested(stats, item, format);
                }
            }
            Reply::Map(items) | Reply::Streams(items) => {
                for (k, v) in items {
                    Self::nested(stats, k, format);
                    Self::nested(stats, v, format);
                }
            }
            Reply::Protocol(two, three) => Self::nested(
                stats,
                if format == Format::Resp2 { two } else { three },
                format,
            ),
            Reply::Attributed(_, value) | Reply::Streamed(value) => {
                Self::nested(stats, value, format)
            }
            _ => {
                if let Some(message) = value.error_message() {
                    stats.lock().record(&message);
                }
            }
        }
    }
}
