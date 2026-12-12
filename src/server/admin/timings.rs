use super::{Bytes, Reply};
use std::fmt::Write;

#[derive(Default)]
pub(super) struct Event {
    pub(super) history: std::collections::VecDeque<(i64, u64)>,
    pub(super) peak: u64,
}
impl Event {
    pub(super) fn record(&mut self, second: i64, duration: u64) {
        self.peak = self.peak.max(duration);
        if let Some((_, ms)) = self.history.back_mut().filter(|v| v.0 == second) {
            *ms = (*ms).max(duration);
        } else {
            if self.history.len() == 160 {
                self.history.pop_front();
            }
            self.history.push_back((second, duration));
        }
    }
}

#[derive(Default)]
pub(super) struct Timings {
    calls: u64,
    micros: u64,
    pub(super) errors: u64,
    pub(super) rejected: u64,
    histogram: [u64; 32],
    measured: u64,
}
impl Timings {
    pub fn record(&mut self, micros: u64, failed: bool, track: bool) {
        self.calls = self.calls.saturating_add(1);
        self.micros = self.micros.saturating_add(micros);
        self.errors = self.errors.saturating_add(u64::from(failed));
        if track {
            let bucket = micros
                .max(1)
                .saturating_sub(1)
                .checked_ilog2()
                .map_or(0, |n| n + 1)
                .min(31) as usize;
            self.histogram[bucket] = self.histogram[bucket].saturating_add(1);
            self.measured = self.measured.saturating_add(1);
        }
    }
    pub fn reply(&self) -> Option<Reply> {
        if self.measured == 0 {
            return None;
        }
        let mut total = 0u64;
        let hist = self
            .histogram
            .iter()
            .enumerate()
            .filter_map(|(i, count)| {
                if *count == 0 {
                    return None;
                }
                total += count;
                Some((Reply::Int(1i64 << i), Reply::Int(total as i64)))
            })
            .collect();
        Some(Reply::Map(vec![
            (Reply::text("calls"), Reply::Int(self.measured as i64)),
            (Reply::text("histogram_usec"), Reply::Map(hist)),
        ]))
    }
    pub fn info(&self, output: &mut String, name: &str) {
        writeln!(
            output,
            "cmdstat_{name}:calls={},usec={},usec_per_call={:.2},rejected_calls={},failed_calls={}\r",
            self.calls,
            self.micros,
            self.micros as f64 / self.calls.max(1) as f64,
            self.rejected,
            self.errors
        )
        .unwrap();
    }
}

pub(super) fn selected(name: &str, terms: &[Bytes]) -> bool {
    terms.is_empty()
        || terms.iter().any(|t| {
            name.as_bytes().eq_ignore_ascii_case(t)
                || name
                    .split_once('|')
                    .is_some_and(|(base, _)| base.as_bytes().eq_ignore_ascii_case(t))
        })
}
