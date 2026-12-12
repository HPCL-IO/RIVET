use super::wire::{Format, Op, Reply};
use serde_json::json;
use std::{
    fmt::Write as _,
    io,
    net::SocketAddr,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, watch},
    time::timeout,
};

#[derive(Clone, Default)]
pub struct Observability {
    pub metrics_bind: Option<SocketAddr>,
    pub traces_endpoint: Option<String>,
    pub trace_every: Option<u64>,
}

#[derive(Default)]
struct Counter {
    calls: AtomicU64,
    failed: AtomicU64,
    nanos: AtomicU64,
}

const PROTOCOLS: [&str; 3] = ["resp2", "resp3", "rvt1"];

pub(super) struct Telemetry {
    counters: Vec<Counter>,
    traces: Option<mpsc::Sender<Span>>,
    sequence: AtomicU64,
    every: u64,
    dropped: AtomicU64,
    stop: watch::Sender<()>,
}

struct Span {
    command: Op,
    protocol: usize,
    start: u64,
    end: u64,
    failed: bool,
}

pub(super) struct Observation<'a> {
    telemetry: &'a Telemetry,
    command: Op,
    protocol: usize,
    start: Instant,
    timestamp: Option<u64>,
    pub failed: bool,
}

impl Drop for Observation<'_> {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let counter = self.telemetry.counter(self.command, self.protocol);
        counter.calls.fetch_add(1, Relaxed);
        counter.failed.fetch_add(u64::from(self.failed), Relaxed);
        counter.nanos.fetch_add(elapsed, Relaxed);
        if let (Some(channel), Some(start)) = (&self.telemetry.traces, self.timestamp) {
            let span = Span {
                command: self.command,
                protocol: self.protocol,
                start,
                end: start.saturating_add(elapsed),
                failed: self.failed,
            };
            if channel.try_send(span).is_err() {
                self.telemetry.dropped.fetch_add(1, Relaxed);
            }
        }
    }
}

impl Telemetry {
    pub async fn start(cfg: &Observability) -> io::Result<Option<Arc<Self>>> {
        if cfg.metrics_bind.is_none() && cfg.traces_endpoint.is_none() {
            return Ok(None);
        }
        let every = cfg.trace_every.unwrap_or(1);
        if every == 0 {
            return Err(io::Error::other("trace sampling interval must be positive"));
        }
        let endpoint = cfg
            .traces_endpoint
            .as_deref()
            .map(reqwest::Url::parse)
            .transpose()
            .map_err(io::Error::other)?;
        if let Some(url) = &endpoint
            && (!matches!(url.scheme(), "http" | "https")
                || url.host().is_none()
                || url.password().is_some()
                || !url.username().is_empty())
        {
            return Err(io::Error::other(
                "expected an HTTP or HTTPS OTLP trace endpoint",
            ));
        }
        let listener = match cfg.metrics_bind {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let (tx, rx) = mpsc::channel(2048);
        let (stop, stopped) = watch::channel(());
        let this = Arc::new(Self {
            counters: (0..(1 + Op::ALL.len()) * PROTOCOLS.len())
                .map(|_| Counter::default())
                .collect(),
            traces: endpoint.as_ref().map(|_| tx),
            sequence: AtomicU64::new(0),
            every,
            dropped: AtomicU64::new(0),
            stop,
        });
        if let Some(endpoint) = endpoint {
            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(io::Error::other)?;
            tokio::spawn(export(rx, http, endpoint, Arc::downgrade(&this)));
        }
        if let Some(listener) = listener {
            tokio::spawn(serve_metrics(listener, Arc::downgrade(&this), stopped));
        }
        Ok(Some(this))
    }

    fn counter(&self, op: Op, protocol: usize) -> &Counter {
        &self.counters[op as usize * PROTOCOLS.len() + protocol]
    }

    pub fn observe(&self, command: Op, format: Format) -> Observation<'_> {
        let protocol = match format {
            Format::Resp2 => 0,
            Format::Resp3 => 1,
            Format::Native => 2,
        };
        let sampled = self.traces.is_some()
            && self
                .sequence
                .fetch_add(1, Relaxed)
                .is_multiple_of(self.every);
        let timestamp = sampled.then(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
                .min(u64::MAX as u128) as u64
        });
        Observation {
            telemetry: self,
            command,
            protocol,
            start: Instant::now(),
            timestamp,
            failed: true,
        }
    }

    fn render(&self) -> String {
        let mut out = String::new();
        for (metric, description) in [
            (
                "requests_total",
                "Completed or interrupted TCP command requests",
            ),
            (
                "request_errors_total",
                "Command errors and interrupted requests",
            ),
            (
                "request_duration_seconds_sum",
                "Cumulative wall time of TCP commands in seconds",
            ),
        ] {
            writeln!(
                out,
                "# HELP rivet_{metric} {description}\n# TYPE rivet_{metric} counter"
            )
            .unwrap();
            for op in std::iter::once(&Op::Unknown).chain(Op::ALL) {
                for (index, protocol) in PROTOCOLS.iter().enumerate() {
                    let c = self.counter(*op, index);
                    let calls = c.calls.load(Relaxed);
                    if calls == 0 {
                        continue;
                    }
                    let name = op.name().to_ascii_uppercase();
                    write!(
                        out,
                        "rivet_{metric}{{command=\"{name}\",protocol=\"{protocol}\"}} "
                    )
                    .unwrap();
                    match metric {
                        "requests_total" => writeln!(out, "{calls}"),
                        "request_errors_total" => writeln!(out, "{}", c.failed.load(Relaxed)),
                        _ => writeln!(out, "{:.9}", c.nanos.load(Relaxed) as f64 / 1e9),
                    }
                    .unwrap();
                }
            }
        }
        writeln!(
            out,
            "# TYPE rivet_trace_spans_dropped_total counter\nrivet_trace_spans_dropped_total {}",
            self.dropped.load(Relaxed)
        )
        .unwrap();
        out
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        self.stop.send_replace(());
    }
}

pub(super) fn failed(reply: &Reply) -> bool {
    match reply {
        Reply::Attributed(_, v) | Reply::Streamed(v) => failed(v),
        Reply::BlobError(_) | Reply::Error(_) => true,
        Reply::Array(items) => items.iter().any(failed),
        _ => false,
    }
}

async fn serve_metrics(
    listener: TcpListener,
    owner: Weak<Telemetry>,
    mut stopped: watch::Receiver<()>,
) {
    let slots = Arc::new(Semaphore::new(8));
    loop {
        let stream = tokio::select! {
            _ = stopped.changed() => return,
            conn = listener.accept() => match conn { Ok((s, _)) => s, Err(_) => return },
        };
        if let Ok(permit) = slots.clone().try_acquire_owned() {
            let owner = owner.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = timeout(Duration::from_secs(2), scrape(stream, owner)).await;
            });
        }
    }
}

async fn scrape(mut stream: TcpStream, owner: Weak<Telemetry>) -> io::Result<()> {
    let mut buf = [0; 4096];
    let mut n = 0;
    while n < buf.len() && !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
        let read = stream.read(&mut buf[n..]).await?;
        if read == 0 {
            return Ok(());
        }
        n += read;
    }
    let valid = [
        b"GET /metrics HTTP/1.1\r\n".as_slice(),
        b"GET /metrics HTTP/1.0\r\n",
    ]
    .iter()
    .any(|line| buf[..n].starts_with(line))
        && buf[..n].windows(4).any(|w| w == b"\r\n\r\n");
    let (code, body) = if valid {
        (
            "200 OK",
            owner.upgrade().map_or_else(String::new, |v| v.render()),
        )
    } else {
        ("404 Not Found", String::new())
    };
    let header = format!(
        "HTTP/1.1 {code}\r\nConnection: close\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await
}

impl Span {
    fn json(self) -> io::Result<serde_json::Value> {
        let mut id = [0u8; 24];
        getrandom::fill(&mut id).map_err(io::Error::other)?;
        let trace = format!(
            "{:032x}",
            u128::from_be_bytes(id[..16].try_into().unwrap()).max(1)
        );
        let span = format!(
            "{:016x}",
            u64::from_be_bytes(id[16..].try_into().unwrap()).max(1)
        );
        let command = self.command.name().to_ascii_uppercase();
        Ok(json!({
            "traceId": trace, "spanId": span, "name": command, "kind": 2,
            "startTimeUnixNano": self.start.to_string(), "endTimeUnixNano": self.end.to_string(),
            "attributes": [
                {"key":"db.system.name","value":{"stringValue":"rivet"}},
                {"key":"db.operation.name","value":{"stringValue":command}},
                {"key":"network.protocol.name","value":{"stringValue":PROTOCOLS[self.protocol]}}
            ],
            "status": {"code": if self.failed { 2 } else { 0 }}
        }))
    }
}

async fn export(
    mut rx: mpsc::Receiver<Span>,
    http: reqwest::Client,
    url: reqwest::Url,
    owner: Weak<Telemetry>,
) {
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        let timer = tokio::time::sleep(Duration::from_millis(50));
        tokio::pin!(timer);
        while batch.len() < 256 {
            tokio::select! {
                _ = &mut timer => break,
                item = rx.recv() => match item {Some(value) => batch.push(value),None => break}
            }
        }
        let count = batch.len() as u64;
        let spans = batch
            .into_iter()
            .map(Span::json)
            .collect::<io::Result<Vec<_>>>();
        let sent = if let Ok(spans) = spans {
            let data = json!({"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"rivet-server"}}]},"scopeSpans":[{"scope":{"name":"rivet.server"},"spans":spans}]}]});
            http.post(url.clone())
                .header("Content-Type", "application/json")
                .body(data.to_string())
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
        } else {
            false
        };
        if !sent && let Some(owner) = owner.upgrade() {
            owner.dropped.fetch_add(count, Relaxed);
        }
    }
}
