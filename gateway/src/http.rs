use crate::backend::{Backend, Command, read_batch};
use crate::failure::Failure;
use crate::input::{binary, credentials, lax_integer, python_integer};
use crate::listen::ConnectionGuard;
use crate::openapi;
use crate::route::{self, Target};
use crate::telemetry::{self, RequestFacts, ServerSpan};
use crate::validation::{self, Body, BodyFailure, HttpValidationError, ValidationError};
use crate::values::json_value;
use axum::{
    Json,
    body::{Body as HttpBody, Bytes},
    extract::{
        FromRequestParts,
        ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt, stream::SplitSink};
use http_body_util::BodyExt;
use hyper::ext::ReasonPhrase;
use serde_json::json;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::watch;

pub const BODY_LIMIT: usize = 24 << 20;
pub const MESSAGE_LIMIT: usize = 16 << 20;
pub const CONNECTION_LIMIT: usize = 256;
pub const POLL_INTERVAL: Duration = Duration::from_millis(100);
const DRAIN_LIMIT: usize = 256 << 20;
const DRAIN_TIME: Duration = Duration::from_secs(30);
const CONSOLE: &str = include_str!("../console.html");
const SERVICE_RESTART: u16 = 1012;
const POLICY_VIOLATION: u16 = 1008;
const TEXT: &str = "text/plain; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";

pub const METRICS: [(&str, &str, &str); 11] = [
    ("connected_clients", "gauge", "connected_clients"),
    ("blocked_clients", "gauge", "blocked_clients"),
    ("total_commands_processed", "counter", "commands_total"),
    ("total_connections_received", "counter", "connections_total"),
    ("evicted_keys", "counter", "evicted_keys_total"),
    ("used_memory", "gauge", "live_key_bytes"),
    ("maxmemory", "gauge", "maxmemory_bytes"),
    ("rivet_journal_revision", "gauge", "journal_revision"),
    (
        "rivet_journal_synced_revision",
        "gauge",
        "journal_synced_revision",
    ),
    ("rdb_changes_since_last_save", "gauge", "changes_since_save"),
    ("uptime_in_seconds", "gauge", "uptime_seconds"),
];

#[derive(Clone)]
pub struct Gateway {
    pub backend: Arc<Backend>,
    pub connections: Arc<AtomicUsize>,
    pub shutdown: watch::Receiver<bool>,
    pub openapi: Bytes,
    pub secure: bool,
}

impl Gateway {
    pub fn new(
        backend: Arc<Backend>,
        connections: Arc<AtomicUsize>,
        shutdown: watch::Receiver<bool>,
        secure: bool,
    ) -> Self {
        let openapi = serde_json::to_vec(&openapi::document())
            .map(Bytes::from)
            .unwrap_or_default();
        Self {
            backend,
            connections,
            shutdown,
            openapi,
            secure,
        }
    }

    fn scheme(&self) -> &'static str {
        if self.secure { "https" } else { "http" }
    }
}

fn detail(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": message.into() }))).into_response()
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut response = detail(status, self.message());
        if status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static("Basic realm=\"RIVET\""),
            );
        }
        response
    }
}

fn unprocessable(detail: Vec<ValidationError>) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(HttpValidationError { detail }),
    )
        .into_response()
}

fn text(status: StatusCode, body: impl Into<String>) -> Response {
    (status, [(header::CONTENT_TYPE, TEXT)], body.into()).into_response()
}

fn handshake_rejection(status: StatusCode, body: String) -> Response {
    let mut response = text(status, body);
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

fn method_not_allowed(allow: &'static str) -> Response {
    let mut response = detail(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static(allow));
    response
}

fn not_found() -> Response {
    detail(StatusCode::NOT_FOUND, "Not Found")
}

fn too_large() -> Response {
    let mut response = detail(StatusCode::PAYLOAD_TOO_LARGE, "request exceeds size limit");
    response
        .extensions_mut()
        .insert(ReasonPhrase::from_static(b"Request Entity Too Large"));
    response
}

struct Exchange {
    response: Response,
    route: Option<&'static str>,
}

impl Exchange {
    fn routed(route: &'static str, response: Response) -> Self {
        Self {
            response,
            route: Some(route),
        }
    }

    fn unrouted(response: Response) -> Self {
        Self {
            response,
            route: None,
        }
    }
}

pub async fn handle<B>(state: Gateway, request: Request<B>, local: SocketAddr) -> Response
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<axum::BoxError>,
{
    let (mut parts, body) = request.into_parts();
    let target = Target::of(&parts.uri);
    let websocket = route::upgrade_requested(&parts.headers);
    if websocket {
        if let Some(problem) = route::handshake_problem(&parts.method, &parts.headers) {
            let status = StatusCode::from_u16(problem.status()).unwrap_or(StatusCode::BAD_REQUEST);
            let mut response = handshake_rejection(status, problem.body());
            if status == StatusCode::METHOD_NOT_ALLOWED {
                response
                    .headers_mut()
                    .insert(header::ALLOW, HeaderValue::from_static("GET"));
            }
            if status == StatusCode::UPGRADE_REQUIRED {
                response
                    .headers_mut()
                    .insert(header::UPGRADE, HeaderValue::from_static("websocket"));
            }
            return response;
        }
    } else if state.connections.load(Ordering::Relaxed) >= CONNECTION_LIMIT {
        return text(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable");
    }
    let span = ServerSpan::start(&RequestFacts {
        method: &parts.method,
        version: parts.version,
        headers: &parts.headers,
        path: &target.path,
        query: &target.query,
        secure: state.secure,
        websocket,
        local,
    });
    if websocket {
        return open_watch(state, &mut parts, target, span).await;
    }
    let exchange = exchange(&state, parts, HttpBody::new(body), &target, local).await;
    if let Some(span) = span {
        span.finish(exchange.route, Some(exchange.response.status().as_u16()));
    }
    exchange.response
}

async fn exchange(
    state: &Gateway,
    parts: Parts,
    body: HttpBody,
    target: &Target,
    local: SocketAddr,
) -> Exchange {
    let method = parts.method.clone();
    if !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS)
        && let Some(origin) = parts.headers.get(header::ORIGIN)
        && !route::same_origin(origin.as_bytes(), parts.headers.get(header::HOST))
    {
        return Exchange::unrouted(detail(StatusCode::FORBIDDEN, "cross-origin request denied"));
    }
    let content = if method == Method::POST {
        match read_limited(&parts.headers, body).await {
            Ok(content) => content,
            Err(response) => return Exchange::unrouted(response),
        }
    } else {
        Bytes::new()
    };
    let Some(template) = route::http_route(&target.path) else {
        return match route::redirect(&target.path) {
            Some((template, path)) => {
                let location = route::location(
                    state.scheme(),
                    parts.headers.get(header::HOST),
                    local,
                    &path,
                    &target.query,
                );
                let response = Response::builder()
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(header::LOCATION, location)
                    .header(header::CONTENT_LENGTH, "0")
                    .body(HttpBody::empty())
                    .unwrap_or_else(|_| not_found());
                Exchange::routed(template, response)
            }
            None => Exchange::unrouted(not_found()),
        };
    };
    let database = route::database_segment(&target.path)
        .map(|(database, _)| database.to_owned())
        .unwrap_or_default();
    let headers = &parts.headers;
    let response = match (template, &method) {
        (route::ROOT, &Method::GET) => ([(header::CONTENT_TYPE, HTML)], CONSOLE).into_response(),
        (route::ROOT | route::SNAPSHOT | route::METRICS, _) if method != Method::GET => {
            method_not_allowed("GET")
        }
        (route::EXECUTE | route::TRANSACTIONS, _) if method != Method::POST => {
            method_not_allowed("POST")
        }
        (route::OPENAPI | route::DOCS | route::REDOC, _)
            if !matches!(method, Method::GET | Method::HEAD) =>
        {
            method_not_allowed("GET, HEAD")
        }
        (route::EXECUTE, _) => execute_command(state, &database, headers, &content).await,
        (route::TRANSACTIONS, _) => execute_transaction(state, &database, headers, &content).await,
        (route::SNAPSHOT, _) => read_snapshot(state, &database, &target.query, headers).await,
        (route::METRICS, _) => export_metrics(state, headers).await,
        (route::OPENAPI, _) => (
            [(header::CONTENT_TYPE, "application/json")],
            state.openapi.clone(),
        )
            .into_response(),
        (route::DOCS, _) => {
            ([(header::CONTENT_TYPE, HTML)], openapi::swagger_page()).into_response()
        }
        _ => ([(header::CONTENT_TYPE, HTML)], openapi::redoc_page()).into_response(),
    };
    Exchange::routed(template, response)
}

fn acceptable_length(value: &[u8]) -> bool {
    value.len() <= 18
        && !value.is_empty()
        && value.iter().all(u8::is_ascii_digit)
        && std::str::from_utf8(value)
            .ok()
            .and_then(|text| text.parse::<u64>().ok())
            .is_some_and(|length| length <= BODY_LIMIT as u64)
}

enum Collected {
    Complete(Bytes),
    Exceeded(HttpBody),
    Disconnected,
}

async fn collect_limited(mut body: HttpBody, limit: usize) -> Collected {
    let mut buffer = BytesMut::new();
    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            return Collected::Disconnected;
        };
        if let Some(data) = frame.data_ref() {
            if buffer.len() + data.len() > limit {
                return Collected::Exceeded(body);
            }
            buffer.extend_from_slice(data);
        }
    }
    Collected::Complete(buffer.freeze())
}

fn discard(headers: &HeaderMap, mut body: HttpBody) {
    let waits_for_continue = headers
        .get(header::EXPECT)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"100-continue"));
    if waits_for_continue {
        return;
    }
    tokio::spawn(async move {
        let drain = async {
            let mut drained = 0;
            while let Some(Ok(frame)) = body.frame().await {
                drained += frame.data_ref().map_or(0, Bytes::len);
                if drained > DRAIN_LIMIT {
                    break;
                }
            }
        };
        let _ = tokio::time::timeout(DRAIN_TIME, drain).await;
    });
}

async fn read_limited(headers: &HeaderMap, body: HttpBody) -> Result<Bytes, Response> {
    if let Some(length) = headers.get(header::CONTENT_LENGTH)
        && !acceptable_length(length.as_bytes())
    {
        discard(headers, body);
        return Err(too_large());
    }
    match collect_limited(body, BODY_LIMIT).await {
        Collected::Complete(bytes) => Ok(bytes),
        Collected::Exceeded(rest) => {
            discard(headers, rest);
            Err(too_large())
        }
        Collected::Disconnected => Err(StatusCode::BAD_REQUEST.into_response()),
    }
}

fn authorization(headers: &HeaderMap) -> Option<&[u8]> {
    headers
        .get(header::AUTHORIZATION)
        .map(HeaderValue::as_bytes)
}

fn query_value(query: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(query.as_bytes())
        .filter(|(key, _)| key == name)
        .last()
        .map(|(_, value)| value.into_owned())
}

fn parse_body(headers: &HeaderMap, bytes: &[u8]) -> Result<Body, Response> {
    validation::read_body(headers, bytes).map_err(|failure| match failure {
        BodyFailure::Unreadable => detail(
            StatusCode::BAD_REQUEST,
            "There was an error parsing the body",
        ),
        BodyFailure::Invalid(error) => unprocessable(vec![*error]),
    })
}

fn path_database(raw: &str, errors: &mut Vec<ValidationError>) -> Option<i128> {
    validation::integer("path", "database", raw)
        .map_err(|error| errors.push(*error))
        .ok()
}

async fn respond(work: impl Future<Output = Result<Response, Failure>>) -> Response {
    work.await.unwrap_or_else(IntoResponse::into_response)
}

fn decode_args(args: &[String]) -> Result<Vec<Vec<u8>>, Failure> {
    args.iter().map(|arg| binary(arg)).collect()
}

async fn execute_command(
    state: &Gateway,
    database: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    let body = match parse_body(headers, body) {
        Ok(body) => body,
        Err(response) => return response,
    };
    let mut errors = Vec::new();
    let database = path_database(database, &mut errors);
    let command = validation::body_value(body, &mut errors)
        .and_then(|value| validation::argument_list(&value, &["body".into()], &mut errors));
    let (Some(database), Some(command)) = (database, command) else {
        return unprocessable(errors);
    };
    respond(async {
        let parent = telemetry::http_context(headers);
        let auth = credentials(authorization(headers))?;
        let args = decode_args(&command.args)?;
        let reply = state
            .backend
            .execute(database, auth.as_ref(), &command.name, &args, &parent)
            .await?;
        Ok(Json(json_value(&reply)).into_response())
    })
    .await
}

async fn execute_transaction(
    state: &Gateway,
    database: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    let body = match parse_body(headers, body) {
        Ok(body) => body,
        Err(response) => return response,
    };
    let mut errors = Vec::new();
    let database = path_database(database, &mut errors);
    let transaction = validation::body_value(body, &mut errors)
        .and_then(|value| validation::transaction(&value, &["body".into()], &mut errors));
    let (Some(database), Some(transaction)) = (database, transaction) else {
        return unprocessable(errors);
    };
    respond(async {
        let parent = telemetry::http_context(headers);
        let commands = transaction
            .commands
            .iter()
            .map(|command| {
                Ok(Command {
                    name: command.name.clone(),
                    args: decode_args(&command.args)?,
                })
            })
            .collect::<Result<Vec<_>, Failure>>()?;
        let auth = credentials(authorization(headers))?;
        let reply = state
            .backend
            .transact(
                database,
                auth.as_ref(),
                &commands,
                transaction.rollback,
                &parent,
            )
            .await?;
        Ok(Json(json_value(&reply)).into_response())
    })
    .await
}

async fn read_snapshot(
    state: &Gateway,
    database: &str,
    query: &str,
    headers: &HeaderMap,
) -> Response {
    let database = match validation::integer("path", "database", database) {
        Ok(database) => database,
        Err(error) => return unprocessable(vec![*error]),
    };
    let pattern = query_value(query, "pattern").unwrap_or_else(|| "*".to_owned());
    respond(async {
        let auth = credentials(authorization(headers))?;
        let mut client = state.backend.connect(database, auth.as_ref()).await?;
        let batch = read_batch(&mut client, pattern.as_bytes(), &Bytes::new(), 0).await?;
        Ok(Json(batch.json()).into_response())
    })
    .await
}

pub fn python_lines(text: &str) -> impl Iterator<Item = &str> {
    text.split(|symbol| {
        matches!(
            symbol,
            '\n' | '\r' | '\x0b' | '\x0c' | '\x1c' | '\x1d' | '\x1e'
        )
    })
}

pub fn render_metrics(info: &str) -> Option<String> {
    let fields: HashMap<&str, &str> = python_lines(info)
        .filter_map(|line| line.split_once(':'))
        .collect();
    let mut output = Vec::new();
    for (key, kind, name) in METRICS {
        if let Some(value) = fields.get(key) {
            let number = python_integer(value)?;
            output.push(format!("# TYPE rivet_{name} {kind}"));
            output.push(format!("rivet_{name} {number}"));
        }
    }
    Some(output.join("\n") + "\n")
}

async fn export_metrics(state: &Gateway, headers: &HeaderMap) -> Response {
    respond(async {
        let parent = telemetry::http_context(headers);
        let auth = credentials(authorization(headers))?;
        let info = state
            .backend
            .execute(0, auth.as_ref(), "INFO", &[], &parent)
            .await?;
        let text = info
            .bulk()
            .filter(|data| data.is_ascii())
            .and_then(|data| std::str::from_utf8(data).ok());
        let Some(body) = text.and_then(render_metrics) else {
            return Ok(self::text(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
            ));
        };
        Ok((
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response())
    })
    .await
}

struct Subscription {
    database: i128,
    pattern: String,
    epoch: String,
    revision: i128,
    authorization: Option<Vec<u8>>,
}

enum Ending {
    Disconnected,
    ShuttingDown,
}

fn forbidden_handshake() -> Response {
    handshake_rejection(StatusCode::FORBIDDEN, String::new())
}

async fn open_watch(
    state: Gateway,
    parts: &mut Parts,
    target: Target,
    span: Option<ServerSpan>,
) -> Response {
    let finish = |span: Option<ServerSpan>, route| {
        if let Some(span) = span {
            span.finish(route, None);
        }
    };
    let Some(template) = route::websocket_route(&target.path) else {
        finish(span, None);
        return forbidden_handshake();
    };
    let database = route::database_segment(&target.path)
        .and_then(|(database, _)| validation::integer("path", "database", database).ok());
    let revision = match query_value(&target.query, "revision") {
        Some(raw) => lax_integer(&raw),
        None => Some(0),
    };
    let headers = &parts.headers;
    let cross_origin = headers
        .get(header::ORIGIN)
        .is_some_and(|origin| !route::same_origin(origin.as_bytes(), headers.get(header::HOST)));
    let upgrade = WebSocketUpgrade::from_request_parts(parts, &()).await;
    let (Some(database), Some(revision), false, Ok(upgrade)) =
        (database, revision, cross_origin, upgrade)
    else {
        finish(span, Some(template));
        return forbidden_handshake();
    };
    let subscription = Subscription {
        database,
        pattern: query_value(&target.query, "pattern").unwrap_or_else(|| "*".to_owned()),
        epoch: query_value(&target.query, "epoch").unwrap_or_default(),
        revision,
        authorization: authorization(&parts.headers).map(<[u8]>::to_vec),
    };
    let guard = ConnectionGuard::new(&state.connections);
    upgrade
        .max_message_size(MESSAGE_LIMIT)
        .max_frame_size(MESSAGE_LIMIT)
        .on_upgrade(move |socket| async move {
            let _guard = guard;
            stream_changes(socket, state, subscription).await;
            finish(span, Some(template));
        })
}

fn close_frame(code: u16) -> Message {
    Message::Close(Some(CloseFrame {
        code,
        reason: Utf8Bytes::from_static(""),
    }))
}

async fn stream_changes(socket: WebSocket, state: Gateway, subscription: Subscription) {
    let (mut sender, mut receiver) = socket.split();
    let (closed_sender, mut closed) = watch::channel(false);
    let reader = tokio::spawn(async move {
        while let Some(Ok(message)) = receiver.next().await {
            if matches!(message, Message::Close(_)) {
                break;
            }
        }
        let _ = closed_sender.send(true);
    });
    let mut shutdown = state.shutdown.clone();
    let outcome = follow(
        &mut sender,
        &state.backend,
        subscription,
        &mut closed,
        &mut shutdown,
    )
    .await;
    match outcome {
        Ok(Ending::Disconnected) => {}
        Ok(Ending::ShuttingDown) => {
            let _ = sender.send(close_frame(SERVICE_RESTART)).await;
        }
        Err(failure) => {
            let error = json!({ "error": failure.message() }).to_string();
            let _ = sender.send(Message::Text(error.into())).await;
            let _ = sender.send(close_frame(POLICY_VIOLATION)).await;
        }
    }
    reader.abort();
}

async fn follow(
    sender: &mut SplitSink<WebSocket, Message>,
    backend: &Backend,
    subscription: Subscription,
    closed: &mut watch::Receiver<bool>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Ending, Failure> {
    let auth = credentials(subscription.authorization.as_deref())?;
    if !subscription.epoch.is_ascii() || subscription.revision < 0 {
        return Err(Failure::input("invalid cursor"));
    }
    let mut revision =
        u64::try_from(subscription.revision).map_err(|_| Failure::input("invalid cursor"))?;
    let mut epoch = Bytes::from(subscription.epoch.into_bytes());
    let mut client = backend
        .connect(subscription.database, auth.as_ref())
        .await?;
    loop {
        if *closed.borrow() {
            return Ok(Ending::Disconnected);
        }
        if *shutdown.borrow() {
            return Ok(Ending::ShuttingDown);
        }
        let batch = read_batch(
            &mut client,
            subscription.pattern.as_bytes(),
            &epoch,
            revision,
        )
        .await?;
        if batch.advances(&epoch, revision) {
            let text = batch.json().to_string();
            if sender.send(Message::Text(text.into())).await.is_err() {
                return Ok(Ending::Disconnected);
            }
        } else {
            tokio::select! {
                _ = closed.changed() => return Ok(Ending::Disconnected),
                _ = shutdown.changed() => return Ok(Ending::ShuttingDown),
                _ = tokio::time::sleep(POLL_INTERVAL) => {}
            }
        }
        epoch = batch.epoch;
        revision = batch.revision;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_content_length() {
        assert!(acceptable_length(b"0"));
        assert!(acceptable_length(b"25165824"));
        assert!(!acceptable_length(b"25165825"));
        assert!(!acceptable_length(b"9999999999999999999"));
        assert!(!acceptable_length(b""));
        assert!(!acceptable_length(b"+1"));
        assert!(!acceptable_length(b"1 "));
    }

    #[test]
    fn renders_prometheus_text_from_info() {
        let info = "# Server\r\nuptime_in_seconds:4\r\nconnected_clients:2\r\nused_memory:47138\r\nmaxmemory:0\r\nother:x\r\ntotal_commands_processed:1_000\r\n";
        assert_eq!(
            render_metrics(info).unwrap(),
            concat!(
                "# TYPE rivet_connected_clients gauge\nrivet_connected_clients 2\n",
                "# TYPE rivet_commands_total counter\nrivet_commands_total 1000\n",
                "# TYPE rivet_live_key_bytes gauge\nrivet_live_key_bytes 47138\n",
                "# TYPE rivet_maxmemory_bytes gauge\nrivet_maxmemory_bytes 0\n",
                "# TYPE rivet_uptime_seconds gauge\nrivet_uptime_seconds 4\n"
            )
        );
        assert_eq!(render_metrics("").unwrap(), "\n");
        assert_eq!(render_metrics("used_memory:1.5M"), None);
        assert_eq!(
            render_metrics("evicted_keys:1\nevicted_keys:7").unwrap(),
            "# TYPE rivet_evicted_keys_total counter\nrivet_evicted_keys_total 7\n"
        );
    }

    #[test]
    fn reads_the_last_query_value() {
        assert_eq!(
            query_value("pattern=a&pattern=b%2A", "pattern").as_deref(),
            Some("b*")
        );
        assert_eq!(
            query_value("pattern=a+b", "pattern").as_deref(),
            Some("a b")
        );
        assert_eq!(query_value("epoch", "epoch").as_deref(), Some(""));
        assert_eq!(query_value("", "pattern"), None);
    }
}
