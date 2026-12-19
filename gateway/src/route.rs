use axum::http::{HeaderMap, HeaderValue, Method, Uri, header};
use std::net::{Ipv6Addr, SocketAddr};

pub const ROOT: &str = "/";
pub const EXECUTE: &str = "/v1/databases/{database}/execute";
pub const TRANSACTIONS: &str = "/v1/databases/{database}/transactions";
pub const SNAPSHOT: &str = "/v1/databases/{database}/snapshot";
pub const WATCH: &str = "/v1/databases/{database}/watch";
pub const METRICS: &str = "/metrics";
pub const OPENAPI: &str = "/openapi.json";
pub const DOCS: &str = "/docs";
pub const REDOC: &str = "/redoc";

const LOCATION_SAFE: &[u8] = b":/%#?=@[]!$&'()*+,;";

pub struct Target {
    pub path: String,
    pub query: String,
}

impl Target {
    pub fn of(uri: &Uri) -> Self {
        let raw = match (uri.scheme_str(), uri.authority()) {
            (Some(scheme), Some(authority)) => format!("{scheme}://{authority}{}", uri.path()),
            _ => uri.path().to_owned(),
        };
        Self {
            path: unquote(&raw),
            query: uri.query().unwrap_or_default().to_owned(),
        }
    }
}

pub fn latin1(bytes: &[u8]) -> String {
    bytes.iter().map(|&byte| char::from(byte)).collect()
}

pub fn unquote(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = (bytes[index] == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .filter(|pair| pair.iter().all(u8::is_ascii_hexdigit))
            .and_then(|pair| std::str::from_utf8(pair).ok())
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match escaped {
            Some(byte) => {
                decoded.push(byte);
                index += 3;
            }
            None => {
                decoded.push(bytes[index]);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

pub fn quote(text: &str, safe: &[u8]) -> String {
    let mut quoted = String::with_capacity(text.len());
    for &byte in text.as_bytes() {
        if byte.is_ascii_alphanumeric() || b"_.-~".contains(&byte) || safe.contains(&byte) {
            quoted.push(char::from(byte));
        } else {
            quoted.push_str(&format!("%{byte:02X}"));
        }
    }
    quoted
}

fn matched(path: &str) -> &str {
    path.strip_suffix('\n').unwrap_or(path)
}

pub fn database_segment(path: &str) -> Option<(&str, &str)> {
    let rest = matched(path).strip_prefix("/v1/databases/")?;
    let (database, action) = rest.split_once('/')?;
    (!database.is_empty() && !action.contains('/')).then_some((database, action))
}

pub fn http_route(path: &str) -> Option<&'static str> {
    match matched(path) {
        "/" => Some(ROOT),
        "/metrics" => Some(METRICS),
        "/openapi.json" => Some(OPENAPI),
        "/docs" => Some(DOCS),
        "/redoc" => Some(REDOC),
        _ => match database_segment(path)?.1 {
            "execute" => Some(EXECUTE),
            "transactions" => Some(TRANSACTIONS),
            "snapshot" => Some(SNAPSHOT),
            _ => None,
        },
    }
}

pub fn websocket_route(path: &str) -> Option<&'static str> {
    (database_segment(path)?.1 == "watch").then_some(WATCH)
}

pub fn redirect(path: &str) -> Option<(&'static str, String)> {
    if path == "/" {
        return None;
    }
    let candidate = if path.ends_with('/') {
        path.trim_end_matches('/').to_owned()
    } else {
        format!("{path}/")
    };
    http_route(&candidate).map(|route| (route, candidate))
}

fn default_port(scheme: &str) -> u16 {
    if matches!(scheme, "https" | "wss") {
        443
    } else {
        80
    }
}

pub fn location(
    scheme: &str,
    host: Option<&HeaderValue>,
    local: SocketAddr,
    path: &str,
    query: &str,
) -> String {
    let mut url = match host {
        Some(host) => format!("{scheme}://{}{path}", latin1(host.as_bytes())),
        None if local.port() == default_port(scheme) => {
            format!("{scheme}://{}{path}", local.ip())
        }
        None => format!("{scheme}://{}:{}{path}", local.ip(), local.port()),
    };
    if !query.is_empty() {
        url.push('?');
        url.push_str(query);
    }
    quote(&url, LOCATION_SAFE)
}

fn valid_bracketed_host(netloc: &str) -> bool {
    let host = netloc
        .split_once('[')
        .map(|(_, rest)| rest.split(']').next().unwrap_or_default())
        .unwrap_or_default();
    if let Some(future) = host.strip_prefix('v') {
        return future.split_once('.').is_some_and(|(hex, tail)| {
            !hex.is_empty() && hex.bytes().all(|byte| byte.is_ascii_hexdigit()) && !tail.is_empty()
        });
    }
    let (address, zone) = match host.split_once('%') {
        Some((address, zone)) => (address, Some(zone)),
        None => (host, None),
    };
    zone.is_none_or(|zone| !zone.is_empty()) && address.parse::<Ipv6Addr>().is_ok()
}

struct Split {
    netloc: String,
    remainder: bool,
}

fn split_url(url: &str) -> Option<Split> {
    let url: String = url
        .trim_start_matches(|symbol: char| symbol <= ' ')
        .chars()
        .filter(|symbol| !matches!(symbol, '\t' | '\r' | '\n'))
        .collect();
    let rest = match url.find(':') {
        Some(index)
            if index > 0
                && url.as_bytes()[0].is_ascii_alphabetic()
                && url[..index].bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.')
                }) =>
        {
            &url[index + 1..]
        }
        _ => url.as_str(),
    };
    let Some(after) = rest.strip_prefix("//") else {
        return Some(Split {
            netloc: String::new(),
            remainder: !rest.is_empty(),
        });
    };
    let end = after.find(['/', '?', '#']).unwrap_or(after.len());
    let netloc = &after[..end];
    let opened = netloc.contains('[');
    if opened != netloc.contains(']') || (opened && !valid_bracketed_host(netloc)) {
        return None;
    }
    let tail = &after[end..];
    let (before_fragment, fragment) = tail.split_once('#').unwrap_or((tail, ""));
    let (path, query) = before_fragment
        .split_once('?')
        .unwrap_or((before_fragment, ""));
    Some(Split {
        netloc: netloc.to_owned(),
        remainder: !path.is_empty() || !query.is_empty() || !fragment.is_empty(),
    })
}

pub fn netloc(url: &str) -> Option<String> {
    split_url(url).map(|split| split.netloc)
}

pub fn same_origin(origin: &[u8], host: Option<&HeaderValue>) -> bool {
    let Some(host) = host else {
        return false;
    };
    netloc(&latin1(origin)).is_some_and(|netloc| netloc == latin1(host.as_bytes()))
}

pub fn server_address(
    host: Option<&HeaderValue>,
    scheme: &str,
    local: SocketAddr,
) -> Option<(String, u16)> {
    let Some(host) = host else {
        return Some((local.ip().to_string(), local.port()));
    };
    let split = split_url(&format!("//{}", latin1(host.as_bytes())))?;
    if split.remainder || split.netloc.contains('@') {
        return None;
    }
    let (hostname, port) = match split.netloc.split_once('[') {
        Some((_, bracketed)) => {
            let (hostname, after) = bracketed.split_once(']').unwrap_or((bracketed, ""));
            (hostname, after.split_once(':').map(|(_, port)| port))
        }
        None => match split.netloc.split_once(':') {
            Some((hostname, port)) => (hostname, Some(port)),
            None => (split.netloc.as_str(), None),
        },
    };
    if hostname.is_empty() {
        return None;
    }
    let port = match port.filter(|port| !port.is_empty()) {
        None => default_port(scheme),
        Some(port) if port.bytes().all(|byte| byte.is_ascii_digit()) => port.parse().ok()?,
        Some(_) => return None,
    };
    let (address, zone) = match hostname.split_once('%') {
        Some((address, zone)) => (address, Some(zone)),
        None => (hostname, None),
    };
    let address = match zone {
        Some(zone) => format!("{}%{zone}", address.to_lowercase()),
        None => address.to_lowercase(),
    };
    Some((address, port))
}

pub fn upgrade_requested(headers: &HeaderMap) -> bool {
    let connection = headers.get_all(header::CONNECTION).iter().next_back();
    let upgrade = headers.get_all(header::UPGRADE).iter().next_back();
    let wants_upgrade = connection.is_some_and(|value| {
        value
            .as_bytes()
            .split(|&byte| byte == b',')
            .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
    });
    wants_upgrade
        && upgrade.is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"))
}

pub enum HandshakeProblem {
    Request,
    Method(String),
    Upgrade(String),
    Header(String),
}

impl HandshakeProblem {
    pub fn status(&self) -> u16 {
        match self {
            Self::Request => 400,
            Self::Method(_) => 405,
            Self::Upgrade(_) => 426,
            Self::Header(_) => 400,
        }
    }

    pub fn body(&self) -> String {
        match self {
            Self::Request => "Failed to open a WebSocket connection: invalid request.\n".to_owned(),
            Self::Method(method) => format!(
                "Failed to open a WebSocket connection: unsupported HTTP method: {method}.\n"
            ),
            Self::Upgrade(detail) => format!(
                "Failed to open a WebSocket connection: {detail}.\n\nYou cannot access a WebSocket server directly with a browser. You need a WebSocket client.\n"
            ),
            Self::Header(detail) => format!("Failed to open a WebSocket connection: {detail}.\n"),
        }
    }
}

fn header_problem(name: &str, value: Option<&str>) -> String {
    match value {
        None => format!("missing {name} header"),
        Some("") => format!("empty {name} header"),
        Some(value) => format!("invalid {name} header: {value}"),
    }
}

fn single(headers: &HeaderMap, name: &str) -> Result<String, String> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (None, _) => Err(header_problem(name, None)),
        (Some(_), Some(_)) => Err(header_problem(name, Some("multiple values"))),
        (Some(value), None) => Ok(latin1(value.as_bytes())),
    }
}

pub fn handshake_problem(method: &Method, headers: &HeaderMap) -> Option<HandshakeProblem> {
    let has_body = headers.contains_key(header::TRANSFER_ENCODING)
        || headers
            .get_all(header::CONTENT_LENGTH)
            .iter()
            .any(|value| value.as_bytes() != b"0");
    if has_body {
        return Some(HandshakeProblem::Request);
    }
    if method != Method::GET {
        return Some(HandshakeProblem::Method(method.as_str().to_owned()));
    }
    let protocols: Vec<String> = headers
        .get_all(header::UPGRADE)
        .iter()
        .flat_map(|value| {
            latin1(value.as_bytes())
                .split(',')
                .map(|token| token.trim().to_owned())
                .filter(|token| !token.is_empty())
                .collect::<Vec<_>>()
        })
        .collect();
    if !(protocols.len() == 1 && protocols[0].eq_ignore_ascii_case("websocket")) {
        let joined = protocols.join(", ");
        let value = (!joined.is_empty()).then_some(joined.as_str());
        return Some(HandshakeProblem::Upgrade(header_problem("Upgrade", value)));
    }
    let key = match single(headers, "Sec-WebSocket-Key") {
        Ok(key) => key,
        Err(problem) => return Some(HandshakeProblem::Header(problem)),
    };
    match crate::input::decode_base64(key.as_bytes()) {
        Err(cause) => {
            let problem = header_problem("Sec-WebSocket-Key", Some(&key));
            return Some(HandshakeProblem::Header(format!("{problem}; {cause}")));
        }
        Ok(raw) if raw.len() != 16 => {
            return Some(HandshakeProblem::Header(header_problem(
                "Sec-WebSocket-Key",
                Some(&key),
            )));
        }
        Ok(_) => {}
    }
    match single(headers, "Sec-WebSocket-Version") {
        Ok(version) if version == "13" => None,
        Ok(version) => Some(HandshakeProblem::Header(header_problem(
            "Sec-WebSocket-Version",
            Some(&version),
        ))),
        Err(problem) => Some(HandshakeProblem::Header(problem)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_paths_like_python() {
        assert_eq!(unquote("/%6Detrics"), "/metrics");
        assert_eq!(unquote("/v1/databases/0%2F1/x"), "/v1/databases/0/1/x");
        assert_eq!(unquote("/%zz%4"), "/%zz%4");
        assert_eq!(unquote("/%C3%A9%FF"), "/é\u{fffd}");
        assert_eq!(unquote("/%+1"), "/%+1");
    }

    #[test]
    fn keeps_absolute_targets_unroutable() {
        let target = Target::of(&"http://127.0.0.1:8080/metrics?x=1".parse().unwrap());
        assert_eq!(target.path, "http://127.0.0.1:8080/metrics");
        assert_eq!(target.query, "x=1");
        assert_eq!(http_route(&target.path), None);
        let target = Target::of(&"/v1/databases/%201/snapshot".parse().unwrap());
        assert_eq!(target.path, "/v1/databases/ 1/snapshot");
        assert_eq!(http_route(&target.path), Some(SNAPSHOT));
    }

    #[test]
    fn matches_routes_like_starlette() {
        assert_eq!(http_route("/"), Some(ROOT));
        assert_eq!(http_route("/metrics\n"), Some(METRICS));
        assert_eq!(http_route("/v1/databases/0/execute"), Some(EXECUTE));
        assert_eq!(
            http_route("/v1/databases/abc/transactions"),
            Some(TRANSACTIONS)
        );
        assert_eq!(http_route("/v1/databases//snapshot"), None);
        assert_eq!(http_route("/v1/databases/0/1/snapshot"), None);
        assert_eq!(http_route("/v1/databases/0/watch"), None);
        assert_eq!(websocket_route("/v1/databases/0/watch"), Some(WATCH));
        assert_eq!(websocket_route("/v1/databases/0/watch/"), None);
        assert_eq!(http_route("//metrics"), None);
    }

    #[test]
    fn redirects_trailing_slashes() {
        assert_eq!(
            redirect("/metrics//"),
            Some((METRICS, "/metrics".to_owned()))
        );
        assert_eq!(
            redirect("/v1/databases/0/execute/"),
            Some((EXECUTE, "/v1/databases/0/execute".to_owned()))
        );
        assert_eq!(redirect("/"), None);
        assert_eq!(redirect("//"), None);
        assert_eq!(redirect("/nope/"), None);
        assert_eq!(redirect("/metrics"), None);
        let local: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let host = HeaderValue::from_static("127.0.0.1:8080");
        assert_eq!(
            location("http", Some(&host), local, "/a b/é", "x=1&y=%2F"),
            "http://127.0.0.1:8080/a%20b/%C3%A9?x=1&y=%2F"
        );
        assert_eq!(
            location("https", None, "10.0.0.1:443".parse().unwrap(), "/docs", ""),
            "https://10.0.0.1/docs"
        );
        assert_eq!(
            location("http", None, local, "/docs", ""),
            "http://127.0.0.1:8080/docs"
        );
    }

    #[test]
    fn extracts_origin_netloc_like_urlsplit() {
        let cases = [
            ("https://elsewhere.invalid", Some("elsewhere.invalid")),
            ("http://127.0.0.1:8080", Some("127.0.0.1:8080")),
            ("http://127.0.0.1:8080/path?q#f", Some("127.0.0.1:8080")),
            ("HTTP://Host:1", Some("Host:1")),
            ("  http://host", Some("host")),
            ("http://ho\tst", Some("host")),
            ("null", Some("")),
            ("", Some("")),
            ("//host:1", Some("host:1")),
            ("1http://host", Some("")),
            ("http://[::1]:8080", Some("[::1]:8080")),
            ("http://[v1.fe]", Some("[v1.fe]")),
            ("http://[::1", None),
            ("http://::1]", None),
            ("http://[127.0.0.1]", None),
            ("http://[zz]", None),
        ];
        for (origin, expected) in cases {
            assert_eq!(netloc(origin).as_deref(), expected, "{origin}");
        }
    }

    #[test]
    fn compares_origin_with_host() {
        let host = HeaderValue::from_static("127.0.0.1:8080");
        assert!(same_origin(b"http://127.0.0.1:8080", Some(&host)));
        assert!(same_origin(b"https://127.0.0.1:8080", Some(&host)));
        assert!(!same_origin(b"http://127.0.0.1:8081", Some(&host)));
        assert!(!same_origin(b"null", Some(&host)));
        assert!(!same_origin(b"http://127.0.0.1:8080", None));
        assert!(!same_origin(
            b"http://LOCALHOST",
            Some(&HeaderValue::from_static("localhost"))
        ));
    }

    #[test]
    fn derives_server_attributes_from_host() {
        let local: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let address = |host: &'static str, scheme| {
            server_address(Some(&HeaderValue::from_static(host)), scheme, local)
        };
        assert_eq!(
            address("Example.COM:8080", "http"),
            Some(("example.com".into(), 8080))
        );
        assert_eq!(
            address("example.com", "https"),
            Some(("example.com".into(), 443))
        );
        assert_eq!(
            address("example.com:", "ws"),
            Some(("example.com".into(), 80))
        );
        assert_eq!(address("[::1]:81", "http"), Some(("::1".into(), 81)));
        assert_eq!(address("user@host", "http"), None);
        assert_eq!(address("host/path", "http"), None);
        assert_eq!(address("host:port", "http"), None);
        assert_eq!(address("host:70000", "http"), None);
        assert_eq!(address(":80", "http"), None);
        assert_eq!(
            server_address(None, "http", local),
            Some(("127.0.0.1".into(), 9000))
        );
    }

    fn handshake(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(*name, HeaderValue::from_static(value));
        }
        headers
    }

    #[test]
    fn detects_websocket_upgrades_like_uvicorn() {
        assert!(upgrade_requested(&handshake(&[
            ("connection", "keep-alive, Upgrade"),
            ("upgrade", "WebSocket")
        ])));
        assert!(!upgrade_requested(&handshake(&[
            ("connection", "keep-alive"),
            ("upgrade", "websocket")
        ])));
        assert!(!upgrade_requested(&handshake(&[
            ("connection", "upgrade"),
            ("connection", "close"),
            ("upgrade", "websocket")
        ])));
        assert!(!upgrade_requested(&handshake(&[
            ("connection", "upgrade"),
            ("upgrade", "h2c")
        ])));
    }

    #[test]
    fn validates_handshakes_like_websockets() {
        let base = [
            ("connection", "Upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("sec-websocket-version", "13"),
        ];
        assert!(handshake_problem(&Method::GET, &handshake(&base)).is_none());
        let problem = |pairs: &[(&'static str, &'static str)], method: Method| {
            let problem = handshake_problem(&method, &handshake(pairs)).unwrap();
            (problem.status(), problem.body())
        };
        assert_eq!(
            problem(&base, Method::POST),
            (
                405,
                "Failed to open a WebSocket connection: unsupported HTTP method: POST.\n".into()
            )
        );
        assert_eq!(
            problem(&base[..2], Method::GET),
            (
                400,
                "Failed to open a WebSocket connection: missing Sec-WebSocket-Key header.\n".into()
            )
        );
        assert_eq!(
            problem(
                &[base[0], base[1], ("sec-websocket-key", "short"), base[3]],
                Method::GET
            ),
            (
                400,
                "Failed to open a WebSocket connection: invalid Sec-WebSocket-Key header: short; Invalid base64-encoded string: number of data characters (5) cannot be 1 more than a multiple of 4.\n"
                    .into()
            )
        );
        assert_eq!(
            problem(
                &[base[0], base[1], base[2], ("sec-websocket-version", "8")],
                Method::GET
            ),
            (
                400,
                "Failed to open a WebSocket connection: invalid Sec-WebSocket-Version header: 8.\n"
                    .into()
            )
        );
        assert_eq!(
            problem(
                &[base[0], base[1], ("sec-websocket-key", "c2hvcnQ="), base[3]],
                Method::GET
            )
            .1,
            "Failed to open a WebSocket connection: invalid Sec-WebSocket-Key header: c2hvcnQ=.\n"
        );
        assert_eq!(
            problem(
                &[base[0], base[1], ("sec-websocket-key", ""), base[3]],
                Method::GET
            )
            .1,
            "Failed to open a WebSocket connection: empty Sec-WebSocket-Key header.\n"
        );
        assert_eq!(
            problem(
                &[base[0], base[1], base[2], base[3], ("content-length", "2")],
                Method::POST
            ),
            (
                400,
                "Failed to open a WebSocket connection: invalid request.\n".into()
            )
        );
        assert_eq!(
            problem(
                &[base[0], base[1], base[2], base[3], ("content-length", "0")],
                Method::POST
            )
            .0,
            405
        );
        assert_eq!(
            problem(&[base[0], base[1], base[2], base[2], base[3]], Method::GET).1,
            "Failed to open a WebSocket connection: invalid Sec-WebSocket-Key header: multiple values.\n"
        );
        assert_eq!(
            problem(
                &[base[0], base[1], ("upgrade", "websocket"), base[2], base[3]],
                Method::GET
            )
            .0,
            426
        );
    }
}
