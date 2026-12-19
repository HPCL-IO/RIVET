use crate::failure::Failure;
use crate::route;
use axum::http::{HeaderMap, Method, Version};
use opentelemetry::{
    Context, KeyValue, global,
    propagation::{Extractor, TextMapCompositePropagator, TextMapPropagator},
    trace::{Span, SpanKind, Status, Tracer},
};
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::{
    Resource,
    propagation::{BaggagePropagator, TraceContextPropagator},
    trace::SdkTracerProvider,
};
use std::{
    collections::HashMap,
    env,
    net::SocketAddr,
    sync::{
        LazyLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tonic::metadata::MetadataMap;

pub const ENDPOINT_VARIABLES: [&str; 2] = [
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
];

const DEFAULT_METHODS: [&str; 10] = [
    "CONNECT", "DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT", "QUERY", "TRACE",
];
const SENSITIVE_QUERY_PARAMETERS: [&str; 5] = [
    "X-Amz-Signature",
    "X-Amz-Credential",
    "X-Amz-Security-Token",
    "sig",
    "X-Goog-Signature",
];

static ENABLED: AtomicBool = AtomicBool::new(false);

static KNOWN_METHODS: LazyLock<Vec<String>> = LazyLock::new(|| {
    known_methods(&env::var("OTEL_INSTRUMENTATION_HTTP_KNOWN_METHODS").unwrap_or_default())
});

static PROPAGATOR: LazyLock<TextMapCompositePropagator> = LazyLock::new(|| {
    TextMapCompositePropagator::new(vec![
        Box::new(TraceContextPropagator::new()),
        Box::new(BaggagePropagator::new()),
    ])
});

pub fn configured() -> bool {
    ENDPOINT_VARIABLES
        .iter()
        .any(|name| env::var_os(name).is_some_and(|value| !value.is_empty()))
}

pub fn setup() -> Result<Option<SdkTracerProvider>, opentelemetry_otlp::ExporterBuildError> {
    if !configured() {
        return Ok(None);
    }
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .build()?;
    let service = env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "rivet-gateway".to_owned());
    let provider = SdkTracerProvider::builder()
        .with_resource(Resource::builder().with_service_name(service).build())
        .with_batch_exporter(exporter)
        .build();
    global::set_tracer_provider(provider.clone());
    ENABLED.store(true, Ordering::Relaxed);
    Ok(Some(provider))
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

fn known_methods(configured: &str) -> Vec<String> {
    let configured = configured.trim();
    if configured.is_empty() {
        return DEFAULT_METHODS.iter().map(ToString::to_string).collect();
    }
    configured
        .split(',')
        .map(str::trim)
        .filter(|method| !method.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

struct HeaderCarrier(HashMap<String, String>);

impl HeaderCarrier {
    fn new(headers: &HeaderMap) -> Self {
        let mut values = HashMap::new();
        for name in headers.keys() {
            let mut all = headers
                .get_all(name)
                .iter()
                .filter_map(|value| value.to_str().ok());
            let value = if matches!(name.as_str(), "baggage" | "tracestate") {
                all.collect::<Vec<_>>().join(",")
            } else {
                all.next().unwrap_or_default().to_owned()
            };
            values.insert(name.as_str().to_owned(), value);
        }
        Self(values)
    }
}

impl Extractor for HeaderCarrier {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }
}

struct LastMetadata<'a>(&'a MetadataMap);

impl Extractor for LastMetadata<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0
            .get_all(key)
            .iter()
            .next_back()
            .and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .filter_map(|key| match key {
                tonic::metadata::KeyRef::Ascii(name) => Some(name.as_str()),
                tonic::metadata::KeyRef::Binary(_) => None,
            })
            .collect()
    }
}

pub fn http_context(headers: &HeaderMap) -> Context {
    PROPAGATOR.extract(&HeaderCarrier::new(headers))
}

pub fn grpc_context(metadata: &MetadataMap) -> Context {
    PROPAGATOR.extract(&LastMetadata(metadata))
}

pub struct Operation {
    span: global::BoxedSpan,
}

impl Operation {
    pub fn start(name: &'static str, attributes: Vec<KeyValue>, parent: &Context) -> Self {
        let tracer = global::tracer("rivet.gateway");
        let span = tracer
            .span_builder(name)
            .with_attributes(attributes)
            .start_with_context(&tracer, parent);
        Self { span }
    }

    pub fn finish<T>(mut self, outcome: &Result<T, Failure>) {
        if let Err(failure) = outcome {
            self.span
                .set_status(Status::error(failure.span_description()));
        }
        self.span.end();
    }
}

pub struct RequestFacts<'a> {
    pub method: &'a Method,
    pub version: Version,
    pub headers: &'a HeaderMap,
    pub path: &'a str,
    pub query: &'a str,
    pub secure: bool,
    pub websocket: bool,
    pub local: SocketAddr,
}

pub fn query_attribute(query: &str) -> String {
    let plus = |text: &str| route::quote(text, b" ").replace(' ', "+");
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let name = route::unquote(&name.replace('+', " "));
            let value = if SENSITIVE_QUERY_PARAMETERS.contains(&name.as_str()) {
                "REDACTED".to_owned()
            } else {
                route::unquote(&value.replace('+', " "))
            };
            format!("{}={}", plus(&name), plus(&value))
        })
        .collect::<Vec<_>>()
        .join("&")
}

pub struct ServerSpan {
    span: global::BoxedSpan,
    method: String,
    websocket: bool,
}

impl ServerSpan {
    pub fn start(facts: &RequestFacts) -> Option<Self> {
        if !enabled() {
            return None;
        }
        let original = facts.method.as_str();
        let method = if KNOWN_METHODS.iter().any(|known| known == original) {
            original
        } else {
            "_OTHER"
        };
        let span_method = if facts.websocket {
            "WS"
        } else if method == "_OTHER" {
            "HTTP"
        } else {
            method
        };
        let scheme = match (facts.websocket, facts.secure) {
            (true, true) => "wss",
            (true, false) => "ws",
            (false, true) => "https",
            (false, false) => "http",
        };
        let mut attributes = vec![KeyValue::new("url.scheme", scheme)];
        if facts.websocket {
            attributes.push(KeyValue::new("network.protocol.name", "websocket"));
        } else {
            attributes.push(KeyValue::new("http.request.method", method.to_owned()));
            let version = if facts.version == Version::HTTP_10 {
                "1.0"
            } else {
                "1.1"
            };
            attributes.push(KeyValue::new("network.protocol.version", version));
        }
        let host = facts.headers.get(axum::http::header::HOST);
        if let Some((address, port)) = route::server_address(host, scheme, facts.local) {
            attributes.push(KeyValue::new("server.address", address));
            attributes.push(KeyValue::new("server.port", i64::from(port)));
        }
        if !facts.websocket {
            attributes.push(KeyValue::new("url.path", facts.path.to_owned()));
            if !facts.query.is_empty() {
                attributes.push(KeyValue::new("url.query", query_attribute(facts.query)));
            }
            if original != method {
                attributes.push(KeyValue::new(
                    "http.request.method_original",
                    original.to_owned(),
                ));
            }
        }
        let tracer = global::tracer("rivet.gateway");
        let span = tracer
            .span_builder(span_method.to_owned())
            .with_kind(SpanKind::Server)
            .with_attributes(attributes)
            .start_with_context(&tracer, &http_context(facts.headers));
        Some(Self {
            span,
            method: span_method.to_owned(),
            websocket: facts.websocket,
        })
    }

    pub fn finish(mut self, route: Option<&str>, status: Option<u16>) {
        if let Some(route) = route {
            self.span.update_name(format!("{} {route}", self.method));
            self.span
                .set_attribute(KeyValue::new("http.route", route.to_owned()));
        }
        if let Some(status) = status {
            self.span.set_attribute(KeyValue::new(
                "http.response.status_code",
                i64::from(status),
            ));
        }
        let failed = !self.websocket && status.is_none_or(|status| status >= 500);
        if failed {
            let kind = status.map_or_else(
                || "incomplete_response".to_owned(),
                |status| status.to_string(),
            );
            self.span.set_attribute(KeyValue::new("error.type", kind));
            self.span.set_status(Status::error(""));
        }
        self.span.end();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::TraceContextExt;

    #[test]
    fn extracts_w3c_trace_context_from_http_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "traceparent",
            "00-1234567890abcdef1234567890abcdef-abcdef1234567890-01"
                .parse()
                .unwrap(),
        );
        let context = http_context(&headers);
        let span = context.span();
        let remote = span.span_context();
        assert!(remote.is_remote());
        assert_eq!(
            remote.trace_id().to_string(),
            "1234567890abcdef1234567890abcdef"
        );
        assert_eq!(remote.span_id().to_string(), "abcdef1234567890");
        assert!(remote.is_sampled());
    }

    #[test]
    fn extracts_the_last_grpc_metadata_value() {
        let mut metadata = MetadataMap::new();
        metadata.append(
            "traceparent",
            "00-00000000000000000000000000000001-0000000000000001-01"
                .parse()
                .unwrap(),
        );
        metadata.append(
            "traceparent",
            "00-00000000000000000000000000000002-0000000000000002-01"
                .parse()
                .unwrap(),
        );
        let context = grpc_context(&metadata);
        assert_eq!(
            context.span().span_context().trace_id().to_string(),
            "00000000000000000000000000000002"
        );
        assert!(!grpc_context(&MetadataMap::new()).has_active_span());
    }

    #[test]
    fn joins_trace_state_and_baggage_headers() {
        let mut headers = HeaderMap::new();
        headers.append(
            "traceparent",
            "00-1234567890abcdef1234567890abcdef-abcdef1234567890-01"
                .parse()
                .unwrap(),
        );
        headers.append(
            "traceparent",
            "00-00000000000000000000000000000002-0000000000000002-01"
                .parse()
                .unwrap(),
        );
        headers.append("tracestate", "a=1".parse().unwrap());
        headers.append("tracestate", "b=2".parse().unwrap());
        let context = http_context(&headers);
        let span = context.span();
        let remote = span.span_context();
        assert_eq!(
            remote.trace_id().to_string(),
            "1234567890abcdef1234567890abcdef"
        );
        assert_eq!(remote.trace_state().header(), "a=1,b=2");
    }

    #[test]
    fn renders_the_query_attribute_like_python() {
        assert_eq!(query_attribute("pattern=a%2Fb&x"), "pattern=a%2Fb&x=");
        assert_eq!(
            query_attribute("a=b+c&&sig=secret&d=%E2%9C%93"),
            "a=b+c&sig=REDACTED&d=%E2%9C%93"
        );
        assert_eq!(query_attribute("k=~._-*"), "k=~._-%2A");
    }

    #[test]
    fn reads_known_methods_from_the_environment_value() {
        assert_eq!(known_methods("").len(), 10);
        assert_eq!(known_methods(" GET , ,FOO "), ["GET", "FOO"]);
    }
}
