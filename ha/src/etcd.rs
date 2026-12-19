use crate::{Error, Result, cli, token_hex};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use clap::Args;
use reqwest::{
    Client, Url,
    header::{AUTHORIZATION, CONTENT_TYPE},
    redirect::Policy,
};
use rustls::{ClientConfig, RootCertStore};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    io::{self, Write},
    path::PathBuf,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

pub const RETENTION: u64 = 4096;
pub const TXN_BYTES: usize = 1_450_000;

#[derive(Args, Clone, Debug)]
pub struct EtcdArgs {
    #[arg(long = "etcd", required = true)]
    pub etcd: Vec<String>,
    #[arg(long)]
    pub group: String,
    #[arg(long, default_value_t = 2.0, allow_negative_numbers = true)]
    pub etcd_timeout: f64,
    #[arg(long)]
    pub etcd_ca: Option<PathBuf>,
    #[arg(long)]
    pub etcd_cert: Option<PathBuf>,
    #[arg(long)]
    pub etcd_key: Option<PathBuf>,
    #[arg(long)]
    pub etcd_token_file: Option<PathBuf>,
}

impl EtcdArgs {
    pub fn timeout(&self) -> Option<Duration> {
        cli::positive_seconds(self.etcd_timeout)
    }

    pub fn valid(&self) -> bool {
        cli::valid_group(&self.group) && self.timeout().is_some()
    }

    pub fn paired(&self) -> bool {
        cli::paired(&self.etcd_cert, &self.etcd_key)
    }
}

pub fn b64(data: &[u8]) -> String {
    STANDARD.encode(data)
}

pub fn raw(value: &str) -> Result<Vec<u8>> {
    STANDARD
        .decode(value)
        .map_err(|_| Error::invalid("Invalid base64-encoded string"))
}

struct PythonAscii;

impl serde_json::ser::Formatter for PythonAscii {
    fn write_string_fragment<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        let mut units = [0u16; 2];
        for ch in fragment.chars() {
            if (' '..='~').contains(&ch) {
                writer.write_all(&[ch as u8])?;
            } else {
                for unit in ch.encode_utf16(&mut units) {
                    write!(writer, "\\u{unit:04x}")?;
                }
            }
        }
        Ok(())
    }
}

pub fn pack(value: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    let mut serializer = serde_json::Serializer::with_formatter(&mut out, PythonAscii);
    value
        .serialize(&mut serializer)
        .expect("JSON values serialize into memory");
    out
}

pub fn upper(prefix: &[u8]) -> Vec<u8> {
    match prefix.iter().rposition(|byte| *byte != 0xff) {
        Some(index) => {
            let mut end = prefix[..=index].to_vec();
            end[index] += 1;
            end
        }
        None => vec![0],
    }
}

pub fn quorum_prefix(group: &str) -> Vec<u8> {
    [b"/rivet/quorum/".as_slice(), group.as_bytes(), b"/"].concat()
}

pub fn kvs(result: &Value) -> &[Value] {
    result
        .get("kvs")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn field_bytes(item: &Value, name: &str) -> Result<Vec<u8>> {
    match item.get(name) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(text)) => raw(text),
        Some(_) => Err(Error::invalid(format!("invalid etcd {name}"))),
    }
}

pub fn key_of(item: &Value) -> Result<Vec<u8>> {
    field_bytes(item, "key")
}

pub fn value_of(item: &Value) -> Result<Vec<u8>> {
    field_bytes(item, "value")
}

pub fn integer(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::String(text) => text.parse().ok(),
        Value::Number(number) => number.as_i64(),
        _ => None,
    }
}

pub fn revision_of(result: &Value) -> Result<i64> {
    integer(result.get("header").and_then(|h| h.get("revision")))
        .ok_or_else(|| Error::invalid("invalid etcd revision"))
}

pub fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(flag)) => *flag,
        Some(Value::Number(number)) => number.as_f64().is_some_and(|n| n != 0.0),
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(map)) => !map.is_empty(),
    }
}

pub fn endpoint(url: &str) -> Result<String> {
    let trimmed = url.trim_end_matches('/');
    let parsed = Url::parse(trimmed).map_err(|_| Error::invalid("invalid etcd endpoint"))?;
    let valid = matches!(parsed.scheme(), "http" | "https")
        && parsed.host_str().is_some_and(|host| !host.is_empty())
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.path() == "/"
        && parsed.query().is_none()
        && parsed.fragment().is_none();
    if !valid {
        return Err(Error::invalid("invalid etcd endpoint"));
    }
    Ok(trimmed.to_owned())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub epoch: String,
    pub seq: u64,
    pub revision: i64,
    pub blob: Vec<u8>,
}

impl Head {
    pub fn decode(blob: Vec<u8>, revision: i64) -> Result<Self> {
        let parsed: Value =
            serde_json::from_slice(&blob).map_err(|_| Error::invalid("invalid quorum head"))?;
        match parsed.as_array().map(Vec::as_slice) {
            Some([Value::String(epoch), seq]) => Ok(Self {
                epoch: epoch.clone(),
                seq: integer(Some(seq))
                    .and_then(|n| u64::try_from(n).ok())
                    .ok_or_else(|| Error::invalid("invalid quorum head"))?,
                revision,
                blob,
            }),
            _ => Err(Error::invalid("invalid quorum head")),
        }
    }
}

pub type Image = (Bytes, Option<Bytes>);

fn tls_config(args: &EtcdArgs, urls: &[String]) -> io::Result<ClientConfig> {
    let identity = args.etcd_cert.as_deref().zip(args.etcd_key.as_deref());
    let secure = urls.iter().any(|url| {
        url.get(..6)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https:"))
    });
    if secure || args.etcd_ca.is_some() || identity.is_some() {
        let config = rivet_wire::tls::client_config(args.etcd_ca.as_deref(), identity)?;
        return Ok(std::sync::Arc::unwrap_or_clone(config));
    }
    Ok(
        ClientConfig::builder_with_provider(rivet_wire::tls::provider())
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth(),
    )
}

pub struct Etcd {
    urls: Vec<String>,
    start: AtomicUsize,
    prefix: Vec<u8>,
    token: Option<String>,
    cluster_id: Mutex<Option<Value>>,
    http: Client,
}

impl Etcd {
    pub fn new(args: &EtcdArgs, prefix: Vec<u8>) -> Result<Self> {
        let urls = args
            .etcd
            .iter()
            .map(|url| endpoint(url))
            .collect::<Result<Vec<_>>>()?;
        if urls.is_empty() {
            return Err(Error::invalid("invalid etcd endpoint"));
        }
        let timeout = args
            .timeout()
            .ok_or_else(|| Error::invalid("invalid etcd timeout"))?;
        let token = match &args.etcd_token_file {
            Some(path) => Some(
                std::fs::read_to_string(path)
                    .map_err(|error| cli::located(path, error))?
                    .trim()
                    .to_owned(),
            ),
            None => None,
        }
        .filter(|token| !token.is_empty());
        let http = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(timeout)
            .tls_backend_preconfigured(tls_config(args, &urls)?)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self {
            urls,
            start: AtomicUsize::new(0),
            prefix,
            token,
            cluster_id: Mutex::new(None),
            http,
        })
    }

    pub fn quorum(args: &EtcdArgs) -> Result<Self> {
        Self::new(args, quorum_prefix(&args.group))
    }

    pub fn prefix(&self) -> &[u8] {
        &self.prefix
    }

    pub fn key(&self, suffix: &[u8]) -> Vec<u8> {
        [self.prefix.as_slice(), suffix].concat()
    }

    pub fn event(&self, seq: u64) -> Vec<u8> {
        self.key(format!("log/{seq:020}").as_bytes())
    }

    pub fn objects(&self) -> Vec<u8> {
        self.key(b"objects/")
    }

    pub fn object(&self, database: u8, key: &[u8]) -> Vec<u8> {
        [self.objects().as_slice(), &[database], key].concat()
    }

    async fn attempt(&self, index: usize, method: &str, data: &[u8]) -> Option<Value> {
        let mut request = self
            .http
            .post(format!("{}/v3/kv/{method}", self.urls[index]))
            .header(CONTENT_TYPE, "application/json")
            .body(data.to_vec());
        if let Some(token) = &self.token {
            request = request.header(AUTHORIZATION, token);
        }
        let response = request.send().await.ok()?;
        if !response.status().is_success() {
            return None;
        }
        let body = response.bytes().await.ok()?;
        serde_json::from_slice(&body).ok()
    }

    pub async fn call(&self, method: &str, args: &Value) -> Result<Value> {
        let data = pack(args);
        if data.len() > TXN_BYTES {
            return Err(Error::invalid("transaction exceeds etcd request budget"));
        }
        let count = self.urls.len();
        let first = self.start.load(Ordering::Relaxed);
        for step in 0..count {
            let index = (first + step) % count;
            let Some(reply) = self.attempt(index, method, &data).await else {
                continue;
            };
            let Some(cluster) = reply.get("header").and_then(|h| h.get("cluster_id")) else {
                continue;
            };
            {
                let mut known = self
                    .cluster_id
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if known.as_ref().is_some_and(|seen| seen != cluster) {
                    return Err(Error::unavailable(
                        "etcd endpoints belong to different clusters",
                    ));
                }
                *known = Some(cluster.clone());
            }
            self.start.store(index, Ordering::Relaxed);
            return Ok(reply);
        }
        Err(Error::unavailable("etcd quorum unavailable"))
    }

    pub async fn entry(&self, key: &[u8]) -> Result<(Option<Vec<u8>>, i64)> {
        let result = self.call("range", &json!({"key": b64(key)})).await?;
        let value = kvs(&result).first().map(value_of).transpose()?;
        Ok((value, revision_of(&result)?))
    }

    pub fn put(key: &[u8], value: &[u8]) -> Value {
        json!({"request_put": {"key": b64(key), "value": b64(value)}})
    }

    pub fn remove(key: &[u8]) -> Value {
        json!({"request_delete_range": {"key": b64(key)}})
    }

    pub fn create_head_request(&self, candidate: &[u8]) -> Value {
        let key = self.key(b"head");
        json!({
            "compare": [{"key": b64(&key), "target": "VERSION", "version": "0"}],
            "success": [Self::put(&key, candidate)],
        })
    }

    pub async fn head(&self) -> Result<Head> {
        let key = self.key(b"head");
        let (mut blob, mut revision) = self.entry(&key).await?;
        if blob.is_none() {
            let candidate = pack(&json!([token_hex(), 0]));
            self.call("txn", &self.create_head_request(&candidate))
                .await?;
            (blob, revision) = self.entry(&key).await?;
        }
        let blob = blob.ok_or_else(|| Error::unavailable("quorum history has no head"))?;
        Head::decode(blob, revision)
    }

    pub fn range_request(start: &[u8], end: &[u8], revision: i64, limit: usize) -> Value {
        json!({
            "key": b64(start),
            "range_end": b64(end),
            "revision": revision.to_string(),
            "limit": limit.to_string(),
            "sort_order": "ASCEND",
            "sort_target": "KEY",
        })
    }

    pub fn scan(&self, start: Vec<u8>, end: Vec<u8>, revision: i64, limit: usize) -> Scan<'_> {
        Scan {
            etcd: self,
            start,
            end,
            revision,
            limit,
            rows: VecDeque::new(),
            done: false,
        }
    }

    pub fn commit_request(
        &self,
        head: &Head,
        database: u8,
        images: &[Image],
        token: &str,
    ) -> (Value, Vec<u8>) {
        let seq = head.seq + 1;
        let head_key = self.key(b"head");
        let rows: Vec<Value> = images
            .iter()
            .map(|(key, image)| json!([b64(key), image.as_deref().map(b64)]))
            .collect();
        let record = pack(&json!([token, database, rows]));
        let mut ops = vec![
            Self::put(&head_key, &pack(&json!([head.epoch, seq]))),
            Self::put(&self.event(seq), &record),
        ];
        for (key, image) in images {
            let path = self.object(database, key);
            ops.push(match image {
                Some(image) => Self::put(&path, image),
                None => Self::remove(&path),
            });
        }
        if seq > RETENTION {
            ops.push(Self::remove(&self.event(seq - RETENTION)));
        }
        let request = json!({
            "compare": [{"key": b64(&head_key), "target": "VALUE", "value": b64(&head.blob)}],
            "success": ops,
            "failure": [{"request_range": {"key": b64(&self.event(seq))}}],
        });
        (request, record)
    }

    pub async fn commit(
        &self,
        head: &Head,
        database: u8,
        images: &[Image],
        token: &str,
    ) -> Result<bool> {
        let (request, record) = self.commit_request(head, database, images, token);
        let result = self.call("txn", &request).await?;
        if result.get("succeeded").and_then(Value::as_bool) == Some(true) {
            return Ok(true);
        }
        let found = result
            .get("responses")
            .and_then(|responses| responses.get(0))
            .and_then(|response| response.get("response_range"))
            .ok_or_else(|| Error::invalid("invalid etcd transaction reply"))?;
        match kvs(found).first() {
            Some(item) => Ok(value_of(item)? == record),
            None => Ok(false),
        }
    }
}

pub struct Scan<'a> {
    etcd: &'a Etcd,
    start: Vec<u8>,
    end: Vec<u8>,
    revision: i64,
    limit: usize,
    rows: VecDeque<(Vec<u8>, Vec<u8>)>,
    done: bool,
}

impl Scan<'_> {
    pub async fn next(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        loop {
            if let Some(row) = self.rows.pop_front() {
                return Ok(Some(row));
            }
            if self.done {
                return Ok(None);
            }
            let request = Etcd::range_request(&self.start, &self.end, self.revision, self.limit);
            let result = self.etcd.call("range", &request).await?;
            for item in kvs(&result) {
                self.rows.push_back((key_of(item)?, value_of(item)?));
            }
            if !truthy(result.get("more")) {
                self.done = true;
            } else if let Some((last, _)) = self.rows.back() {
                self.start = [last.as_slice(), b"\0"].concat();
            } else {
                return Err(Error::unavailable("incomplete etcd range"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    #[command(args_override_self = true)]
    struct Harness {
        #[command(flatten)]
        etcd: EtcdArgs,
    }

    fn parse(argv: &[&str]) -> EtcdArgs {
        Harness::try_parse_from([&["test", "--group", "g"], argv].concat())
            .unwrap()
            .etcd
    }

    fn args(extra: &[&str]) -> EtcdArgs {
        parse(&[&["--etcd", "http://127.0.0.1:2379"], extra].concat())
    }

    fn store() -> Etcd {
        Etcd::quorum(&args(&[])).unwrap()
    }

    #[test]
    fn packs_like_python_json_dumps() {
        assert_eq!(pack(&json!(["abc", 0])), b"[\"abc\",0]");
        assert_eq!(
            pack(&json!({"b": 1, "a": [null, true, "x"]})),
            b"{\"b\":1,\"a\":[null,true,\"x\"]}"
        );
        assert_eq!(
            pack(&json!("\u{e9}\u{1F600}\u{7f}\u{1}\n\"\\/")),
            b"\"\\u00e9\\ud83d\\ude00\\u007f\\u0001\\n\\\"\\\\/\""
        );
        assert_eq!(pack(&json!(-5)), b"-5");
    }

    #[test]
    fn computes_range_ends() {
        assert_eq!(upper(b"a/"), b"a0");
        assert_eq!(upper(b"a\xff"), b"b");
        assert_eq!(upper(b"a\xfe\xff\xff"), b"a\xff");
        assert_eq!(upper(b"\xff\xff"), b"\0");
        assert_eq!(upper(b""), b"\0");
    }

    #[test]
    fn encodes_base64_strictly() {
        assert_eq!(b64(b"\x00\xffkey"), "AP9rZXk=");
        assert_eq!(raw("AP9rZXk=").unwrap(), b"\x00\xffkey");
        assert!(raw("AP9rZXk").is_err());
        assert!(raw("AP9r ZXk=").is_err());
    }

    #[test]
    fn lays_out_quorum_keys() {
        let etcd = store();
        assert_eq!(etcd.prefix(), b"/rivet/quorum/g/");
        assert_eq!(etcd.key(b"head"), b"/rivet/quorum/g/head");
        assert_eq!(etcd.event(7), b"/rivet/quorum/g/log/00000000000000000007");
        assert_eq!(etcd.objects(), b"/rivet/quorum/g/objects/");
        assert_eq!(etcd.object(3, b"k"), b"/rivet/quorum/g/objects/\x03k");
        assert_eq!(
            Etcd::new(&args(&[]), b"/rivet/shards/g/".to_vec())
                .unwrap()
                .event(1),
            b"/rivet/shards/g/log/00000000000000000001"
        );
    }

    #[test]
    fn validates_endpoints() {
        assert_eq!(
            endpoint("http://127.0.0.1:2379/").unwrap(),
            "http://127.0.0.1:2379"
        );
        assert_eq!(
            endpoint("https://etcd-a:2379").unwrap(),
            "https://etcd-a:2379"
        );
        assert_eq!(
            endpoint("http://[::1]:2379//").unwrap(),
            "http://[::1]:2379"
        );
        for bad in [
            "ftp://etcd:2379",
            "http://user@etcd:2379",
            "http://user:pw@etcd:2379",
            "http://etcd:2379/v3",
            "http://etcd:2379?x=1",
            "http://etcd:2379#f",
            "etcd:2379",
            "http://",
        ] {
            assert!(endpoint(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn decodes_heads() {
        let head = Head::decode(b"[\"e\",4]".to_vec(), 9).unwrap();
        assert_eq!((head.epoch.as_str(), head.seq, head.revision), ("e", 4, 9));
        assert!(Head::decode(b"[\"e\"]".to_vec(), 0).is_err());
        assert!(Head::decode(b"[1,2]".to_vec(), 0).is_err());
        assert!(Head::decode(b"{".to_vec(), 0).is_err());
    }

    #[test]
    fn builds_commit_transactions() {
        let etcd = store();
        let head = Head {
            epoch: "ep".into(),
            seq: RETENTION,
            revision: 3,
            blob: b"[\"ep\",4096]".to_vec(),
        };
        let images = vec![
            (Bytes::from_static(b"k"), Some(Bytes::from_static(b"img"))),
            (Bytes::from_static(b"gone"), None),
        ];
        let (request, record) = etcd.commit_request(&head, 2, &images, "tok");
        assert_eq!(
            record,
            b"[\"tok\",2,[[\"aw==\",\"aW1n\"],[\"Z29uZQ==\",null]]]"
        );
        let ops = request["success"].as_array().unwrap();
        assert_eq!(ops.len(), 5);
        assert_eq!(
            ops[0]["request_put"]["value"],
            b64(b"[\"ep\",4097]").as_str()
        );
        assert_eq!(
            ops[1]["request_put"]["key"],
            b64(&etcd.event(4097)).as_str()
        );
        assert_eq!(ops[1]["request_put"]["value"], b64(&record).as_str());
        assert_eq!(
            ops[2]["request_put"]["key"],
            b64(&etcd.object(2, b"k")).as_str()
        );
        assert_eq!(
            ops[3]["request_delete_range"]["key"],
            b64(&etcd.object(2, b"gone")).as_str()
        );
        assert_eq!(
            ops[4]["request_delete_range"]["key"],
            b64(&etcd.event(1)).as_str()
        );
        assert_eq!(request["compare"][0]["target"], "VALUE");
        assert_eq!(request["compare"][0]["value"], b64(&head.blob).as_str());
        assert_eq!(
            request["failure"][0]["request_range"]["key"],
            b64(&etcd.event(4097)).as_str()
        );
        let young = Head { seq: 1, ..head };
        let (request, _) = etcd.commit_request(&young, 0, &images[..1], "t");
        assert_eq!(request["success"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn builds_range_and_head_requests() {
        assert_eq!(
            pack(&Etcd::range_request(b"a", b"b", 12, 16)),
            b"{\"key\":\"YQ==\",\"range_end\":\"Yg==\",\"revision\":\"12\",\"limit\":\"16\",\"sort_order\":\"ASCEND\",\"sort_target\":\"KEY\"}"
        );
        let request = store().create_head_request(b"[\"x\",0]");
        assert_eq!(request["compare"][0]["version"], "0");
        assert_eq!(request["compare"][0]["target"], "VERSION");
    }

    #[test]
    fn reads_gateway_fields() {
        let reply = json!({"header": {"revision": "42"}, "kvs": [{"key": "YQ=="}], "more": true});
        assert_eq!(revision_of(&reply).unwrap(), 42);
        assert_eq!(key_of(&kvs(&reply)[0]).unwrap(), b"a");
        assert_eq!(value_of(&kvs(&reply)[0]).unwrap(), b"");
        assert!(truthy(reply.get("more")));
        assert!(!truthy(reply.get("count")));
        assert!(kvs(&json!({})).is_empty());
        assert_eq!(revision_of(&json!({"header": {"revision": 5}})).unwrap(), 5);
        assert!(revision_of(&json!({})).is_err());
    }

    #[test]
    fn validates_arguments() {
        assert!(args(&[]).valid());
        assert!(!args(&["--etcd-timeout", "0"]).valid());
        assert!(!args(&["--etcd-timeout", "-1"]).valid());
        assert!(!args(&["--etcd-timeout", "NaN"]).valid());
        assert!(!args(&["--group", "bad group"]).valid());
        assert!(!args(&["--etcd-cert", "c.pem"]).paired());
        assert!(args(&["--etcd-cert", "c.pem", "--etcd-key", "k.pem"]).paired());
        assert!(matches!(
            Etcd::quorum(&args(&["--etcd", "http://etcd:2379/x"])),
            Err(Error::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn rejects_oversized_requests_before_sending() {
        let etcd = store();
        let huge = json!({"value": "x".repeat(TXN_BYTES)});
        assert!(matches!(
            etcd.call("txn", &huge).await,
            Err(Error::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn reports_unreachable_quorum() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let etcd = Etcd::quorum(&parse(&[
            "--etcd",
            &format!("http://{address}"),
            "--etcd-timeout",
            "0.5",
        ]))
        .unwrap();
        assert!(
            matches!(etcd.head().await, Err(Error::Unavailable(m)) if m == "etcd quorum unavailable")
        );
    }
}
