use crate::event::Event;
use crate::trust::{Identity, Verification, certificates_from_pem, client_config, roots_from};
use anyhow::{Result, anyhow, bail};
use rivet_wire::tls;
use rskafka::BackoffConfig;
use rskafka::chrono::{DateTime, Utc};
use rskafka::client::partition::{Compression, PartitionClient, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use rskafka::record::Record;
use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const OVERRIDDEN: &[&str] = &[
    "bootstrap.servers",
    "metadata.broker.list",
    "enable.idempotence",
    "acks",
    "request.required.acks",
    "message.timeout.ms",
    "delivery.timeout.ms",
];

const APPLIED: &[&str] = &[
    "client.id",
    "security.protocol",
    "sasl.mechanism",
    "sasl.mechanisms",
    "sasl.username",
    "sasl.password",
    "ssl.ca.location",
    "ssl.ca.pem",
    "ssl.certificate.location",
    "ssl.certificate.pem",
    "ssl.key.location",
    "ssl.key.pem",
    "enable.ssl.certificate.verification",
    "ssl.endpoint.identification.algorithm",
    "compression.type",
    "compression.codec",
    "partitioner",
];

const TUNING: &[&str] = &[
    "linger.ms",
    "queue.buffering.max.ms",
    "queue.buffering.max.messages",
    "queue.buffering.max.kbytes",
    "batch.num.messages",
    "batch.size",
    "compression.level",
    "message.send.max.retries",
    "retries",
    "retry.backoff.ms",
    "retry.backoff.max.ms",
    "reconnect.backoff.ms",
    "reconnect.backoff.max.ms",
    "request.timeout.ms",
    "socket.timeout.ms",
    "socket.keepalive.enable",
    "socket.nagle.disable",
    "socket.send.buffer.bytes",
    "socket.receive.buffer.bytes",
    "socket.connection.setup.timeout.ms",
    "connections.max.idle.ms",
    "metadata.max.age.ms",
    "topic.metadata.refresh.interval.ms",
    "topic.metadata.refresh.fast.interval.ms",
    "topic.metadata.propagation.max.ms",
    "max.in.flight",
    "max.in.flight.requests.per.connection",
    "message.max.bytes",
    "message.copy.max.bytes",
    "receive.message.max.bytes",
    "statistics.interval.ms",
    "api.version.request",
    "api.version.request.timeout.ms",
    "api.version.fallback.ms",
    "broker.version.fallback",
    "broker.address.family",
    "broker.address.ttl",
    "client.dns.lookup",
    "client.rack",
    "allow.auto.create.topics",
    "sticky.partitioning.linger.ms",
    "debug",
    "log_level",
    "log.connection.close",
    "log.queue",
    "log.thread.name",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Partitioner {
    Consistent { random_empty: bool },
    Murmur2 { random_empty: bool },
    Fnv1a { random_empty: bool },
}

impl Partitioner {
    fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "consistent" => Self::Consistent {
                random_empty: false,
            },
            "consistent_random" => Self::Consistent { random_empty: true },
            "murmur2" => Self::Murmur2 {
                random_empty: false,
            },
            "murmur2_random" => Self::Murmur2 { random_empty: true },
            "fnv1a" => Self::Fnv1a {
                random_empty: false,
            },
            "fnv1a_random" => Self::Fnv1a { random_empty: true },
            other => bail!("unsupported Kafka partitioner {other:?}"),
        })
    }

    pub fn partition(self, key: &[u8], count: u32) -> u32 {
        let random_empty = match self {
            Self::Consistent { random_empty }
            | Self::Murmur2 { random_empty }
            | Self::Fnv1a { random_empty } => random_empty,
        };
        if key.is_empty() && random_empty {
            let random = std::collections::hash_map::RandomState::new().hash_one(());
            return (random % u64::from(count)) as u32;
        }
        match self {
            Self::Consistent { .. } => crc32fast::hash(key) % count,
            Self::Murmur2 { .. } => (murmur2(key) & 0x7fff_ffff) % count,
            Self::Fnv1a { .. } => fnv1a(key) % count,
        }
    }
}

pub fn murmur2(data: &[u8]) -> u32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    let mut hash = SEED ^ data.len() as u32;
    let mut chunks = data.chunks_exact(4);
    for chunk in &mut chunks {
        let mut k = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        k = k.wrapping_mul(M);
        k ^= k >> 24;
        k = k.wrapping_mul(M);
        hash = hash.wrapping_mul(M);
        hash ^= k;
    }
    let tail = chunks.remainder();
    if !tail.is_empty() {
        for (index, byte) in tail.iter().enumerate().rev() {
            hash ^= u32::from(*byte) << (8 * index);
        }
        hash = hash.wrapping_mul(M);
    }
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(M);
    hash ^= hash >> 15;
    hash
}

pub fn fnv1a(data: &[u8]) -> u32 {
    let mut hash: i32 = 0x811c_9dc5_u32 as i32;
    for byte in data {
        hash ^= i32::from(*byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash.wrapping_abs() as u32
}

pub struct KafkaSettings {
    brokers: Vec<String>,
    client_id: String,
    tls: Option<Arc<rustls::ClientConfig>>,
    sasl: Option<SaslConfig>,
    compression: Compression,
    partitioner: Partitioner,
}

fn properties(text: &str) -> Result<HashMap<String, String>> {
    let parsed: serde_json::Value = serde_json::from_str(text)
        .map_err(|error| anyhow!("RIVET_CDC_KAFKA_CONFIG is not valid JSON: {error}"))?;
    let serde_json::Value::Object(object) = parsed else {
        bail!("RIVET_CDC_KAFKA_CONFIG must be a JSON object");
    };
    let mut result = HashMap::new();
    for (key, value) in object {
        let text = match value {
            serde_json::Value::String(text) => text,
            serde_json::Value::Bool(flag) => flag.to_string(),
            serde_json::Value::Number(number) => number.to_string(),
            other => bail!("invalid value {other} for Kafka setting {key}"),
        };
        result.insert(key, text);
    }
    Ok(result)
}

fn flag(value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "t" | "1" => Ok(true),
        "false" | "f" | "0" => Ok(false),
        other => bail!("invalid boolean {other:?}"),
    }
}

fn broker(address: &str) -> String {
    let address = address.trim();
    let address = address.split_once("://").map_or(address, |(_, rest)| rest);
    let has_port = match address.rsplit_once(':') {
        Some((host, port)) => {
            !port.is_empty()
                && port.bytes().all(|b| b.is_ascii_digit())
                && (!host.contains(':') || host.ends_with(']'))
        }
        None => false,
    };
    if has_port {
        address.to_owned()
    } else {
        format!("{address}:9092")
    }
}

impl KafkaSettings {
    pub fn from_environment(target: &str) -> Result<Self> {
        let text = match std::env::var("RIVET_CDC_KAFKA_CONFIG") {
            Ok(text) => text,
            Err(std::env::VarError::NotPresent) => "{}".to_owned(),
            Err(error) => bail!("RIVET_CDC_KAFKA_CONFIG: {error}"),
        };
        Self::new(target, &properties(&text)?)
    }

    fn new(target: &str, settings: &HashMap<String, String>) -> Result<Self> {
        for key in settings.keys() {
            let key = key.as_str();
            if !OVERRIDDEN.contains(&key) && !APPLIED.contains(&key) && !TUNING.contains(&key) {
                bail!("unsupported Kafka setting {key:?}");
            }
        }
        let get = |key: &str| settings.get(key).map(String::as_str);
        let protocol = get("security.protocol")
            .unwrap_or("plaintext")
            .to_ascii_lowercase();
        let (secure, authenticated) = match protocol.as_str() {
            "plaintext" => (false, false),
            "ssl" => (true, false),
            "sasl_plaintext" => (false, true),
            "sasl_ssl" => (true, true),
            other => bail!("invalid security.protocol {other:?}"),
        };
        let tls = if secure {
            Some(Arc::new(Self::tls(&get)?))
        } else {
            None
        };
        let sasl = if authenticated {
            let mechanism = get("sasl.mechanisms")
                .or(get("sasl.mechanism"))
                .unwrap_or("GSSAPI")
                .to_ascii_uppercase();
            let credentials = Credentials::new(
                get("sasl.username").unwrap_or_default().to_owned(),
                get("sasl.password").unwrap_or_default().to_owned(),
            );
            Some(match mechanism.as_str() {
                "PLAIN" => SaslConfig::Plain(credentials),
                "SCRAM-SHA-256" => SaslConfig::ScramSha256(credentials),
                "SCRAM-SHA-512" => SaslConfig::ScramSha512(credentials),
                other => bail!("unsupported SASL mechanism {other:?}"),
            })
        } else {
            None
        };
        let compression = match get("compression.type")
            .or(get("compression.codec"))
            .unwrap_or("none")
        {
            "none" | "inherit" => Compression::NoCompression,
            "gzip" => Compression::Gzip,
            "snappy" => Compression::Snappy,
            "lz4" => Compression::Lz4,
            "zstd" => Compression::Zstd,
            other => bail!("unsupported Kafka compression {other:?}"),
        };
        let partitioner = Partitioner::parse(get("partitioner").unwrap_or("consistent_random"))?;
        Ok(Self {
            brokers: target
                .split(',')
                .filter(|address| !address.trim().is_empty())
                .map(broker)
                .collect(),
            client_id: get("client.id").unwrap_or("rdkafka").to_owned(),
            tls,
            sasl,
            compression,
            partitioner,
        })
    }

    fn tls<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<rustls::ClientConfig> {
        let verify = get("enable.ssl.certificate.verification")
            .map(flag)
            .transpose()?
            .unwrap_or(true);
        let roots = match (get("ssl.ca.pem"), get("ssl.ca.location")) {
            (Some(pem), _) => roots_from(certificates_from_pem(pem)?)?,
            (None, Some(location)) if location != "probe" => tls::roots(Some(Path::new(location)))?,
            _ => tls::roots(None)?,
        };
        let check_name = match get("ssl.endpoint.identification.algorithm").unwrap_or("https") {
            "https" => true,
            "none" => false,
            other => bail!("invalid ssl.endpoint.identification.algorithm {other:?}"),
        };
        let verification = match (verify, check_name) {
            (false, _) => Verification::Disabled,
            (true, true) => Verification::Full(roots),
            (true, false) => Verification::ChainOnly(roots),
        };
        let identity = match (
            get("ssl.certificate.pem"),
            get("ssl.key.pem"),
            get("ssl.certificate.location"),
            get("ssl.key.location"),
        ) {
            (Some(certificate), Some(key), _, _) => Some(Identity::from_pem(certificate, key)?),
            (None, None, Some(certificate), Some(key)) => Some(Identity::from_files(
                Path::new(certificate),
                Path::new(key),
            )?),
            (None, None, None, None) => None,
            _ => bail!("a Kafka client certificate requires both a certificate and a key"),
        };
        client_config(verification, identity, &[])
    }
}

fn now() -> DateTime<Utc> {
    let since_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since_epoch.as_millis())
        .ok()
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_default()
}

pub struct Kafka {
    settings: KafkaSettings,
    topic: String,
    key: Vec<u8>,
    timeout: Duration,
    producer: Option<(Client, PartitionClient)>,
}

impl Kafka {
    pub fn new(settings: KafkaSettings, topic: &str, source: &str, timeout: Duration) -> Self {
        Self {
            settings,
            topic: topic.to_owned(),
            key: source.as_bytes().to_vec(),
            timeout,
            producer: None,
        }
    }

    async fn connect(&self) -> Result<(Client, PartitionClient)> {
        let backoff = BackoffConfig {
            init_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
            base: 2.0,
            deadline: Some(self.timeout),
        };
        let mut builder = ClientBuilder::new(self.settings.brokers.clone())
            .client_id(self.settings.client_id.as_str())
            .backoff_config(backoff);
        if let Some(tls) = &self.settings.tls {
            builder = builder.tls_config(tls.clone());
        }
        if let Some(sasl) = &self.settings.sasl {
            builder = builder.sasl_config(sasl.clone());
        }
        let client = builder.build().await?;
        let probe = client
            .partition_client(self.topic.as_str(), 0, UnknownTopicHandling::Retry)
            .await?;
        let count = client
            .list_topics()
            .await?
            .into_iter()
            .find(|topic| topic.name == self.topic)
            .map(|topic| topic.partitions.len())
            .filter(|count| *count > 0)
            .ok_or_else(|| anyhow!("unknown topic {:?}", self.topic))?;
        let partition = self
            .settings
            .partitioner
            .partition(&self.key, u32::try_from(count)?);
        let partition_client = if partition == 0 {
            probe
        } else {
            client
                .partition_client(
                    self.topic.as_str(),
                    i32::try_from(partition)?,
                    UnknownTopicHandling::Retry,
                )
                .await?
        };
        Ok((client, partition_client))
    }

    async fn produce(&mut self, event: &Event) -> Result<()> {
        if self.producer.is_none() {
            self.producer = Some(self.connect().await?);
        }
        let Some((_, partition)) = &self.producer else {
            bail!("Kafka producer is not connected");
        };
        let record = Record {
            key: Some(self.key.clone()),
            value: Some(event.body.as_bytes().to_vec()),
            headers: BTreeMap::new(),
            timestamp: now(),
        };
        partition
            .produce(vec![record], self.settings.compression)
            .await?;
        Ok(())
    }

    pub async fn deliver(&mut self, event: &Event) -> Result<()> {
        let outcome = match tokio::time::timeout(self.timeout, self.produce(event)).await {
            Ok(outcome) => outcome,
            Err(_) => Err(anyhow!("Local: Message timed out")),
        };
        outcome.map_err(|error| anyhow!("Kafka delivery unconfirmed: [{error}]"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn murmur2_matches_kafka_reference_values() {
        let cases: [(&[u8], i32); 6] = [
            (b"21", -973_932_308),
            (b"foobar", -790_332_482),
            (b"a-little-bit-long-string", -985_981_536),
            (b"a-little-bit-longer-string", -1_486_304_829),
            (
                b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58_897_971,
            ),
            (b"abc", 479_470_107),
        ];
        for (data, expected) in cases {
            assert_eq!(murmur2(data) as i32, expected, "{data:?}");
        }
    }

    #[test]
    fn consistent_partitioner_uses_crc32() {
        assert_eq!(crc32fast::hash(b"123456789"), 0xcbf4_3926);
        let partitioner = Partitioner::parse("consistent_random").unwrap();
        assert_eq!(partitioner.partition(b"123456789", 7), 0xcbf4_3926 % 7);
        assert_eq!(partitioner.partition(b"test", 1), 0);
    }

    #[test]
    fn settings_follow_librdkafka_names() {
        let mut settings = HashMap::new();
        settings.insert("acks".to_owned(), "1".to_owned());
        settings.insert("linger.ms".to_owned(), "5".to_owned());
        settings.insert("security.protocol".to_owned(), "SASL_PLAINTEXT".to_owned());
        settings.insert("sasl.mechanisms".to_owned(), "SCRAM-SHA-512".to_owned());
        settings.insert("compression.type".to_owned(), "zstd".to_owned());
        let parsed = KafkaSettings::new("PLAINTEXT://a:9093, b", &settings).unwrap();
        assert_eq!(parsed.brokers, ["a:9093", "b:9092"]);
        assert_eq!(parsed.client_id, "rdkafka");
        assert!(matches!(parsed.sasl, Some(SaslConfig::ScramSha512(_))));
        assert_eq!(parsed.compression, Compression::Zstd);
        settings.insert("sasl.kerberos.keytab".to_owned(), "x".to_owned());
        assert!(KafkaSettings::new("a", &settings).is_err());
        settings.remove("sasl.kerberos.keytab");
        settings.insert("sasl.mechanisms".to_owned(), "GSSAPI".to_owned());
        assert!(KafkaSettings::new("a", &settings).is_err());
        assert!(properties("[]").is_err());
        assert_eq!(
            properties(r#"{"linger.ms": 5, "socket.keepalive.enable": true}"#).unwrap()["socket.keepalive.enable"],
            "true"
        );
    }
}
