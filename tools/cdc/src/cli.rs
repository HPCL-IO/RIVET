use clap::{ArgAction, CommandFactory, Parser, ValueEnum, error::ErrorKind};
use std::{path::PathBuf, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum SinkKind {
    Webhook,
    Postgres,
    Kafka,
    Nats,
}

impl SinkKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Webhook => "webhook",
            Self::Postgres => "postgres",
            Self::Kafka => "kafka",
            Self::Nats => "nats",
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "rivet-cdc",
    about = "Forward a RIVET revision feed to a webhook, PostgreSQL, Kafka or NATS JetStream.",
    infer_long_args = true,
    args_override_self = true
)]
pub struct Arguments {
    #[arg(value_enum)]
    sink: SinkKind,
    #[arg(long)]
    checkpoint: PathBuf,
    #[arg(long)]
    source: String,
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    #[arg(long, default_value = "6380", value_parser = port_number, allow_negative_numbers = true)]
    port: u16,
    #[arg(long, value_name = "HOST:PORT", value_parser = endpoint, action = ArgAction::Append)]
    alternate: Vec<(String, u16)>,
    #[arg(long, default_value = "0", value_parser = database, allow_negative_numbers = true)]
    db: u8,
    #[arg(long, default_value = "default")]
    user: String,
    #[arg(long, default_value = "*")]
    pattern: String,
    #[arg(long, default_value = "rivet.changes")]
    topic: String,
    #[arg(long, default_value = "256", value_parser = integer_value, allow_negative_numbers = true)]
    batch: i128,
    #[arg(long, default_value = "10", value_parser = float_value, allow_negative_numbers = true)]
    timeout: f64,
    #[arg(long, default_value = "0.25", value_parser = float_value, allow_negative_numbers = true)]
    poll: f64,
    #[arg(long)]
    once: bool,
    #[arg(long)]
    resnapshot: bool,
    #[arg(long)]
    tls: bool,
    #[arg(long)]
    ca: Option<PathBuf>,
    #[arg(long)]
    cert: Option<PathBuf>,
    #[arg(long)]
    key: Option<PathBuf>,
}

pub struct TlsFiles {
    pub ca: Option<PathBuf>,
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
}

pub struct Settings {
    pub sink: SinkKind,
    pub checkpoint: PathBuf,
    pub source: String,
    pub endpoints: Vec<(String, u16)>,
    pub database: u8,
    pub user: String,
    pub pattern: String,
    pub topic: String,
    pub batch: usize,
    pub timeout: Duration,
    pub timeout_seconds: f64,
    pub poll: Duration,
    pub once: bool,
    pub resnapshot: bool,
    pub tls: Option<TlsFiles>,
    pub target: String,
}

pub fn python_integer(text: &str) -> Option<i128> {
    let trimmed = text.trim();
    let (negative, digits) = match trimmed.as_bytes().first() {
        Some(b'-') => (true, &trimmed[1..]),
        Some(b'+') => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
        || !digits.bytes().all(|b| b.is_ascii_digit() || b == b'_')
    {
        return None;
    }
    let magnitude = digits
        .bytes()
        .filter(u8::is_ascii_digit)
        .fold(0i128, |total, digit| {
            total
                .saturating_mul(10)
                .saturating_add(i128::from(digit - b'0'))
        });
    Some(if negative { -magnitude } else { magnitude })
}

pub fn python_float(text: &str) -> Option<f64> {
    let trimmed = text.trim();
    let bytes = trimmed.as_bytes();
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b'_'
            && !(index > 0
                && bytes[index - 1].is_ascii_digit()
                && bytes.get(index + 1).is_some_and(u8::is_ascii_digit))
        {
            return None;
        }
    }
    trimmed.replace('_', "").parse().ok()
}

fn integer_value(text: &str) -> Result<i128, String> {
    python_integer(text).ok_or_else(|| format!("invalid int value: '{text}'"))
}

fn float_value(text: &str) -> Result<f64, String> {
    python_float(text).ok_or_else(|| format!("invalid float value: '{text}'"))
}

fn port_number(text: &str) -> Result<u16, String> {
    let number = integer_value(text)?;
    u16::try_from(number).map_err(|_| format!("port must be 0-65535, not {number}"))
}

fn database(text: &str) -> Result<u8, String> {
    let number = integer_value(text)?;
    u8::try_from(number)
        .ok()
        .filter(|number| *number < 16)
        .ok_or_else(|| {
            format!(
                "invalid choice: {number} (choose from 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)"
            )
        })
}

pub fn endpoint(text: &str) -> Result<(String, u16), String> {
    let invalid = || "expected host:port".to_owned();
    let (host, port) = text.rsplit_once(':').ok_or_else(invalid)?;
    if host.is_empty() || port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let number = port
        .parse::<u32>()
        .ok()
        .and_then(|number| u16::try_from(number).ok())
        .filter(|number| *number > 0)
        .ok_or_else(invalid)?;
    Ok((host.trim_matches(['[', ']']).to_owned(), number))
}

fn usage_error(message: &str) -> ! {
    Arguments::command()
        .error(ErrorKind::ValueValidation, message)
        .exit()
}

impl Arguments {
    pub fn settings(self) -> Settings {
        let valid_batch = (1..=4096).contains(&self.batch);
        let valid_timeout = self.timeout >= 1.0 && self.timeout.is_finite();
        let valid_poll = self.poll > 0.0 && self.poll.is_finite();
        if !valid_batch || !valid_timeout || !valid_poll {
            usage_error(
                "batch must be 1..4096, timeout at least 1 second and poll interval positive",
            );
        }
        let target = match std::env::var("RIVET_CDC_TARGET") {
            Ok(target) if !target.is_empty() => target,
            _ => usage_error(
                "set RIVET_CDC_TARGET to the destination URL or Kafka bootstrap servers",
            ),
        };
        let mut endpoints = vec![(self.host, self.port)];
        for alternate in self.alternate {
            if !endpoints.contains(&alternate) {
                endpoints.push(alternate);
            }
        }
        let tls = self.tls.then_some(TlsFiles {
            ca: self.ca,
            cert: self.cert,
            key: self.key,
        });
        Settings {
            sink: self.sink,
            checkpoint: self.checkpoint,
            source: self.source,
            endpoints,
            database: self.db,
            user: self.user,
            pattern: self.pattern,
            topic: self.topic,
            batch: self.batch as usize,
            timeout: Duration::from_secs_f64(self.timeout),
            timeout_seconds: self.timeout,
            poll: Duration::from_secs_f64(self.poll),
            once: self.once,
            resnapshot: self.resnapshot,
            tls,
            target,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(arguments: &[&str]) -> Result<Arguments, clap::Error> {
        Arguments::try_parse_from(["rivet-cdc"].into_iter().chain(arguments.iter().copied()))
    }

    #[test]
    fn numbers_parse_like_python() {
        assert_eq!(python_integer(" +1_000 "), Some(1000));
        assert_eq!(python_integer("-07"), Some(-7));
        assert_eq!(python_integer("1__0"), None);
        assert_eq!(python_integer("_1"), None);
        assert_eq!(python_integer("0x10"), None);
        assert_eq!(python_float(" 1_0.5 "), Some(10.5));
        assert_eq!(python_float("1e1"), Some(10.0));
        assert!(python_float("nan").unwrap().is_nan());
        assert_eq!(python_float("-Infinity"), Some(f64::NEG_INFINITY));
        assert_eq!(python_float("1_"), None);
    }

    #[test]
    fn endpoints_follow_the_python_validator() {
        assert_eq!(endpoint("[::1]:6380"), Ok(("::1".to_owned(), 6380)));
        assert_eq!(endpoint("host:01"), Ok(("host".to_owned(), 1)));
        assert!(endpoint("host:0").is_err());
        assert!(endpoint("host:65536").is_err());
        assert!(endpoint(":80").is_err());
        assert!(endpoint("host").is_err());
        assert!(endpoint("host:-1").is_err());
    }

    #[test]
    fn options_accept_abbreviations_repetition_and_defaults() {
        let parsed = parse(&[
            "--check",
            "c.sqlite",
            "nats",
            "--source=s",
            "--port",
            "1",
            "--port",
            "2",
            "--alt",
            "a:1",
            "--alternate",
            "b:2",
            "--res",
        ])
        .unwrap();
        assert_eq!(parsed.sink, SinkKind::Nats);
        assert_eq!(parsed.port, 2);
        assert_eq!(parsed.alternate, [("a".to_owned(), 1), ("b".to_owned(), 2)]);
        assert!(parsed.resnapshot);
        assert_eq!(parsed.batch, 256);
        assert_eq!(parsed.timeout, 10.0);
        assert_eq!(parsed.poll, 0.25);
        assert_eq!(parsed.pattern, "*");
        assert_eq!(parsed.topic, "rivet.changes");
        assert_eq!(parsed.user, "default");
        assert!(parse(&["webhook", "--checkpoint", "c"]).is_err());
        assert!(parse(&["ftp", "--checkpoint", "c", "--source", "s"]).is_err());
        assert!(parse(&["kafka", "--checkpoint", "c", "--source", "s", "--db", "16"]).is_err());
        assert_eq!(
            parse(&[
                "kafka",
                "--checkpoint",
                "c",
                "--source",
                "s",
                "--batch",
                "-1"
            ])
            .unwrap()
            .batch,
            -1
        );
    }
}
