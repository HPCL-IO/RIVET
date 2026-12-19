use crate::number::python_int;
use std::ffi::OsString;

pub const PROGRAM: &str = "rivet-memcached";
const USAGE: &str = "usage: rivet-memcached [-h] [--host HOST] [--port PORT]
                       [--database {0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15}]
                       [--max-connections MAX_CONNECTIONS] [--cert CERT]
                       [--key KEY]
";
const HELP: &str = "
Expose a dedicated RIVET database over memcached TCP.

options:
  -h, --help            show this help message and exit
  --host HOST
  --port PORT
  --database {0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15}
  --max-connections MAX_CONNECTIONS
  --cert CERT
  --key KEY
";
const LONG_OPTIONS: [&str; 7] = [
    "--help",
    "--host",
    "--port",
    "--database",
    "--max-connections",
    "--cert",
    "--key",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    pub host: String,
    pub port: i128,
    pub database: u8,
    pub max_connections: i128,
    pub cert: Option<String>,
    pub key: Option<String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 11211,
            database: 15,
            max_connections: 256,
            cert: None,
            key: None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Exit {
    Help(String),
    Usage(String),
}

impl Exit {
    fn usage(message: impl AsRef<str>) -> Self {
        Self::Usage(format!("{USAGE}{PROGRAM}: error: {}\n", message.as_ref()))
    }
}

fn python_repr(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

fn looks_negative(text: &str) -> bool {
    let Some(rest) = text.strip_prefix('-') else {
        return false;
    };
    let (whole, fraction) = rest.split_once('.').unwrap_or((rest, ""));
    let digits = |part: &str| part.chars().all(|c| c.is_ascii_digit());
    if rest.contains('.') {
        !fraction.is_empty() && digits(whole) && digits(fraction)
    } else {
        !whole.is_empty() && digits(whole)
    }
}

fn resolve(word: &str) -> Result<Option<&'static str>, Exit> {
    if word == "-h" {
        return Ok(Some("--help"));
    }
    if !word.starts_with("--") || word == "--" {
        return Ok(None);
    }
    if let Some(exact) = LONG_OPTIONS.iter().find(|name| **name == word) {
        return Ok(Some(exact));
    }
    let matches: Vec<&'static str> = LONG_OPTIONS
        .iter()
        .copied()
        .filter(|name| name.starts_with(word))
        .collect();
    match matches.as_slice() {
        [] => Ok(None),
        [single] => Ok(Some(single)),
        many => Err(Exit::usage(format!(
            "ambiguous option: {word} could match {}",
            many.join(", ")
        ))),
    }
}

fn integer(name: &str, raw: &str) -> Result<i128, Exit> {
    python_int(raw.as_bytes()).ok_or_else(|| {
        Exit::usage(format!(
            "argument {name}: invalid int value: {}",
            python_repr(raw)
        ))
    })
}

pub fn parse(arguments: impl IntoIterator<Item = OsString>) -> Result<Options, Exit> {
    let words: Vec<String> = arguments
        .into_iter()
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    let mut options = Options::default();
    let mut unrecognized = Vec::new();
    let mut index = 0;
    let mut positional_only = false;
    while index < words.len() {
        let word = &words[index];
        index += 1;
        if positional_only {
            unrecognized.push(word.clone());
            continue;
        }
        if word == "--" {
            positional_only = true;
            continue;
        }
        let (flag, inline) = match word.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_string())),
            _ => (word.as_str(), None),
        };
        let Some(name) = resolve(flag)? else {
            unrecognized.push(word.clone());
            continue;
        };
        if name == "--help" {
            if inline.is_some() {
                return Err(Exit::usage(format!(
                    "argument -h/--help: ignored explicit argument {}",
                    python_repr(inline.as_deref().unwrap_or_default())
                )));
            }
            return Err(Exit::Help(format!("{USAGE}{HELP}")));
        }
        let value = match inline {
            Some(value) => value,
            None => match words.get(index) {
                Some(next) if !next.starts_with('-') || looks_negative(next) || next == "-" => {
                    index += 1;
                    next.clone()
                }
                _ => {
                    return Err(Exit::usage(format!(
                        "argument {name}: expected one argument"
                    )));
                }
            },
        };
        match name {
            "--host" => options.host = value,
            "--port" => options.port = integer(name, &value)?,
            "--database" => {
                let database = integer(name, &value)?;
                options.database = u8::try_from(database)
                    .ok()
                    .filter(|database| *database < 16)
                    .ok_or_else(|| {
                        Exit::usage(format!(
                            "argument --database: invalid choice: {database} (choose from 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)"
                        ))
                    })?;
            }
            "--max-connections" => options.max_connections = integer(name, &value)?,
            "--cert" => options.cert = Some(value),
            _ => options.key = Some(value),
        }
    }
    if !unrecognized.is_empty() {
        return Err(Exit::usage(format!(
            "unrecognized arguments: {}",
            unrecognized.join(" ")
        )));
    }
    let has_cert = options.cert.as_deref().is_some_and(|cert| !cert.is_empty());
    let has_key = options.key.as_deref().is_some_and(|key| !key.is_empty());
    if options.max_connections < 1 || has_cert != has_key {
        return Err(Exit::usage(
            "invalid connection limit or TLS certificate/key pair",
        ));
    }
    Ok(options)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(line: &str) -> Result<Options, Exit> {
        parse(line.split_whitespace().map(OsString::from))
    }

    fn error(line: &str) -> String {
        match run(line) {
            Err(Exit::Usage(text)) => text.lines().last().unwrap().to_string(),
            other => panic!("expected a usage error, got {other:?}"),
        }
    }

    #[test]
    fn defaults_match_the_python_gateway() {
        assert_eq!(run("").unwrap(), Options::default());
        let options =
            run("--host 0.0.0.0 --port=1 --database 0 --max-connections 9 --cert c --key k")
                .unwrap();
        assert_eq!(options.host, "0.0.0.0");
        assert_eq!(options.port, 1);
        assert_eq!(options.database, 0);
        assert_eq!(options.max_connections, 9);
        assert_eq!(
            (options.cert.as_deref(), options.key.as_deref()),
            (Some("c"), Some("k"))
        );
    }

    #[test]
    fn prefixes_and_python_integers_are_accepted() {
        let options = run("--ho h --po 1_0 --d +3 --m 2").unwrap();
        assert_eq!(
            (
                options.host.as_str(),
                options.port,
                options.database,
                options.max_connections
            ),
            ("h", 10, 3, 2)
        );
        assert_eq!(run("--port -5").unwrap().port, -5);
        assert_eq!(run("--port 70000").unwrap().port, 70000);
    }

    #[test]
    fn invalid_arguments_report_argparse_errors() {
        assert_eq!(
            error("--port abc"),
            "rivet-memcached: error: argument --port: invalid int value: 'abc'"
        );
        assert_eq!(
            error("--database 16"),
            "rivet-memcached: error: argument --database: invalid choice: 16 (choose from 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)"
        );
        assert_eq!(
            error("--max-connections 0"),
            "rivet-memcached: error: invalid connection limit or TLS certificate/key pair"
        );
        assert_eq!(
            error("--cert x"),
            "rivet-memcached: error: invalid connection limit or TLS certificate/key pair"
        );
        assert_eq!(
            error("--h 1"),
            "rivet-memcached: error: ambiguous option: --h could match --help, --host"
        );
        assert_eq!(
            error("foo --bar"),
            "rivet-memcached: error: unrecognized arguments: foo --bar"
        );
        assert_eq!(
            error("--port"),
            "rivet-memcached: error: argument --port: expected one argument"
        );
        assert_eq!(
            error("--host --port 1"),
            "rivet-memcached: error: argument --host: expected one argument"
        );
        assert!(run("--cert= --key=").is_ok());
    }

    #[test]
    fn help_prints_usage_and_description() {
        match run("--port 1 -h --bogus") {
            Err(Exit::Help(text)) => {
                assert!(text.starts_with("usage: rivet-memcached [-h]"));
                assert!(text.contains("Expose a dedicated RIVET database over memcached TCP."));
            }
            other => panic!("expected help, got {other:?}"),
        }
    }
}
