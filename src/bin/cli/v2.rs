use bytes::Bytes;
use rivet_kv::rvt2::{self, Command, Item, Operation, Request, Value};
use std::{
    env,
    io::{self, Read, Write},
};

#[derive(Default, PartialEq)]
pub(super) struct Options {
    pub database: Option<u16>,
    pub epoch: Option<Bytes>,
    pub expected: Option<u64>,
    pub stdin: bool,
    pub cluster: bool,
}

pub(super) fn decode_epoch(hex: &str) -> io::Result<Bytes> {
    if hex.is_empty()
        || !hex.bytes().all(|v| v.is_ascii_hexdigit())
        || hex.len() > 2 * rvt2::MAX_EPOCH
        || !hex.len().is_multiple_of(2)
    {
        return Err(io::Error::other(
            "expected 1 to 128 epoch bytes in hexadecimal",
        ));
    }
    let bytes = hex
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let digits = std::str::from_utf8(pair).map_err(io::Error::other)?;
            u8::from_str_radix(digits, 16).map_err(io::Error::other)
        })
        .collect::<io::Result<Vec<_>>>()?;
    Ok(bytes.into())
}

enum Output {
    Epoch,
    Value,
    Revision,
    Deleted,
}

pub(super) struct Action {
    request: Request,
    output: Output,
}

fn stdin_bytes() -> io::Result<Bytes> {
    let mut bytes = Vec::new();
    io::stdin()
        .lock()
        .take(rvt2::MAX_FRAME as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > rvt2::MAX_FRAME {
        return Err(io::Error::other("input exceeds the RVT/2 frame limit"));
    }
    Ok(bytes.into())
}

impl Options {
    pub fn action(&self, command: &str, args: &[String]) -> io::Result<Action> {
        if self.expected.is_some() && self.epoch.is_none() {
            return Err(io::Error::other("--if-rev requires --epoch"));
        }
        let name = command.to_ascii_uppercase();
        if self.stdin && !matches!(name.as_str(), "PUT" | "DOT") {
            return Err(io::Error::other("--stdin requires PUT or DOT"));
        }
        let (output, items) = if name == "EPOCH" && args.is_empty() && self.expected.is_none() {
            (Output::Epoch, Vec::new())
        } else {
            let key = args
                .first()
                .ok_or_else(|| io::Error::other("expected a key"))?;
            let (output, op) = match (name.as_str(), &args[1..]) {
                ("GET", []) => (Output::Value, Operation::Get),
                ("REV", []) => (Output::Revision, Operation::Get),
                ("DELETE", []) => (Output::Deleted, Operation::Delete),
                ("PUT", [v]) if !self.stdin => (
                    Output::Value,
                    Operation::Put(Bytes::copy_from_slice(v.as_bytes())),
                ),
                ("PUT", []) if self.stdin => (Output::Value, Operation::Put(stdin_bytes()?)),
                ("ADD", [v]) => (
                    Output::Value,
                    Operation::Add(v.parse().map_err(io::Error::other)?),
                ),
                ("DOT", []) if self.stdin => (Output::Value, Operation::Dot(stdin_bytes()?)),
                ("DOT", values) if !self.stdin && !values.is_empty() => {
                    let mut packed = Vec::with_capacity(values.len() * 4);
                    for value in values {
                        packed.extend_from_slice(
                            &value
                                .parse::<f32>()
                                .map_err(io::Error::other)?
                                .to_le_bytes(),
                        );
                    }
                    (Output::Value, Operation::Dot(packed.into()))
                }
                _ => {
                    return Err(io::Error::other(
                        "unknown RVT/2 command or invalid arguments; see --help",
                    ));
                }
            };
            (
                output,
                vec![Item {
                    key: Bytes::copy_from_slice(key.as_bytes()),
                    expected: self.expected,
                    op,
                }],
            )
        };
        if self.cluster && self.database.unwrap_or(0) != 0 {
            return Err(io::Error::other("--cluster requires database zero"));
        }
        let epoch = self.epoch.clone().unwrap_or_default();
        Ok(Action {
            request: Request {
                id: 2,
                database: self.database.unwrap_or(0),
                command: if self.cluster {
                    Command::ClusterBatch { epoch, items }
                } else {
                    Command::Batch { epoch, items }
                },
            },
            output,
        })
    }
}

pub(super) fn run(mut stream: impl Read + Write, action: Action) -> io::Result<()> {
    stream.write_all(rvt2::MAGIC)?;
    match env::var("RIVET_PASSWORD") {
        Ok(password) => {
            let user = match env::var("RIVET_USER") {
                Ok(user) => user,
                Err(env::VarError::NotPresent) => "default".to_owned(),
                Err(e) => return Err(io::Error::other(e)),
            };
            let auth = Request {
                id: 1,
                database: action.request.database,
                command: Command::Auth {
                    user: user.into(),
                    password: password.into(),
                },
            };
            rvt2::exchange(&mut stream, &auth)?
                .result
                .map_err(io::Error::other)?;
        }
        Err(env::VarError::NotPresent) if env::var_os("RIVET_USER").is_none() => {}
        Err(env::VarError::NotPresent) => {
            return Err(io::Error::other("RIVET_USER requires RIVET_PASSWORD"));
        }
        Err(e) => return Err(io::Error::other(e)),
    }
    let reply = rvt2::exchange(&mut stream, &action.request)?;
    let outcomes = reply.result.map_err(io::Error::other)?;
    let mut out = io::stdout().lock();
    if matches!(action.output, Output::Epoch) {
        for byte in reply.epoch {
            write!(out, "{byte:02x}")?;
        }
        return writeln!(out);
    }
    let result = outcomes
        .into_iter()
        .next()
        .ok_or_else(|| io::Error::other("missing RVT/2 outcome"))?;
    if matches!(action.output, Output::Revision) {
        return writeln!(out, "{}", result.revision);
    }
    match result.value {
        Value::Missing if matches!(action.output, Output::Deleted) => writeln!(out, "0"),
        Value::Missing => writeln!(out, "(nil)"),
        Value::Written => writeln!(out, "OK"),
        Value::Deleted => writeln!(out, "1"),
        Value::Integer(v) => writeln!(out, "{v}"),
        Value::Float(v) => writeln!(out, "{v}"),
        Value::Bytes(v) => {
            out.write_all(&v)?;
            writeln!(out)
        }
    }
}
