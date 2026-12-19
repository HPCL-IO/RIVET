#![cfg_attr(not(unix), allow(dead_code))]

use serde_json::Value;
use std::{
    fmt::Write as _,
    io::{self, BufRead, BufReader, Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs},
    path::Path,
};

pub const READY: u8 = b'R';
pub const DRAIN: u8 = b'D';
pub const CHECKPOINTED: u8 = b'P';
pub const CONFIRM: u8 = b'Y';
pub const RETIRED: u8 = b'A';
pub const BUSY: u8 = b'B';

pub const MESSAGE_LIMIT: usize = 8192;

pub fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub fn read_message<R: Read>(reader: R) -> io::Result<Value> {
    let mut raw = Vec::with_capacity(256);
    BufReader::new(reader.take(MESSAGE_LIMIT as u64 + 1)).read_until(b'\n', &mut raw)?;
    if raw.len() > MESSAGE_LIMIT || !raw.ends_with(b"\n") {
        return Err(invalid("invalid control message"));
    }
    serde_json::from_slice(&raw).map_err(|error| invalid(error.to_string()))
}

pub fn encode_message(value: &Value) -> Vec<u8> {
    let mut text = python_json(value);
    text.push('\n');
    text.into_bytes()
}

pub fn python_json(value: &Value) -> String {
    let mut out = String::new();
    write_python_json(&mut out, value);
    out
}

fn write_python_json(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Number(number) => {
            let _ = write!(out, "{number}");
        }
        Value::String(text) => push_python_string(out, text),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_python_json(out, item);
            }
            out.push(']');
        }
        Value::Object(fields) => {
            out.push('{');
            for (index, (name, item)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                push_python_string(out, name);
                out.push_str(": ");
                write_python_json(out, item);
            }
            out.push('}');
        }
    }
}

fn push_python_string(out: &mut String, value: &str) {
    out.push('"');
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            ' '..='~' => out.push(character),
            _ => {
                let mut units = [0u16; 2];
                for unit in character.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
        }
    }
    out.push('"');
}

pub fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(fields) => !fields.is_empty(),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Request {
    Status,
    Replace(String),
}

impl Request {
    pub fn classify(value: &Value) -> io::Result<Self> {
        let fields = value.as_object();
        if let Some(fields) = fields
            && fields.len() == 1
            && fields.get("action").and_then(Value::as_str) == Some("status")
        {
            return Ok(Self::Status);
        }
        if let Some(fields) = fields
            && fields.get("action").and_then(Value::as_str) == Some("replace")
            && let Some(binary) = fields.get("binary").and_then(Value::as_str)
        {
            return Ok(Self::Replace(binary.to_owned()));
        }
        Err(invalid("unknown control action"))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Drain {
    Retained,
    Retired { checkpointed: bool },
}

pub fn receive_byte<R: Read>(reader: &mut R) -> io::Result<Option<u8>> {
    let mut byte = [0u8; 1];
    loop {
        match reader.read(&mut byte) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(byte[0])),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "timed out"));
            }
            Err(error) => return Err(error),
        }
    }
}

pub fn await_ready<R: Read>(channel: &mut R) -> io::Result<()> {
    match receive_byte(channel)? {
        Some(READY) => Ok(()),
        _ => Err(io::Error::other(
            "candidate exited before listener readiness",
        )),
    }
}

pub fn negotiate_drain<S: Read + Write>(channel: &mut S) -> io::Result<Drain> {
    channel.write_all(&[DRAIN])?;
    let mut answer = receive_byte(channel)?;
    let checkpointed = answer == Some(CHECKPOINTED);
    if checkpointed {
        channel.write_all(&[CONFIRM])?;
        answer = receive_byte(channel)?;
    }
    match answer {
        Some(BUSY) => Ok(Drain::Retained),
        Some(RETIRED) => Ok(Drain::Retired { checkpointed }),
        _ => Err(io::Error::other(
            "old process left without a handoff checkpoint",
        )),
    }
}

pub fn bind_variable(address: SocketAddr) -> String {
    address.to_string()
}

pub fn handoff_environment(
    descriptors: &[i32],
    directory: &Path,
    grace_ms: u64,
    binds: [SocketAddr; 2],
    restore: bool,
) -> Vec<(&'static str, String)> {
    let mut variables = vec![
        (
            "RIVET_HANDOFF_FDS",
            descriptors
                .iter()
                .map(i32::to_string)
                .collect::<Vec<_>>()
                .join(","),
        ),
        ("RIVET_HANDOFF_DIR", directory.display().to_string()),
        ("RIVET_HANDOFF_DRAIN_MS", grace_ms.to_string()),
        ("RIVET_REDIS_BIND", bind_variable(binds[0])),
        ("RIVET_NATIVE_BIND", bind_variable(binds[1])),
    ];
    if restore {
        variables.push(("RIVET_HANDOFF_RESTORE", "1".into()));
    }
    variables
}

pub fn parse_bind(value: &str) -> io::Result<SocketAddr> {
    let malformed = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid listener address {value:?}"),
        )
    };
    let (host, port) = value.rsplit_once(':').ok_or_else(malformed)?;
    let host = host.trim_matches(['[', ']']);
    let port: u16 = port.trim().parse().map_err(|_| malformed())?;
    let ipv6 = host.contains(':');
    if host.is_empty() {
        return Ok(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return if ip.is_ipv6() == ipv6 {
            Ok(SocketAddr::new(ip, port))
        } else {
            Err(malformed())
        };
    }
    (host, port)
        .to_socket_addrs()?
        .find(|address| address.is_ipv6() == ipv6)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "no {} address for {host}",
                    if ipv6 { "IPv6" } else { "IPv4" }
                ),
            )
        })
}

pub fn strip_python_whitespace(bytes: &[u8]) -> &[u8] {
    let space = |byte: &u8| matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | b'\x0b' | b'\x0c');
    let start = bytes.iter().position(|b| !space(b)).unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|b| !space(b))
        .map_or(start, |i| i + 1);
    &bytes[start..end]
}

pub fn sessions_pending(manifest: &[u8]) -> io::Result<bool> {
    let document: Value =
        serde_json::from_slice(manifest).map_err(|error| invalid(error.to_string()))?;
    document
        .as_array()
        .and_then(|items| items.get(1))
        .map(truthy)
        .ok_or_else(|| invalid("invalid handoff session manifest"))
}

pub fn python_command(program: &Path, argument: &str) -> String {
    let quote = |text: &str| format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"));
    format!(
        "[{}, {}]",
        quote(&program.display().to_string()),
        quote(argument)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Cursor;

    struct Scripted {
        incoming: Cursor<Vec<u8>>,
        outgoing: Vec<u8>,
    }

    impl Scripted {
        fn new(incoming: &[u8]) -> Self {
            Self {
                incoming: Cursor::new(incoming.to_vec()),
                outgoing: Vec::new(),
            }
        }
    }

    impl Read for Scripted {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            self.incoming.read(buffer)
        }
    }

    impl Write for Scripted {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.outgoing.write(buffer)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn control_bytes_match_the_server_handoff() {
        assert_eq!(
            [READY, DRAIN, CHECKPOINTED, CONFIRM, RETIRED, BUSY],
            *b"RDPYAB"
        );
    }

    #[test]
    fn drain_with_checkpoint_confirms_and_retires() {
        let mut channel = Scripted::new(b"PA");
        assert_eq!(
            negotiate_drain(&mut channel).unwrap(),
            Drain::Retired { checkpointed: true }
        );
        assert_eq!(channel.outgoing, b"DY");
    }

    #[test]
    fn drain_without_checkpoint_retires_immediately() {
        let mut channel = Scripted::new(b"A");
        assert_eq!(
            negotiate_drain(&mut channel).unwrap(),
            Drain::Retired {
                checkpointed: false
            }
        );
        assert_eq!(channel.outgoing, b"D");
    }

    #[test]
    fn busy_server_retains_sessions() {
        for script in [&b"B"[..], b"PB"] {
            let mut channel = Scripted::new(script);
            assert_eq!(negotiate_drain(&mut channel).unwrap(), Drain::Retained);
        }
    }

    #[test]
    fn vanished_server_fails_the_drain() {
        for script in [&b""[..], b"P", b"X", b"PX"] {
            let mut channel = Scripted::new(script);
            assert_eq!(
                negotiate_drain(&mut channel).unwrap_err().to_string(),
                "old process left without a handoff checkpoint"
            );
        }
    }

    #[test]
    fn readiness_requires_r() {
        assert!(await_ready(&mut Scripted::new(b"R")).is_ok());
        for script in [&b""[..], b"B"] {
            assert_eq!(
                await_ready(&mut Scripted::new(script))
                    .unwrap_err()
                    .to_string(),
                "candidate exited before listener readiness"
            );
        }
    }

    #[test]
    fn control_messages_are_newline_terminated_json() {
        assert_eq!(
            read_message(Cursor::new(b"{\"action\": \"status\"}\nextra")).unwrap(),
            json!({"action": "status"})
        );
        for bad in [&b"{\"action\": \"status\"}"[..], b""] {
            assert_eq!(
                read_message(Cursor::new(bad)).unwrap_err().to_string(),
                "invalid control message"
            );
        }
        let mut long = vec![b' '; MESSAGE_LIMIT];
        long.push(b'\n');
        assert!(read_message(Cursor::new(long)).is_err());
        let mut fits = vec![b' '; MESSAGE_LIMIT - 3];
        fits.extend_from_slice(b"{}\n");
        assert_eq!(read_message(Cursor::new(fits)).unwrap(), json!({}));
        assert!(read_message(Cursor::new(b"{nope}\n")).is_err());
    }

    #[test]
    fn replies_use_python_json_dumps_formatting() {
        assert_eq!(
            encode_message(&json!({"ok": false, "detail": "busy", "pid": 12})),
            b"{\"ok\": false, \"detail\": \"busy\", \"pid\": 12}\n"
        );
        assert_eq!(
            python_json(&json!({"ok": true, "pid": 7, "relay_processes": 0})),
            r#"{"ok": true, "pid": 7, "relay_processes": 0}"#
        );
        assert_eq!(
            python_json(&json!({"detail": "é\u{1}\u{7f}\"/𝄞", "list": [1, null, [], {}]})),
            r#"{"detail": "\u00e9\u0001\u007f\"/\ud834\udd1e", "list": [1, null, [], {}]}"#
        );
        let parsed = read_message(Cursor::new(b"{\"z\":1,\"a\":2}\n")).unwrap();
        assert_eq!(python_json(&parsed), r#"{"z": 1, "a": 2}"#);
    }

    #[test]
    fn requests_follow_the_python_dispatch() {
        assert_eq!(
            Request::classify(&json!({"action": "status"})).unwrap(),
            Request::Status
        );
        assert_eq!(
            Request::classify(&json!({"action": "replace", "binary": "/x", "extra": 1})).unwrap(),
            Request::Replace("/x".into())
        );
        for bad in [
            json!({"action": "status", "extra": true}),
            json!({"action": "replace"}),
            json!({"action": "replace", "binary": 3}),
            json!({"action": "serve"}),
            json!(["status"]),
            json!("status"),
        ] {
            assert_eq!(
                Request::classify(&bad).unwrap_err().to_string(),
                "unknown control action"
            );
        }
    }

    #[test]
    fn child_environment_describes_the_handoff() {
        let binds = [
            "127.0.0.1:6379".parse().unwrap(),
            "[::1]:6380".parse().unwrap(),
        ];
        let restored = handoff_environment(&[3, 4, 7], Path::new("/tmp/h"), 250, binds, true);
        assert_eq!(
            restored,
            [
                ("RIVET_HANDOFF_FDS", "3,4,7".to_string()),
                (
                    "RIVET_HANDOFF_DIR",
                    Path::new("/tmp/h").display().to_string()
                ),
                ("RIVET_HANDOFF_DRAIN_MS", "250".into()),
                ("RIVET_REDIS_BIND", "127.0.0.1:6379".into()),
                ("RIVET_NATIVE_BIND", "[::1]:6380".into()),
                ("RIVET_HANDOFF_RESTORE", "1".into()),
            ]
        );
        let fresh = handoff_environment(&[3, 4, 7], Path::new("/tmp/h"), 250, binds, false);
        assert!(
            fresh
                .iter()
                .all(|(name, _)| *name != "RIVET_HANDOFF_RESTORE")
        );
    }

    #[test]
    fn listener_addresses_follow_python_parsing() {
        assert_eq!(
            parse_bind("127.0.0.1:6379").unwrap(),
            "127.0.0.1:6379".parse().unwrap()
        );
        assert_eq!(
            parse_bind("[::1]:6380").unwrap(),
            "[::1]:6380".parse().unwrap()
        );
        assert_eq!(
            parse_bind("::1:6380").unwrap(),
            "[::1]:6380".parse().unwrap()
        );
        assert_eq!(
            parse_bind(":7000").unwrap(),
            "0.0.0.0:7000".parse().unwrap()
        );
        assert!(parse_bind("localhost:7000").unwrap().is_ipv4());
        assert!(parse_bind("127.0.0.1").is_err());
        assert!(parse_bind("127.0.0.1:99999").is_err());
    }

    #[test]
    fn helpers_match_python_semantics() {
        assert_eq!(strip_python_whitespace(b"\x0b 2\r\n"), b"2");
        assert_eq!(strip_python_whitespace(b" \t "), b"");
        assert!(sessions_pending(b"[12, [1, 2]]").unwrap());
        assert!(!sessions_pending(b"[12, []]").unwrap());
        assert!(sessions_pending(b"{}").is_err());
        assert!(truthy(&json!(1)) && !truthy(&json!(0)) && !truthy(&json!("")));
        assert_eq!(
            python_command(Path::new("/tmp/it's"), "--version"),
            r"['/tmp/it\'s', '--version']"
        );
    }
}
