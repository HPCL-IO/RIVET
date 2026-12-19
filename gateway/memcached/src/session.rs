use crate::{
    binary::{self, HEADER_SIZE, Header, Kind, Request, UNKNOWN_COMMAND, UNSUPPORTED_TYPE},
    meta::{self, Flags},
    server::Shared,
    store::{CAS_MISMATCH, CAS_MISSING, Cache, Fault, Item, Mutation, Op, strip_padding},
    text::{self, Command, MAX_LINE},
    wire::Wire,
};
use rivet_wire::rvt1::Error;
use std::sync::Arc;

pub const VERSION: &[u8] = b"1.6.0-rivet";
const END: &[u8] = b"\r\n";
const BAD_FORMAT: &[u8] = b"CLIENT_ERROR bad command line format\r\n";
pub const UPSTREAM_FAILED: &[u8] = b"SERVER_ERROR upstream request failed\r\n";

pub enum Halt {
    Quietly,
    UpstreamFailed,
}

impl From<std::io::Error> for Halt {
    fn from(_: std::io::Error) -> Self {
        Self::Quietly
    }
}

pub struct Session {
    wire: Wire,
    cache: Cache,
    shared: Arc<Shared>,
}

impl Session {
    pub fn new(wire: Wire, cache: Cache, shared: Arc<Shared>) -> Self {
        Self {
            wire,
            cache,
            shared,
        }
    }

    pub async fn run(mut self) {
        let outcome = self.serve().await;
        if let Err(Halt::UpstreamFailed) = outcome
            && self.wire.write(UPSTREAM_FAILED).await.is_err()
        {
            return;
        }
        self.wire.close().await;
    }

    async fn serve(&mut self) -> Result<(), Halt> {
        while let Some(first) = self.wire.read_byte().await? {
            let proceed = if first == binary::REQUEST_MAGIC {
                self.binary(first).await?
            } else {
                self.text(first).await?
            };
            if !proceed {
                break;
            }
        }
        Ok(())
    }

    async fn text(&mut self, first: u8) -> Result<bool, Halt> {
        let mut line = vec![first];
        line.extend(self.wire.read_line(MAX_LINE).await?);
        if line.len() > MAX_LINE || !line.ends_with(END) {
            self.wire.write(BAD_FORMAT).await?;
            return Ok(false);
        }
        let Some(parsed) = text::parse_line(&line[..line.len() - 2]) else {
            self.wire.write(b"ERROR\r\n").await?;
            return Ok(true);
        };
        let op = parsed.op;
        let outcome = match self.cache.advance_flush().await {
            Ok(()) => self.text_command(op, &parsed.fields).await,
            Err(fault) => Err(fault),
        };
        let response = match outcome {
            Ok(response) => response,
            Err(Fault::Invalid) => {
                self.wire.write(BAD_FORMAT).await?;
                return Ok(text::keeps_connection_after_invalid(op));
            }
            Err(Fault::Cache(error)) => Some(text_error(op, error.status, error.message)),
            Err(Fault::Upstream(error)) => return Err(upstream_halt(&error)),
            Err(Fault::Malformed | Fault::Disconnected) => return Err(Halt::Quietly),
        };
        if !parsed.quiet
            && let Some(response) = response
        {
            self.wire.write(&[&response[..], END].concat()).await?;
        }
        Ok(op != b"quit")
    }

    async fn text_command(
        &mut self,
        op: &[u8],
        fields: &[&[u8]],
    ) -> Result<Option<Vec<u8>>, Fault> {
        Ok(match text::parse(op, fields)? {
            Command::MetaNoop => Some(b"MN".to_vec()),
            Command::Meta {
                op,
                key,
                length,
                words,
            } => {
                let data = match length {
                    Some(length) => self.read_block(length).await?,
                    None => Vec::new(),
                };
                let flags = Flags::parse(op, words)?;
                if !flags.has(b'b') {
                    text::key_name(key, false)?;
                }
                meta::execute(&mut self.cache, op, key, &flags, &data).await?
            }
            Command::Store {
                op,
                key,
                flags,
                seconds,
                length,
                cas,
            } => {
                let data = self.read_block(length).await?;
                self.shared.count("cmd_set");
                if op == Op::Cas && cas == 0 {
                    let found = self.cache.get(key).await?.is_some();
                    return Err(if found { CAS_MISMATCH } else { CAS_MISSING }.into());
                }
                let mutation = Mutation {
                    value: &data,
                    flags,
                    seconds,
                    cas,
                    ..Mutation::new(op)
                };
                self.cache.mutate(key, &mutation).await?;
                Some(b"STORED".to_vec())
            }
            Command::Retrieve {
                with_cas,
                touch,
                keys,
            } => {
                self.shared.count("cmd_get");
                for key in keys {
                    if let Some(item) = self.fetch(key, touch).await? {
                        let mut head = b"VALUE ".to_vec();
                        head.extend_from_slice(key);
                        head.extend_from_slice(
                            format!(" {} {}", item.flags, item.value.len()).as_bytes(),
                        );
                        if with_cas {
                            head.extend_from_slice(format!(" {}", item.cas).as_bytes());
                        }
                        head.extend_from_slice(END);
                        head.extend_from_slice(&item.value);
                        head.extend_from_slice(END);
                        self.wire.write(&head).await?;
                    }
                }
                Some(b"END".to_vec())
            }
            Command::Touch { key, seconds } => {
                let mutation = Mutation {
                    seconds,
                    ..Mutation::new(Op::Touch)
                };
                self.cache.mutate(key, &mutation).await?;
                Some(b"TOUCHED".to_vec())
            }
            Command::Arithmetic { op, key, delta } => {
                let mutation = Mutation {
                    delta,
                    ..Mutation::new(op)
                };
                let item = self.cache.mutate(key, &mutation).await?;
                Some(item.map_or_else(Vec::new, |item| strip_padding(&item.value).to_vec()))
            }
            Command::Delete { key } => {
                self.cache.mutate(key, &Mutation::new(Op::Delete)).await?;
                Some(b"DELETED".to_vec())
            }
            Command::FlushAll { delay } => {
                self.cache.flush(delay).await?;
                Some(b"OK".to_vec())
            }
            Command::Stats => {
                for (name, value) in self.shared.stats() {
                    let row = [b"STAT ", &name[..], b" ", &value, END].concat();
                    self.wire.write(&row).await?;
                }
                Some(b"END".to_vec())
            }
            Command::Version => Some([b"VERSION ", VERSION].concat()),
            Command::Quit => None,
            Command::Unknown => Some(b"ERROR".to_vec()),
        })
    }

    async fn read_block(&mut self, length: usize) -> Result<Vec<u8>, Fault> {
        let data = self.wire.read_exact(length).await?;
        if self.wire.read_exact(2).await? != END {
            return Err(Fault::Invalid);
        }
        Ok(data)
    }

    async fn fetch(&mut self, key: &[u8], touch: Option<i64>) -> Result<Option<Item>, Fault> {
        let found = match touch {
            Some(seconds) => {
                let mutation = Mutation {
                    seconds,
                    ..Mutation::new(Op::Touch)
                };
                self.cache.mutate(key, &mutation).await
            }
            None => self.cache.get(key).await,
        };
        let item = match found {
            Err(Fault::Cache(error)) if error.status == 1 => None,
            other => other?,
        };
        self.shared.count(if item.is_some() {
            "get_hits"
        } else {
            "get_misses"
        });
        Ok(item)
    }

    async fn binary(&mut self, first: u8) -> Result<bool, Halt> {
        let mut raw = [0; HEADER_SIZE];
        raw[0] = first;
        raw[1..].copy_from_slice(&self.wire.read_exact(HEADER_SIZE - 1).await?);
        let header = Header::decode(&raw);
        if !header.frame_is_valid() {
            self.send(header, 4, b"", b"", b"invalid frame size", 0)
                .await?;
            return Ok(false);
        }
        let body = self.wire.read_exact(header.body_length as usize).await?;
        let extras = usize::from(header.extras_length);
        let keys = usize::from(header.key_length);
        let (extra, rest) = body.split_at(extras);
        let (key, value) = rest.split_at(keys);
        let decoded = binary::opcode(header.opcode);
        let quit = matches!(decoded, Some((Kind::Quit, _)));
        let appending = matches!(decoded, Some((Kind::Mutation(Op::Append | Op::Prepend), _)));
        match self
            .binary_command(header, decoded, extra, key, value)
            .await
        {
            Ok(()) => {}
            Err(Fault::Invalid | Fault::Malformed) => {
                self.send(header, 4, b"", b"", b"invalid arguments", 0)
                    .await?;
            }
            Err(Fault::Cache(error)) => {
                let status = if error.status == 1 && appending {
                    5
                } else {
                    error.status
                };
                self.send(header, status, b"", b"", error.message.as_bytes(), 0)
                    .await?;
            }
            Err(Fault::Upstream(error)) if !error.is_io() => {
                self.send(header, 0x84, b"", b"", b"upstream request failed", 0)
                    .await?;
                return Ok(false);
            }
            Err(Fault::Upstream(_) | Fault::Disconnected) => return Err(Halt::Quietly),
        }
        Ok(!quit)
    }

    async fn binary_command(
        &mut self,
        header: Header,
        decoded: Option<(Kind, bool)>,
        extra: &[u8],
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Fault> {
        let Some((kind, quiet)) = decoded else {
            return Err(UNKNOWN_COMMAND.into());
        };
        if header.data_type != 0 {
            return Err(UNSUPPORTED_TYPE.into());
        }
        self.cache.advance_flush().await?;
        match binary::parse(kind, extra, key, value)? {
            Request::Get { key, touch, keyed } => {
                self.shared.count("cmd_get");
                let touch = touch.map(i64::from);
                match self.fetch(key, touch).await? {
                    Some(item) => {
                        let shown = if keyed { key } else { b"" };
                        self.send(
                            header,
                            0,
                            shown,
                            &item.flags.to_be_bytes(),
                            &item.value,
                            item.cas,
                        )
                        .await?;
                    }
                    None if !quiet => {
                        self.send(header, 1, b"", b"", b"item missing", 0).await?;
                    }
                    None => {}
                }
            }
            Request::Mutation {
                op,
                key,
                value,
                flags,
                seconds,
                delta,
                initial,
            } => {
                if op.is_store() {
                    self.shared.count("cmd_set");
                }
                let mutation = Mutation {
                    op,
                    value,
                    flags,
                    seconds: i64::from(seconds),
                    cas: header.cas,
                    delta,
                    initial,
                };
                let item = self.cache.mutate(key, &mutation).await?;
                if !quiet {
                    let counted = match (&item, op) {
                        (Some(item), Op::Incr | Op::Decr) => {
                            counter_value(item).to_be_bytes().to_vec()
                        }
                        _ => Vec::new(),
                    };
                    let cas = item.as_ref().map_or(0, |item| item.cas);
                    self.send(header, 0, b"", b"", &counted, cas).await?;
                }
            }
            Request::FlushAll { delay } => {
                self.cache.flush(u64::from(delay)).await?;
                if !quiet {
                    self.send(header, 0, b"", b"", b"", 0).await?;
                }
            }
            Request::Stats => {
                for (name, value) in self.shared.stats() {
                    self.send(header, 0, &name, b"", &value, 0).await?;
                }
                self.send(header, 0, b"", b"", b"", 0).await?;
            }
            Request::Version => {
                if !quiet {
                    self.send(header, 0, b"", b"", VERSION, 0).await?;
                }
            }
            Request::Noop | Request::Quit => {
                if !quiet {
                    self.send(header, 0, b"", b"", b"", 0).await?;
                }
            }
        }
        Ok(())
    }

    async fn send(
        &mut self,
        header: Header,
        status: u16,
        key: &[u8],
        extra: &[u8],
        value: &[u8],
        cas: u64,
    ) -> std::io::Result<()> {
        self.wire
            .write(&binary::response(&header, status, key, extra, value, cas))
            .await
    }
}

fn counter_value(item: &Item) -> u64 {
    std::str::from_utf8(item.value.trim_ascii())
        .ok()
        .and_then(|digits| digits.parse().ok())
        .unwrap_or(0)
}

fn upstream_halt(error: &Error) -> Halt {
    if error.is_io() {
        Halt::Quietly
    } else {
        Halt::UpstreamFailed
    }
}

pub fn text_error(op: &[u8], status: u16, message: &str) -> Vec<u8> {
    let storing = matches!(op, b"add" | b"replace" | b"append" | b"prepend");
    match status {
        1 | 2 if storing => b"NOT_STORED".to_vec(),
        1 => b"NOT_FOUND".to_vec(),
        2 => b"EXISTS".to_vec(),
        6 => [b"CLIENT_ERROR ", message.as_bytes()].concat(),
        _ => [b"SERVER_ERROR ", message.as_bytes()].concat(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_errors_map_to_text_replies() {
        assert_eq!(text_error(b"add", 2, "item exists"), b"NOT_STORED");
        assert_eq!(text_error(b"append", 1, "item missing"), b"NOT_STORED");
        assert_eq!(text_error(b"cas", 1, "CAS mismatch"), b"NOT_FOUND");
        assert_eq!(text_error(b"cas", 2, "CAS mismatch"), b"EXISTS");
        assert_eq!(text_error(b"incr", 1, "item missing"), b"NOT_FOUND");
        assert_eq!(
            text_error(
                b"incr",
                6,
                "cannot increment or decrement non-numeric value"
            ),
            b"CLIENT_ERROR cannot increment or decrement non-numeric value"
        );
        assert_eq!(
            text_error(b"set", 3, "object too large for cache"),
            b"SERVER_ERROR object too large for cache"
        );
        assert_eq!(
            text_error(b"get", 0x86, "concurrent update; retry"),
            b"SERVER_ERROR concurrent update; retry"
        );
    }

    #[test]
    fn counters_ignore_padding() {
        let item = Item {
            value: b"102 ".to_vec(),
            flags: 0,
            cas: 1,
        };
        assert_eq!(counter_value(&item), 102);
    }
}
