use crate::{
    number::{MAX_FLAGS, MAX_NUMBER, number},
    store::{
        CONCURRENT, Cache, Fault, HEADER_SIZE, Item, MAX_VALUE, NON_NUMERIC, State, TOO_LARGE,
        counter, expiry_at, item_key, meta_key, pad, unexpected_reply, unix_now,
    },
};

const THIRTY_DAYS: i64 = 30 * 86400;
const NUMERIC: &[u8] = b"CEFNRTJD";
const THIRTY_TWO_BIT: &[u8] = b"FNRT";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetaOp {
    Get,
    Set,
    Delete,
    Arithmetic,
    Debug,
}

impl MetaOp {
    pub fn parse(name: &[u8]) -> Option<Self> {
        Some(match name {
            b"mg" => Self::Get,
            b"ms" => Self::Set,
            b"md" => Self::Delete,
            b"ma" => Self::Arithmetic,
            b"me" => Self::Debug,
            _ => return None,
        })
    }

    fn allowed(self) -> &'static [u8] {
        match self {
            Self::Get => b"bcCfhklOqstuvENRT",
            Self::Set => b"bcCEFIkOqsTMN",
            Self::Delete => b"bcCEIkOqTx",
            Self::Arithmetic => b"bCENJDTMOqtcvk",
            Self::Debug => b"b",
        }
    }

    fn modes(self) -> &'static [u8] {
        match self {
            Self::Set => b"EAPRS",
            _ => b"I+D-",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Flag {
    Present,
    Number(u64),
    Opaque(Vec<u8>),
    Mode(u8),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Flags(Vec<(u8, Flag)>);

impl Flags {
    pub fn parse(op: MetaOp, words: &[&[u8]]) -> Result<Self, Fault> {
        let mut flags = Self::default();
        for word in words {
            let Some((&name, raw)) = word.split_first() else {
                return Err(Fault::Invalid);
            };
            if !op.allowed().contains(&name) || flags.has(name) {
                return Err(Fault::Invalid);
            }
            let flag = if NUMERIC.contains(&name) {
                let value = number(raw, MAX_NUMBER).ok_or(Fault::Invalid)?;
                if THIRTY_TWO_BIT.contains(&name) && value > MAX_FLAGS {
                    return Err(Fault::Invalid);
                }
                Flag::Number(value)
            } else if name == b'O' {
                if raw.len() > 32 {
                    return Err(Fault::Invalid);
                }
                Flag::Opaque(raw.to_vec())
            } else if name == b'M' {
                match raw {
                    [mode] if op.modes().contains(mode) => Flag::Mode(*mode),
                    _ => return Err(Fault::Invalid),
                }
            } else if !raw.is_empty() {
                return Err(Fault::Invalid);
            } else {
                Flag::Present
            };
            flags.0.push((name, flag));
        }
        Ok(flags)
    }

    pub fn has(&self, name: u8) -> bool {
        self.0.iter().any(|(flag, _)| *flag == name)
    }

    pub fn number(&self, name: u8) -> Option<u64> {
        self.0.iter().find_map(|(flag, value)| match value {
            Flag::Number(n) if *flag == name => Some(*n),
            _ => None,
        })
    }

    fn mode(&self) -> Option<u8> {
        self.0.iter().find_map(|(_, value)| match value {
            Flag::Mode(mode) => Some(*mode),
            _ => None,
        })
    }

    fn iter(&self) -> impl Iterator<Item = &(u8, Flag)> {
        self.0.iter()
    }
}

pub fn decode_base64(input: &[u8]) -> Option<Vec<u8>> {
    if input.first() == Some(&b'=') {
        return None;
    }
    let mut out = Vec::with_capacity(input.len() / 4 * 3 + 2);
    let mut quad = 0u8;
    let mut left = 0u8;
    let mut pads = 0usize;
    let mut padding = false;
    for (index, &ch) in input.iter().enumerate() {
        if ch == b'=' {
            padding = true;
            if quad >= 2 {
                pads += 1;
                if usize::from(quad) + pads >= 4 {
                    return (index + 1 == input.len()).then_some(out);
                }
            }
            continue;
        }
        let sextet = match ch {
            b'A'..=b'Z' => ch - b'A',
            b'a'..=b'z' => ch - b'a' + 26,
            b'0'..=b'9' => ch - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        if padding {
            return None;
        }
        pads = 0;
        match quad {
            0 => {
                quad = 1;
                left = sextet;
            }
            1 => {
                quad = 2;
                out.push((left << 2) | (sextet >> 4));
                left = sextet & 0x0f;
            }
            2 => {
                quad = 3;
                out.push((left << 4) | (sextet >> 2));
                left = sextet & 0x03;
            }
            _ => {
                quad = 0;
                out.push((left << 6) | sextet);
                left = 0;
            }
        }
    }
    (quad == 0).then_some(out)
}

pub fn deadline(ttl: Option<u64>, now: i64) -> i64 {
    match ttl {
        None | Some(0) => -1,
        Some(ttl) if ttl as i64 <= THIRTY_DAYS => now + ttl as i64,
        Some(ttl) => ttl as i64,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    pub name: &'static str,
    pub args: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub reply: Option<Vec<u8>>,
    pub commands: Vec<Command>,
}

pub struct Request<'a> {
    pub op: MetaOp,
    pub key: &'a [u8],
    pub flags: &'a Flags,
    pub data: &'a [u8],
}

pub struct Observed {
    pub item: Option<Item>,
    pub state: State,
    pub now: i64,
    pub until: i64,
}

pub struct Storage<'a> {
    pub target: &'a [u8],
    pub aux: &'a [u8],
}

pub fn response(
    request: &Request,
    status: &[u8],
    tokens: &[(u8, i128)],
    value: Option<&[u8]>,
    extra: &[&[u8]],
) -> Option<Vec<u8>> {
    let flags = request.flags;
    let quieted = if request.op == MetaOp::Get {
        status == b"EN"
    } else {
        status == b"HD" || status == b"VA"
    };
    if flags.has(b'q') && quieted {
        return None;
    }
    let mut row: Vec<Vec<u8>> = match value {
        None => vec![status.to_vec()],
        Some(value) => vec![b"VA".to_vec(), value.len().to_string().into_bytes()],
    };
    for (name, flag) in flags.iter() {
        if let Flag::Opaque(token) = flag {
            row.push([b"O", token.as_slice()].concat());
        } else if *name == b'k' {
            row.push([b"k", request.key].concat());
            if flags.has(b'b') {
                row.push(b"b".to_vec());
            }
        } else if let Some((_, token)) = tokens.iter().find(|(token, _)| token == name) {
            let mut field = vec![*name];
            field.extend_from_slice(token.to_string().as_bytes());
            row.push(field);
        }
    }
    row.extend(extra.iter().map(|word| word.to_vec()));
    let mut line = row.join(&b' ');
    if let Some(value) = value {
        line.extend_from_slice(b"\r\n");
        line.extend_from_slice(value);
    }
    Some(line)
}

fn store(storage: &Storage, item: &Item, until: i64) -> Command {
    let mut args = vec![storage.target.to_vec(), item.encode()];
    args.extend(expiry_at(until));
    Command { name: "SET", args }
}

fn record(storage: &Storage, state: &State, until: i64) -> Command {
    let mut args = vec![storage.aux.to_vec(), state.encode().to_vec()];
    args.extend(expiry_at(until));
    Command { name: "SET", args }
}

async fn next_stamp(explicit: Option<u64>, stamps: &mut Stamps<'_>) -> Result<u64, Fault> {
    match explicit {
        Some(stamp) => Ok(stamp),
        None => stamps.next().await,
    }
}

fn remaining(until: i64, now: i64) -> i64 {
    if until >= 0 { (until - now).max(0) } else { -1 }
}

fn idle(state: &State, now: i64) -> i128 {
    (i128::from(now) - i128::from(state.at)).max(0)
}

pub enum Stamps<'a> {
    Upstream(&'a mut Cache),
    #[cfg(test)]
    Fixed(u64),
}

impl Stamps<'_> {
    async fn next(&mut self) -> Result<u64, Fault> {
        match self {
            Self::Upstream(cache) => cache.stamp().await,
            #[cfg(test)]
            Self::Fixed(stamp) => Ok(*stamp),
        }
    }
}

pub async fn evaluate(
    request: &Request<'_>,
    observed: Observed,
    storage: &Storage<'_>,
    mut stamps: Stamps<'_>,
) -> Result<Outcome, Fault> {
    let Observed {
        item,
        mut state,
        now,
        mut until,
    } = observed;
    let flags = request.flags;
    let data = request.data;
    let done = |reply: Option<Vec<u8>>, commands: Vec<Command>| Ok(Outcome { reply, commands });
    let out = |status: &[u8], tokens: &[(u8, i128)]| response(request, status, tokens, None, &[]);
    let explicit = flags.number(b'E');
    if request.op == MetaOp::Debug {
        let Some(item) = item else {
            return done(Some(b"EN".to_vec()), Vec::new());
        };
        let details = format!(
            " exp={} la={} cas={} fetch={} cls=0 size={}",
            (until - now).max(-1),
            idle(&state, now),
            item.cas,
            if state.hit != 0 { "yes" } else { "no" },
            item.value.len() + HEADER_SIZE
        );
        let line = [b"ME ", request.key, details.as_bytes()].concat();
        return done(Some(line), Vec::new());
    }
    let cas = flags.number(b'C');
    let stale_write = request.op == MetaOp::Set
        && flags.has(b'I')
        && matches!((&item, cas), (Some(item), Some(cas)) if cas < item.cas);
    if request.op != MetaOp::Get
        && let Some(cas) = cas
        && item
            .as_ref()
            .is_none_or(|item| cas != item.cas && !stale_write)
    {
        let tokens: &[(u8, i128)] = if request.op == MetaOp::Set {
            &[(b'c', 0), (b's', data.len() as i128)]
        } else {
            &[]
        };
        let status: &[u8] = if item.is_none() { b"NF" } else { b"EX" };
        return done(out(status, tokens), Vec::new());
    }
    match request.op {
        MetaOp::Get => {
            let created = item.is_none();
            if created && !flags.has(b'N') {
                return done(out(b"EN", &[]), Vec::new());
            }
            let item = match item {
                Some(item) => item,
                None => {
                    let cas = next_stamp(explicit, &mut stamps).await?;
                    until = deadline(flags.number(b'N'), now);
                    state = State::fresh(now);
                    Item {
                        value: Vec::new(),
                        flags: 0,
                        cas,
                    }
                }
            };
            if flags.has(b'T') {
                until = deadline(flags.number(b'T'), now);
            }
            let ttl = remaining(until, now);
            let tokens = [
                (b'f', i128::from(item.flags)),
                (b'c', i128::from(item.cas)),
                (b'h', i128::from(state.hit)),
                (b'l', idle(&state, now)),
                (b't', i128::from(ttl)),
                (b's', item.value.len() as i128),
            ];
            let mut extra: Vec<&[u8]> = if state.stale != 0 {
                vec![b"X".as_slice()]
            } else {
                Vec::new()
            };
            let modified = created || flags.has(b'T');
            let recache = flags
                .number(b'R')
                .is_some_and(|limit| ttl >= 0 && i128::from(ttl) < i128::from(limit));
            if state.won != 0 {
                extra.insert(0, b"Z");
            } else if created || state.stale != 0 || recache {
                state.won = 1;
                extra.push(b"W");
            }
            if !flags.has(b'u') {
                state.at = now as u64;
                state.hit = 1;
            }
            let mut commands = Vec::new();
            if modified {
                commands.push(store(storage, &item, until));
            }
            commands.push(record(storage, &state, until));
            let value = (flags.has(b'v') && cas != Some(item.cas)).then_some(item.value.as_slice());
            done(response(request, b"HD", &tokens, value, &extra), commands)
        }
        MetaOp::Delete => {
            let Some(mut item) = item else {
                return done(out(b"NF", &[]), Vec::new());
            };
            if !flags.has(b'I') && !flags.has(b'x') {
                let delete = Command {
                    name: "DEL",
                    args: vec![storage.target.to_vec(), storage.aux.to_vec()],
                };
                return done(out(b"HD", &[]), vec![delete]);
            }
            if flags.has(b'x') {
                item.value.clear();
            }
            if flags.has(b'I') {
                state.stale = 1;
                state.won = 0;
                item.cas = next_stamp(explicit, &mut stamps).await?;
                if flags.has(b'T') {
                    until = deadline(flags.number(b'T'), now);
                }
            }
            done(
                out(b"HD", &[]),
                vec![store(storage, &item, until), record(storage, &state, until)],
            )
        }
        MetaOp::Set => {
            let mode = flags.mode().unwrap_or(b'S');
            let appending = matches!(mode, b'A' | b'P');
            if (mode == b'E' && item.is_some())
                || (item.is_none() && (mode == b'R' || (appending && !flags.has(b'N'))))
            {
                return done(
                    out(b"NS", &[(b'c', 0), (b's', data.len() as i128)]),
                    Vec::new(),
                );
            }
            let (value, item_flags) = match &item {
                Some(old) if appending => {
                    let joined = if mode == b'A' {
                        [&old.value[..], data].concat()
                    } else {
                        [data, &old.value[..]].concat()
                    };
                    (joined, old.flags)
                }
                _ => {
                    until = deadline(flags.number(b'T').or(flags.number(b'N')), now);
                    (data.to_vec(), flags.number(b'F').unwrap_or(0) as u32)
                }
            };
            if value.len() > MAX_VALUE {
                return Err(TOO_LARGE.into());
            }
            let item = Item {
                value,
                flags: item_flags,
                cas: next_stamp(explicit, &mut stamps).await?,
            };
            state = State {
                stale: u8::from(stale_write),
                ..State::fresh(now)
            };
            let tokens = [
                (b'c', i128::from(item.cas)),
                (b's', item.value.len() as i128),
            ];
            done(
                out(b"HD", &tokens),
                vec![store(storage, &item, until), record(storage, &state, until)],
            )
        }
        MetaOp::Arithmetic => {
            let (next, mut item) = match item {
                None => {
                    if !flags.has(b'N') {
                        return done(out(b"NF", &[]), Vec::new());
                    }
                    until = deadline(flags.number(b'N'), now);
                    state = State::fresh(now);
                    let seed = Item {
                        value: Vec::new(),
                        flags: 0,
                        cas: 0,
                    };
                    (flags.number(b'J').unwrap_or(0), seed)
                }
                Some(item) => {
                    let current = counter(&item.value).ok_or(NON_NUMERIC)?;
                    let delta = flags.number(b'D').unwrap_or(1);
                    let next = if matches!(flags.mode(), Some(b'D' | b'-')) {
                        current.saturating_sub(delta)
                    } else {
                        current.wrapping_add(delta)
                    };
                    (next, item)
                }
            };
            if flags.has(b'T') {
                until = deadline(flags.number(b'T'), now);
            }
            let numeric = next.to_string();
            item.value = pad(numeric.clone(), item.value.len());
            item.cas = next_stamp(explicit, &mut stamps).await?;
            let ttl = remaining(until, now);
            let tokens = [(b'c', i128::from(item.cas)), (b't', i128::from(ttl))];
            let value = flags.has(b'v').then_some(numeric.as_bytes());
            done(
                response(request, b"HD", &tokens, value, &[]),
                vec![store(storage, &item, until), record(storage, &state, until)],
            )
        }
        MetaOp::Debug => unreachable!(),
    }
}

pub async fn execute(
    cache: &mut Cache,
    op: MetaOp,
    wire_key: &[u8],
    flags: &Flags,
    data: &[u8],
) -> Result<Option<Vec<u8>>, Fault> {
    let key = if flags.has(b'b') {
        decode_base64(wire_key).ok_or(Fault::Invalid)?
    } else {
        wire_key.to_vec()
    };
    if !(1..=250).contains(&key.len()) {
        return Err(Fault::Invalid);
    }
    let target = item_key(&key);
    let aux = meta_key(&key);
    let storage = Storage {
        target: &target,
        aux: &aux,
    };
    let request = Request {
        op,
        key: wire_key,
        flags,
        data,
    };
    for _ in 0..64 {
        cache.call("WATCH", &[&target, &aux]).await?;
        let attempt = attempt(cache, &request, &storage).await;
        cache.call("UNWATCH", &[]).await?;
        if let Some(reply) = attempt? {
            return Ok(reply);
        }
    }
    Err(CONCURRENT.into())
}

async fn attempt(
    cache: &mut Cache,
    request: &Request<'_>,
    storage: &Storage<'_>,
) -> Result<Option<Option<Vec<u8>>>, Fault> {
    let item = Item::decode(cache.call("RVGET", &[storage.target]).await?)?;
    let now = unix_now();
    let state = State::load(cache.call("GET", &[storage.aux]).await?, now)?;
    let at = cache
        .call("PEXPIRETIME", &[storage.target])
        .await?
        .int()
        .ok_or_else(|| unexpected_reply("PEXPIRETIME"))?;
    let until = if at >= 0 { at / 1000 } else { -1 };
    let observed = Observed {
        item,
        state,
        now,
        until,
    };
    let outcome = evaluate(request, observed, storage, Stamps::Upstream(cache)).await?;
    cache.call("MULTI", &[b"ROLLBACK"]).await?;
    for command in &outcome.commands {
        cache.call_owned(command.name, &command.args).await?;
    }
    if cache.call("EXEC", &[]).await?.is_null() {
        return Ok(None);
    }
    Ok(Some(outcome.reply))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_700_000_000;

    fn words(line: &str) -> Vec<&[u8]> {
        line.split_whitespace().map(str::as_bytes).collect()
    }

    fn flags(op: MetaOp, line: &str) -> Flags {
        Flags::parse(op, &words(line)).unwrap()
    }

    fn rejects(op: MetaOp, line: &str) -> bool {
        matches!(Flags::parse(op, &words(line)), Err(Fault::Invalid))
    }

    #[test]
    fn flag_parser_enforces_dialect_rules() {
        let parsed = flags(MetaOp::Set, "E42 F19 k s c Otag MA T0");
        assert_eq!(parsed.number(b'E'), Some(42));
        assert_eq!(parsed.number(b'F'), Some(19));
        assert_eq!(parsed.mode(), Some(b'A'));
        assert!(parsed.has(b'k') && parsed.has(b'T') && !parsed.has(b'v'));
        assert!(rejects(MetaOp::Set, "v"));
        assert!(rejects(MetaOp::Get, "k k"));
        assert!(rejects(MetaOp::Get, "kx"));
        assert!(rejects(MetaOp::Get, "C"));
        assert!(rejects(MetaOp::Get, "C-1"));
        assert!(rejects(MetaOp::Get, "C18446744073709551616"));
        assert!(!rejects(MetaOp::Get, "C18446744073709551615"));
        assert!(rejects(MetaOp::Get, "T4294967296"));
        assert!(!rejects(MetaOp::Get, "T4294967295"));
        assert!(!rejects(
            MetaOp::Arithmetic,
            "J4294967296 D18446744073709551615"
        ));
        assert!(rejects(MetaOp::Set, "O123456789012345678901234567890123"));
        assert!(!rejects(MetaOp::Set, "O12345678901234567890123456789012"));
        assert!(rejects(MetaOp::Set, "MI"));
        assert!(rejects(MetaOp::Arithmetic, "ME"));
        assert!(!rejects(MetaOp::Arithmetic, "M+"));
        assert!(rejects(MetaOp::Arithmetic, "M++"));
        assert!(rejects(MetaOp::Debug, "k"));
        assert!(!rejects(MetaOp::Debug, "b"));
        assert_eq!(
            flags(MetaOp::Get, "O").0,
            vec![(b'O', Flag::Opaque(Vec::new()))]
        );
        assert_eq!(MetaOp::parse(b"mn"), None);
        assert_eq!(MetaOp::parse(b"ma"), Some(MetaOp::Arithmetic));
    }

    #[test]
    fn base64_keys_decode_like_python_strict_mode() {
        assert_eq!(decode_base64(b"AAEC/w=="), Some(vec![0, 1, 2, 255]));
        assert_eq!(decode_base64(b"AAAA=="), Some(vec![0, 0, 0]));
        assert_eq!(decode_base64(b"AAAA="), Some(vec![0, 0, 0]));
        assert_eq!(decode_base64(b"AB=="), Some(vec![0]));
        assert_eq!(decode_base64(b"AR=="), Some(vec![1]));
        assert_eq!(decode_base64(b"AAA="), Some(vec![0, 0]));
        assert_eq!(decode_base64(b""), Some(Vec::new()));
        for invalid in [
            &b"AAEC/w"[..],
            b"AAEC/w=",
            b"A",
            b"AA=A",
            b"A===",
            b"=AAA",
            b"AA==AA",
            b"AAA==",
            b"AB=",
            b"A\nB",
            b"A-B_",
        ] {
            assert_eq!(decode_base64(invalid), None, "{invalid:?}");
        }
    }

    #[test]
    fn deadlines_treat_large_values_as_absolute_times() {
        assert_eq!(deadline(None, NOW), -1);
        assert_eq!(deadline(Some(0), NOW), -1);
        assert_eq!(deadline(Some(300), NOW), NOW + 300);
        assert_eq!(deadline(Some(2_592_000), NOW), NOW + 2_592_000);
        assert_eq!(deadline(Some(2_592_001), NOW), 2_592_001);
    }

    fn run(
        op: MetaOp,
        line: &str,
        data: &[u8],
        item: Option<Item>,
        state: State,
        until: i64,
    ) -> Outcome {
        let flags = flags(op, line);
        let request = Request {
            op,
            key: b"key",
            flags: &flags,
            data,
        };
        let observed = Observed {
            item,
            state,
            now: NOW,
            until,
        };
        let storage = Storage {
            target: b"T",
            aux: b"A",
        };
        let future = evaluate(&request, observed, &storage, Stamps::Fixed(500));
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
            .unwrap()
    }

    fn item(value: &[u8], flags: u32, cas: u64) -> Option<Item> {
        Some(Item {
            value: value.to_vec(),
            flags,
            cas,
        })
    }

    fn reply(outcome: &Outcome) -> &[u8] {
        outcome.reply.as_deref().unwrap_or(b"<none>")
    }

    #[test]
    fn get_reports_tokens_in_request_order() {
        let fresh = State::fresh(NOW - 5);
        let outcome = run(
            MetaOp::Get,
            "v h c f s l t k Oxy",
            b"",
            item(b"12", 19, 42),
            fresh,
            -1,
        );
        assert_eq!(reply(&outcome), b"VA 2 h0 c42 f19 s2 l5 t-1 kkey Oxy\r\n12");
        assert_eq!(outcome.commands.len(), 1);
        let hit = State {
            hit: 1,
            ..State::fresh(NOW)
        };
        assert_eq!(outcome.commands[0].args[1], hit.encode().to_vec());
        let matched = run(MetaOp::Get, "C42 v h", b"", item(b"12", 19, 42), hit, -1);
        assert_eq!(reply(&matched), b"HD h1");
        let missing = run(MetaOp::Get, "k Otag v", b"", None, fresh, -1);
        assert_eq!(reply(&missing), b"EN kkey Otag");
        assert!(missing.commands.is_empty());
        let quiet = run(MetaOp::Get, "q v", b"", None, fresh, -1);
        assert_eq!(quiet.reply, None);
    }

    #[test]
    fn get_arbitrates_recache_winners() {
        let stale = State {
            stale: 1,
            ..State::fresh(NOW)
        };
        let first = run(MetaOp::Get, "v c", b"", item(b"0 ", 0, 45), stale, -1);
        assert_eq!(reply(&first), b"VA 2 c45 X W\r\n0 ");
        let won = State { won: 1, ..stale };
        let second = run(MetaOp::Get, "v c", b"", item(b"0 ", 0, 45), won, -1);
        assert_eq!(reply(&second), b"VA 2 c45 Z X\r\n0 ");
        let created = run(MetaOp::Get, "N300 v c E47", b"", None, State::fresh(0), -1);
        assert_eq!(reply(&created), b"VA 0 c47 W\r\n");
        assert_eq!(created.commands.len(), 2);
        assert_eq!(
            created.commands[0].args,
            vec![
                b"T".to_vec(),
                Item {
                    value: Vec::new(),
                    flags: 0,
                    cas: 47
                }
                .encode(),
                b"EXAT".to_vec(),
                (NOW + 300).to_string().into_bytes(),
            ]
        );
        let near = run(
            MetaOp::Get,
            "R30 t",
            b"",
            item(b"x", 0, 1),
            State::fresh(NOW),
            NOW + 10,
        );
        assert_eq!(reply(&near), b"HD t10 W");
        let far = run(
            MetaOp::Get,
            "R30 t",
            b"",
            item(b"x", 0, 1),
            State::fresh(NOW),
            NOW + 40,
        );
        assert_eq!(reply(&far), b"HD t40");
        let touched = run(
            MetaOp::Get,
            "T0 t",
            b"",
            item(b"x", 0, 1),
            State::fresh(NOW),
            NOW + 40,
        );
        assert_eq!(reply(&touched), b"HD t-1");
        assert_eq!(touched.commands[0].args.len(), 2);
    }

    #[test]
    fn set_honours_modes_cas_and_invalidation() {
        let fresh = State::fresh(NOW);
        let stored = run(MetaOp::Set, "E42 F19 k s c Otag", b"12", None, fresh, -1);
        assert_eq!(reply(&stored), b"HD kkey s2 c42 Otag");
        assert_eq!(
            stored.commands[0].args[1],
            Item {
                value: b"12".to_vec(),
                flags: 19,
                cas: 42
            }
            .encode()
        );
        let mismatch = run(MetaOp::Set, "C999 c", b"99", item(b"12", 0, 42), fresh, -1);
        assert_eq!(reply(&mismatch), b"EX c0");
        let absent = run(MetaOp::Set, "C1 c s", b"99", None, fresh, -1);
        assert_eq!(reply(&absent), b"NF c0 s2");
        let add = run(MetaOp::Set, "ME", b"x", item(b"1", 0, 1), fresh, -1);
        assert_eq!(reply(&add), b"NS");
        let replace = run(MetaOp::Set, "MR c", b"x", None, fresh, -1);
        assert_eq!(reply(&replace), b"NS c0");
        let append = run(MetaOp::Set, "MA c", b"x", item(b"ab", 7, 1), fresh, NOW + 9);
        assert_eq!(reply(&append), b"HD c500");
        assert_eq!(
            append.commands[0].args,
            vec![
                b"T".to_vec(),
                Item {
                    value: b"abx".to_vec(),
                    flags: 7,
                    cas: 500
                }
                .encode(),
                b"EXAT".to_vec(),
                (NOW + 9).to_string().into_bytes(),
            ]
        );
        let prepend = run(MetaOp::Set, "MP N10", b"x", None, fresh, -1);
        assert_eq!(
            prepend.commands[0].args[3],
            (NOW + 10).to_string().into_bytes()
        );
        let stale = run(MetaOp::Set, "I C40", b"y", item(b"x", 0, 45), fresh, -1);
        assert_eq!(reply(&stale), b"HD");
        assert_eq!(
            stale.commands[1].args[1],
            State { stale: 1, ..fresh }.encode().to_vec()
        );
        let quiet = run(MetaOp::Set, "q", b"ok", None, fresh, -1);
        assert_eq!(quiet.reply, None);
        let big = vec![b'x'; MAX_VALUE];
        let flags = flags(MetaOp::Set, "MA");
        let request = Request {
            op: MetaOp::Set,
            key: b"key",
            flags: &flags,
            data: &big,
        };
        let observed = Observed {
            item: item(b"1", 0, 1),
            state: fresh,
            now: NOW,
            until: -1,
        };
        let storage = Storage {
            target: b"T",
            aux: b"A",
        };
        let result = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(evaluate(&request, observed, &storage, Stamps::Fixed(1)));
        assert!(matches!(result, Err(Fault::Cache(TOO_LARGE))));
    }

    #[test]
    fn delete_and_arithmetic_keep_python_semantics() {
        let fresh = State::fresh(NOW);
        let plain = run(MetaOp::Delete, "k", b"", item(b"x", 0, 1), fresh, -1);
        assert_eq!(reply(&plain), b"HD kkey");
        assert_eq!(
            plain.commands,
            vec![Command {
                name: "DEL",
                args: vec![b"T".to_vec(), b"A".to_vec()]
            }]
        );
        assert_eq!(
            reply(&run(MetaOp::Delete, "q", b"", None, fresh, -1)),
            b"NF"
        );
        let invalidated = run(
            MetaOp::Delete,
            "I T400 E45",
            b"",
            item(b"0 ", 0, 44),
            fresh,
            -1,
        );
        assert_eq!(reply(&invalidated), b"HD");
        assert_eq!(
            invalidated.commands[1].args[1],
            State { stale: 1, ..fresh }.encode().to_vec()
        );
        assert_eq!(
            invalidated.commands[0].args[3],
            (NOW + 400).to_string().into_bytes()
        );
        let incr = run(
            MetaOp::Arithmetic,
            "D8 E43 c v",
            b"",
            item(b"12", 0, 42),
            fresh,
            -1,
        );
        assert_eq!(reply(&incr), b"VA 2 c43\r\n20");
        let decr = run(
            MetaOp::Arithmetic,
            "M- D30 E44 c v",
            b"",
            item(b"20", 0, 43),
            fresh,
            -1,
        );
        assert_eq!(reply(&decr), b"VA 1 c44\r\n0");
        assert_eq!(
            decr.commands[0].args[1],
            Item {
                value: b"0 ".to_vec(),
                flags: 0,
                cas: 44
            }
            .encode()
        );
        let created = run(MetaOp::Arithmetic, "N60 J5 t v", b"", None, fresh, -1);
        assert_eq!(reply(&created), b"VA 1 t60\r\n5");
        assert_eq!(
            reply(&run(MetaOp::Arithmetic, "", b"", None, fresh, -1)),
            b"NF"
        );
        let quiet = run(MetaOp::Arithmetic, "q", b"", item(b"1", 0, 1), fresh, -1);
        assert_eq!(quiet.reply, None);
        let flags = flags(MetaOp::Arithmetic, "");
        let request = Request {
            op: MetaOp::Arithmetic,
            key: b"key",
            flags: &flags,
            data: b"",
        };
        let observed = Observed {
            item: item(b"x", 0, 1),
            state: fresh,
            now: NOW,
            until: -1,
        };
        let storage = Storage {
            target: b"T",
            aux: b"A",
        };
        let result = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(evaluate(&request, observed, &storage, Stamps::Fixed(1)));
        assert!(matches!(result, Err(Fault::Cache(NON_NUMERIC))));
    }

    #[test]
    fn debug_reports_item_metadata() {
        let state = State {
            hit: 1,
            ..State::fresh(NOW - 3)
        };
        let outcome = run(MetaOp::Debug, "", b"", item(b"abc", 0, 9), state, NOW + 20);
        assert_eq!(
            reply(&outcome),
            b"ME key exp=20 la=3 cas=9 fetch=yes cls=0 size=15"
        );
        let missing = run(MetaOp::Debug, "", b"", None, state, -1);
        assert_eq!(reply(&missing), b"EN");
        let forever = run(
            MetaOp::Debug,
            "",
            b"",
            item(b"", 0, 1),
            State::fresh(NOW),
            -1,
        );
        assert_eq!(
            reply(&forever),
            b"ME key exp=-1 la=0 cas=1 fetch=no cls=0 size=12"
        );
    }
}
