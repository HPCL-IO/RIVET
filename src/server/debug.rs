use super::{Bytes, Engine, Reply, SYNTAX, eq};
use std::{collections::hash_map::RandomState, hash::BuildHasher, sync::LazyLock, time::Duration};

impl Engine {
    pub(super) fn debug_command(
        &mut self,
        db: usize,
        args: &[Bytes],
        now: i64,
    ) -> Result<Reply, &'static str> {
        if !self.debug_enabled || self.tenant_rate.is_some() || self.cluster.is_some() {
            return Err("ERR DEBUG command not allowed");
        }
        match args {
            [cmd, count, rest @ ..] if eq(cmd, b"POPULATE") && rest.len() <= 2 => {
                if self.replication.upstream.is_some() || self.dbs[db].in_transaction() {
                    return Err(
                        "ERR DEBUG POPULATE requires a writable primary outside a transaction",
                    );
                }
                let count = usize::try_from(super::integer(count)?).map_err(|_| SYNTAX)?;
                let prefix = rest.first().map_or(b"key".as_slice(), |s| s.as_ref());
                let size = rest
                    .get(1)
                    .map(|v| super::integer(v))
                    .transpose()?
                    .unwrap_or(0);
                let size = usize::try_from(size).map_err(|_| SYNTAX)?;
                let budget = count
                    .saturating_mul(size.max(24).saturating_add(prefix.len()).saturating_add(96));
                let ceiling = self.admin.memory_limit().0;
                if count > 1_000_000
                    || size > super::wire::MAX_FRAME
                    || budget > 256 << 20
                    || ceiling > 0 && self.live_bytes().saturating_add(budget as u64) > ceiling
                {
                    return Err("ERR DEBUG POPULATE exceeds the memory budget");
                }
                for index in 0..count {
                    let mut key = prefix.to_vec();
                    key.push(b':');
                    key.extend_from_slice(itoa::Buffer::new().format(index).as_bytes());
                    let key: Bytes = key.into();
                    self.dbs[db].expire_key(&key, now);
                    if !self.dbs[db].data.entries.contains_key(&key) {
                        let mut value = format!("value:{index}").into_bytes();
                        if size > 0 {
                            value.resize(size, 0);
                        }
                        self.dbs[db].store(
                            &key,
                            super::db::Object::String(Bytes::from(value).into()),
                            None,
                        );
                    }
                }
                Ok(Reply::ok())
            }
            [cmd, flag, value] if eq(cmd, b"REPLYBUFFER") && eq(flag, b"PEAK-RESET-TIME") => {
                self.admin.reply_peak_interval(value)
            }
            [cmd] if eq(cmd, b"DIGEST") => {
                let digest = super::db::digest::dataset(&self.dbs[..16])?;
                Ok(Reply::Status(digest))
            }
            [cmd, keys @ ..] if eq(cmd, b"DIGEST-VALUE") && !keys.is_empty() => {
                let db = &mut self.dbs[db];
                let mut values = Vec::with_capacity(keys.len());
                for key in keys {
                    db.expire_key(key, now);
                    values.push(Reply::Bulk(super::db::digest::key(db, key)?));
                }
                Ok(Reply::Array(values))
            }
            [cmd, raw] if eq(cmd, b"QUICKLIST-PACKED-THRESHOLD") => {
                let amount = raw
                    .strip_suffix(b"b")
                    .or_else(|| raw.strip_suffix(b"B"))
                    .unwrap_or(raw);
                let limit = u32::try_from(super::integer(amount)?).map_err(|_| SYNTAX)?;
                for db in &mut self.dbs {
                    db.list_limits.plain = limit;
                }
                Ok(Reply::ok())
            }
            [cmd] if eq(cmd, b"LOADAOF") => self.debug_loadaof(),
            [cmd, rest @ ..] if eq(cmd, b"RELOAD") => {
                if self.replication.upstream.is_some() {
                    return Err("READONLY You can't write against a read only replica.");
                }
                self.debug_reload(rest)
            }
            [cmd, flag] if eq(cmd, b"SET-DISABLE-DENY-SCRIPTS") => {
                self.admin.script_debug = match flag.as_ref() {
                    b"0" => false,
                    b"1" => true,
                    _ => return Err(SYNTAX),
                };
                Ok(Reply::ok())
            }
            [cmd, kind] if eq(cmd, b"PROTOCOL") => protocol(kind),
            [cmd, state] if eq(cmd, b"PAUSE-CRON") => {
                self.cron_paused = match state.as_ref() {
                    b"0" => false,
                    b"1" => true,
                    _ => return Err(SYNTAX),
                };
                Ok(Reply::ok())
            }
            [cmd, state] if eq(cmd, b"SET-ACTIVE-EXPIRE") => {
                self.active_expire = match state.as_ref() {
                    b"0" => false,
                    b"1" => true,
                    _ => return Err(SYNTAX),
                };
                Ok(Reply::ok())
            }
            [cmd, value] if eq(cmd, b"SLEEP") => {
                let seconds = std::str::from_utf8(value)
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|n| (0.0..=10.0).contains(n))
                    .ok_or(SYNTAX)?;
                std::thread::sleep(Duration::from_secs_f64(seconds));
                Ok(Reply::ok())
            }
            [cmd, key, options @ ..] if eq(cmd, b"HTSTATS-KEY") => {
                if !(options.is_empty() || matches!(options, [arg] if eq(arg, b"FULL"))) {
                    return Err(SYNTAX);
                }
                let entry = self.dbs[db]
                    .data
                    .entries
                    .get(key)
                    .ok_or("ERR no such key")?;
                let size = entry.value.dictionary_len().ok_or("ERR not a hash table")?;
                let encoding = entry.value.encoding();
                Ok(Reply::Bulk(
                    format!("encoding: {encoding}\nnumber of elements: {size}\n").into(),
                ))
            }
            [cmd, key] if eq(cmd, b"OBJECT") => {
                let db = &mut self.dbs[db];
                // Inspect the physical entry without triggering passive expiration.
                let entry = db.data.entries.get(key).ok_or("ERR no such key")?;
                // Keep identity comparisons possible without exposing addresses.
                static MASK: LazyLock<RandomState> = LazyLock::new(RandomState::new);
                let id = MASK.hash_one(std::ptr::from_ref(entry));
                let idle = db.access_idle_seconds(key);
                let lru = (now as u64 / 1000).wrapping_sub(idle) & 0xffffff;
                let mut status = format!(
                    "Value at:0x{id:x} refcount:{} encoding:{} lru:{lru} lru_seconds_idle:{idle}",
                    entry.value.refcount(),
                    entry.value.encoding()
                );
                if let super::db::Object::List(list) = &entry.value
                    && let Some((fill, compressed)) = list.quicklist_limits()
                {
                    use std::fmt::Write;
                    write!(
                        &mut status,
                        " ql_listpack_max:{fill} ql_compressed:{}",
                        u8::from(compressed)
                    )
                    .expect("formatting a string");
                }
                Ok(Reply::Status(status))
            }
            _ => Err(SYNTAX),
        }
    }
}

pub(super) fn protocol(kind: &[u8]) -> Result<Reply, &'static str> {
    let sample = || (0..3).map(Reply::Int).collect();
    Ok(match kind.to_ascii_lowercase().as_slice() {
        b"string" => Reply::text("Hello World"),
        b"integer" => Reply::Int(12345),
        b"double" => Reply::Double(3141.0 / 1000.0),
        b"bignum" => Reply::BigNumber(Bytes::from_static(b"1234567999999999999999999999999999999")),
        b"null" => Reply::Null,
        b"array" => Reply::Array(sample()),
        b"set" => Reply::Set(sample()),
        b"map" => Reply::Map(
            (0..3)
                .map(|n| (Reply::Int(n), Reply::Bool(n == 1)))
                .collect(),
        ),
        b"attrib" => Reply::Attributed(
            vec![(
                Reply::text("key-popularity"),
                Reply::Array(vec![Reply::text("key:123"), Reply::Int(90)]),
            )],
            Box::new(Reply::text("Some real reply following the attribute")),
        ),
        b"true" => Reply::Bool(true),
        b"false" => Reply::Bool(false),
        b"verbatim" => Reply::Verbatim(*b"txt", Bytes::from_static(b"This is a verbatim\nstring")),
        _ => return Err("ERR unknown protocol type"),
    })
}
