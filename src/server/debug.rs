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
            [cmd, rest @ ..] if eq(cmd, b"RELOAD") => self.debug_reload(rest),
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
            [cmd, key] if eq(cmd, b"OBJECT") => {
                let db = &mut self.dbs[db];
                db.expire_key(key, now);
                let entry = db.data.entries.get(key).ok_or("ERR no such key")?;
                // Keep identity comparisons possible without exposing addresses.
                static MASK: LazyLock<RandomState> = LazyLock::new(RandomState::new);
                let id = MASK.hash_one(std::ptr::from_ref(entry));
                let idle = db
                    .data
                    .entries
                    .access(key)
                    .map_or(0, |a| a.last.elapsed().as_secs());
                let lru = (now as u64 / 1000).wrapping_sub(idle) & 0xffffff;
                Ok(Reply::Status(format!(
                    "Value at:0x{id:x} refcount:{} encoding:{} lru:{lru} lru_seconds_idle:{idle}",
                    entry.value.refcount(),
                    entry.value.encoding()
                )))
            }
            _ => Err(SYNTAX),
        }
    }
}
