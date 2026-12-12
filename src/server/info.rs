use super::{Engine, Reply, eq};
use bytes::Bytes;
use std::fmt::Write;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod allocator;

#[cfg(unix)]
fn cpu_times(out: &mut String) {
    for (who, suffix) in [
        (libc::RUSAGE_SELF, ""),
        (libc::RUSAGE_CHILDREN, "_children"),
    ] {
        let mut usage = std::mem::MaybeUninit::uninit();
        if unsafe { libc::getrusage(who, usage.as_mut_ptr()) } == 0 {
            let usage = unsafe { usage.assume_init() };
            for (kind, time) in [("user", usage.ru_utime), ("sys", usage.ru_stime)] {
                writeln!(
                    out,
                    "used_cpu_{kind}{suffix}:{}.{:06}\r",
                    time.tv_sec, time.tv_usec
                )
                .unwrap();
            }
        }
    }
}

#[cfg(windows)]
fn cpu_times(out: &mut String) {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut std::ffi::c_void;
        fn GetProcessTimes(
            process: *mut std::ffi::c_void,
            creation: *mut u64,
            exit: *mut u64,
            kernel: *mut u64,
            user: *mut u64,
        ) -> i32;
    }
    let (mut creation, mut exit, mut kernel, mut user) = (0, 0, 0, 0);
    if unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    } != 0
    {
        for (kind, ticks) in [("sys", kernel), ("user", user)] {
            writeln!(
                out,
                "used_cpu_{kind}:{}.{:06}\r",
                ticks / 10_000_000,
                ticks % 10_000_000 / 10
            )
            .unwrap();
        }
    }
}

impl Engine {
    pub(super) fn info(&mut self, sections: &[Bytes], now: i64) -> Reply {
        let all = sections
            .iter()
            .any(|s| eq(s, b"all") || eq(s, b"everything"));
        let default = sections.is_empty() || sections.iter().any(|s| eq(s, b"default"));
        let named = |name: &[u8]| sections.iter().any(|s| eq(s, name));
        let include = |name: &[u8]| all || default || named(name);
        let mut out = String::new();
        // Redis clients filter command metadata by the interface version.
        // Keep the product identity and release number independent.
        if include(b"server") {
            write!(
                out,
                "# Server\r\nserver_name:rivet\r\nrivet_version:{0}\r\nredis_version:8.0.0\r\nredis_git_sha1:00000000\r\nrun_id:{1}\r\nredis_mode:{2}\r\nuptime_in_seconds:{3}\r\n",
                env!("CARGO_PKG_VERSION"),String::from_utf8_lossy(&self.replication.id),
                if self.cluster.is_some(){"cluster"}else{"standalone"}, self.started.elapsed().as_secs()
            )
            .unwrap();
        }
        if include(b"clients") {
            let clients = self.tracking.counts().0;
            let blocked = self.dbs.iter().map(|db| db.blocked.len()).sum::<usize>()
                + self.admin.paused_count();
            let (keys, deletion) = self
                .dbs
                .iter()
                .map(|db| db.blocked.key_counts())
                .fold((0, 0), |(a, b), (c, d)| (a + c, b + d));
            write!(
                out,
                "# Clients\r\nconnected_clients:{}\r\nmaxclients:{}\r\nblocked_clients:{}\r\ntotal_blocking_keys:{keys}\r\ntotal_blocking_keys_on_nokey:{deletion}\r\ntracking_clients:{clients}\r\n",
                self.connections, self.max_clients(), blocked
            )
            .unwrap();
        }
        if include(b"memory") {
            let (limit, policy) = self.admin.memory_limit();
            let (pending, freed) = self
                .dbs
                .iter()
                .filter_map(|db| db.release_counters.as_deref())
                .map(|c| c.counts())
                .fold(self.released_functions.counters(), |(a, b), (p, f)| {
                    (a.saturating_add(p), b.saturating_add(f))
                });
            let dataset = self.live_bytes();
            let overhead = self.memory_overhead();
            let used = dataset.saturating_add(overhead);
            write!(
                out,
                "# Memory\r\nused_memory:{used}\r\nused_memory_dataset:{dataset}\r\nused_memory_overhead:{overhead}\r\nmaxmemory:{limit}\r\nmaxmemory_policy:{policy}\r\nused_memory_vm_functions:{}\r\nlazyfree_pending_objects:{pending}\r\nlazyfreed_objects:{freed}\r\nmem_not_counted_for_evict:0\r\n",
                self.functions.vm_bytes()
            )
            .unwrap();
            write!(
                out,
                "used_memory_lua:{}\r\nnumber_of_cached_scripts:{}\r\n",
                self.script_bytes,
                self.scripts.len()
            )
            .unwrap();
            #[cfg(all(target_os = "linux", target_env = "gnu"))]
            if self.tenant_rate.is_none() {
                allocator::describe(&mut out);
            }
        }
        if include(b"stats") {
            let expired = self
                .dbs
                .iter()
                .map(|db| db.expired_keys)
                .fold(0_u64, u64::saturating_add);
            let expired_fields = self
                .dbs
                .iter()
                .map(|db| db.expired_subkeys)
                .fold(0_u64, u64::saturating_add);
            let (_, items, keys, prefixes) = self.tracking.counts();
            let (sync_full, sync_partial_ok, sync_partial_err) = self.redis_sync_counts();
            write!(
                out,
                "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\nevicted_keys:{}\r\nexpired_keys:{expired}\r\nexpired_subkeys:{expired_fields}\r\nsync_full:{sync_full}\r\nsync_partial_ok:{sync_partial_ok}\r\nsync_partial_err:{sync_partial_err}\r\ntracking_total_items:{items}\r\ntracking_total_keys:{keys}\r\ntracking_total_prefixes:{prefixes}\r\n",
                self.total_connections, self.admin.commands, self.evicted_keys
            )
            .unwrap();
            writeln!(
                out,
                "total_error_replies:{}\r",
                self.admin.errors.lock().total
            )
            .unwrap();
            if let Some(tier) = &self.dbs[0].tier {
                out.push_str(&tier.info());
            }
            self.migration.prune();
            writeln!(out, "migrate_cached_sockets:{}\r", self.migration.len()).unwrap();
        }
        if include(b"cluster") {
            write!(
                out,
                "# Cluster\r\ncluster_enabled:{}\r\n",
                i32::from(self.cluster.is_some())
            )
            .unwrap();
        }
        if include(b"persistence") {
            self.reap_snapshot();
            write!(
                out,
                "# Persistence\r\nrdb_last_save_time:{}\r\nrdb_bgsave_in_progress:{}\r\nrdb_last_bgsave_status:{}\r\n",
                self.lastsave, i32::from(self.snapshot_job.is_some()), if self.snapshot_ok { "ok" } else { "err" }
            )
            .unwrap();
            write!(
                out,
                "rdb_changes_since_last_save:{}\r\n",
                self.total_changes().saturating_sub(self.saved_changes)
            )
            .unwrap();
            write!(out, "aof_enabled:{}\r\n", i32::from(self.journal.is_some())).unwrap();
            write!(out, "aof_rewrite_in_progress:{}\r\naof_last_bgrewrite_status:{}\r\naof_rewrites:{}\r\naof_rewrite_scheduled:{}\r\n",
                i32::from(self.rewrite.in_progress()), if self.rewrite.last_ok() {"ok"} else {"err"}, self.rewrite.completed(), i32::from(self.rewrite.scheduled())).unwrap();
            if let Some(log) = &self.journal {
                write!(
                    out,
                    "rivet_journal_revision:{}\r\nrivet_journal_synced_revision:{}\r\n",
                    log.revision, log.synced
                )
                .unwrap();
            }
        }
        if include(b"cpu") {
            out.push_str("# CPU\r\n");
            #[cfg(any(unix, windows))]
            cpu_times(&mut out);
        }
        if include(b"errorstats") {
            out.push_str("# Errorstats\r\n");
            self.admin.errors.lock().write(&mut out);
        }
        if all || named(b"commandstats") {
            out.push_str("# Commandstats\r\n");
            self.admin.command_stats(&mut out);
        }
        if include(b"replication") {
            self.repl_info(&mut out);
        }
        if include(b"keyspace") {
            out.push_str("# Keyspace\r\n");
            for (i, db) in self.dbs[..super::functions::CATALOG_DB]
                .iter_mut()
                .enumerate()
            {
                if !db.data.entries.is_empty() {
                    let ttl = db
                        .deadlines
                        .values()
                        .map(|v| v.saturating_sub(now).max(0) as u128)
                        .sum::<u128>()
                        .checked_div(db.deadlines.len() as u128)
                        .unwrap_or(0);
                    write!(
                        out,
                        "db{i}:keys={},expires={},avg_ttl={ttl},subexpiry={}\r\n",
                        db.data.entries.len(),
                        db.deadlines.len(),
                        db.subexpiries()
                    )
                    .unwrap();
                }
            }
        }
        if include(b"keysizes") {
            out.push_str("# Keysizes\r\n");
            for (i, db) in self.dbs[..super::functions::CATALOG_DB]
                .iter_mut()
                .enumerate()
            {
                db.data.entries.write_sizes(i, &mut out);
            }
        }
        Reply::Bulk(out.into())
    }
}

impl Engine {
    pub(super) fn memory_diagnostics(&self, cmd: &[u8]) -> Result<Reply, &'static str> {
        if eq(cmd, b"STATS") || eq(cmd, b"DOCTOR") {
            let size = self.live_bytes();
            let overhead = self.memory_overhead();
            let total = size.saturating_add(overhead);
            let keys: usize = self
                .dbs
                .iter()
                .take(16)
                .map(|db| db.data.entries.len())
                .sum();
            if eq(cmd, b"DOCTOR") {
                let (limit, _) = self.admin.memory_limit();
                let advice = if limit > 0 && total >= limit {
                    "Usage has reached maxmemory. Check eviction counters and write failures."
                } else if self.evicted_keys > 0 {
                    "Keys have been evicted. Review memory capacity and key lifetimes."
                } else {
                    "No memory pressure detected."
                };
                return Ok(Reply::Verbatim(
                    *b"txt",
                    format!("{keys} keys, {size} dataset bytes. {advice}\n").into(),
                ));
            }
            return Ok(Reply::Map(vec![
                (Reply::text("total.allocated"), Reply::Int(total as i64)),
                (Reply::text("overhead.total"), Reply::Int(overhead as i64)),
                (Reply::text("keys.count"), Reply::Int(keys as i64)),
                (
                    Reply::text("keys.bytes-per-key"),
                    Reply::Int(size.checked_div(keys as u64).unwrap_or(0) as i64),
                ),
                (Reply::text("dataset.bytes"), Reply::Int(size as i64)),
                (
                    Reply::text("dataset.percentage"),
                    Reply::Double(100.0 * size as f64 / total.max(1) as f64),
                ),
            ]));
        }
        if self.tenant_rate.is_some() {
            return Err("NOPERM process allocator controls are unavailable in tenant namespaces");
        }
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            if eq(cmd, b"MALLOC-STATS") {
                return Ok(Reply::Verbatim(*b"txt", allocator::report()?.into()));
            }
            if eq(cmd, b"PURGE") {
                allocator::purge()?;
                return Ok(Reply::ok());
            }
        }
        #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
        if eq(cmd, b"MALLOC-STATS") || eq(cmd, b"PURGE") {
            return Err("ERR allocator diagnostics are unavailable on this platform");
        }
        Err(super::SYNTAX)
    }
}
