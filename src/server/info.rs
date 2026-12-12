use super::{Engine, Reply, eq};
use bytes::Bytes;
use std::fmt::Write;

impl Engine {
    pub(super) fn info(&mut self, sections: &[Bytes], now: i64) -> Reply {
        let all = sections.is_empty()
            || sections.iter().any(|s| {
                [b"ALL".as_slice(), b"DEFAULT", b"EVERYTHING"]
                    .iter()
                    .any(|name| eq(s, name))
            });
        let include = |name: &[u8]| all || sections.iter().any(|s| eq(s, name));
        let mut out = String::new();
        if include(b"server") {
            write!(
                out,
                "# Server\r\nrivet_version:{}\r\nrun_id:{}\r\nredis_mode:{}\r\nuptime_in_seconds:{}\r\n",
                env!("CARGO_PKG_VERSION"),String::from_utf8_lossy(&self.replication.id),
                if self.cluster.is_some(){"cluster"}else{"standalone"}, self.started.elapsed().as_secs()
            )
            .unwrap();
        }
        if include(b"clients") {
            let clients = self.tracking.counts().0;
            let blocked = self.dbs.iter().map(|db| db.blocked.len()).sum::<usize>()
                + self.admin.paused_count();
            write!(
                out,
                "# Clients\r\nconnected_clients:{}\r\nmaxclients:{}\r\nblocked_clients:{}\r\ntracking_clients:{clients}\r\n",
                self.connections, self.max_clients, blocked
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
            write!(
                out,
                "# Memory\r\nused_memory:{}\r\nmaxmemory:{limit}\r\nmaxmemory_policy:{policy}\r\nused_memory_vm_functions:{}\r\nlazyfree_pending_objects:{pending}\r\nlazyfreed_objects:{freed}\r\nmem_not_counted_for_evict:0\r\n",
                self.live_bytes(), self.functions.vm_bytes()
            )
            .unwrap();
        }
        if include(b"stats") {
            let (_, items, keys, prefixes) = self.tracking.counts();
            write!(
                out,
                "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\nevicted_keys:{}\r\ntracking_total_items:{items}\r\ntracking_total_keys:{keys}\r\ntracking_total_prefixes:{prefixes}\r\n",
                self.total_connections, self.admin.commands, self.evicted_keys
            )
            .unwrap();
            if let Some(tier) = &self.dbs[0].tier {
                out.push_str(&tier.info());
            }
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
            if let Some(log) = &self.journal {
                write!(
                    out,
                    "rivet_journal_revision:{}\r\nrivet_journal_synced_revision:{}\r\n",
                    log.revision, log.synced
                )
                .unwrap();
            }
        }
        if include(b"commandstats") {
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
                db.expire_due(now, usize::MAX);
                if !db.data.entries.is_empty() {
                    let ttl = db
                        .deadlines
                        .values()
                        .map(|v| (*v - now) as u128)
                        .sum::<u128>()
                        .checked_div(db.deadlines.len() as u128)
                        .unwrap_or(0);
                    write!(
                        out,
                        "db{i}:keys={},expires={},avg_ttl={ttl}\r\n",
                        db.data.entries.len(),
                        db.deadlines.len()
                    )
                    .unwrap();
                }
            }
        }
        Reply::Bulk(out.into())
    }
}
