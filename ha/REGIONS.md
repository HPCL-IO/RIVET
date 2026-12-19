# Active-active regions

Each region accepts local writes to CRDT documents during an inter-region partition. A document contains a register, a counter and a set. Pairwise RVT/1 synchronization exchanges their causal state. A chain of regional links can deliver updates transitively.

| Command | Result |
| --- | --- |
| `RVCRDT key PUT value` | Assign a binary register value |
| `RVCRDT key CLEAR` | Record a register deletion |
| `RVCRDT key INCR signed-integer` | Add to a distributed counter and return its current total |
| `RVCRDT key ADD member [member ...]` | Add members and return how many became visible |
| `RVCRDT key REM member [member ...]` | Remove observed members and return how many disappeared |
| `RVCRDTREAD key GET` | Read the register or null |
| `RVCRDTREAD key COUNT` | Read the signed counter total |
| `RVCRDTREAD key MEMBERS` | Read the visible set |
| `RVCRDTREAD key EXPORT` | Read binary merge state or null |
| `RVCRDT key MERGE state` | Merge a state and return whether the document changed |
| `RVCRDTPAGE count [after-key]` | Return the next key cursor and a page of CRDT keys with their local revisions |

Registers compare Lamport timestamps and use the writer's unique incarnation to break concurrent ties. The counter retains each incarnation's positive and negative components and merges their maxima. Set removals cover the additions visible to the removing region. A concurrent addition survives. Replaying the same state is idempotent. Journal and snapshot recovery preserve the complete causal state. A restarted node receives a fresh writer incarnation.

Use the CRDT commands for the entire replicated lifetime of a key. Ordinary `DEL`, TTL expiry, eviction and `FLUSHDB` discard local state. To distribute a removal, use `CLEAR` or `REM`. Keep adequate memory for the merged state and use `noeviction` for durable regional data. The size limit for one merged document is 12 MiB. The number of actor components grows with the number of writer incarnations. Local durability follows the selected journal fsync policy. The regional service exchanges CRDT documents only.

Start two RIVET servers with independent journals. Give the synchronization user access to `SELECT`, `RVCRDTPAGE`, `RVCRDTREAD` and `RVCRDT`. Paging requires read access across the selected database. Place a configuration file on a host that can reach both native listeners.

```json
{
  "left": {
    "host": "west.example",
    "port": 6380,
    "user": "replicator",
    "password_file": "west.password",
    "ca": "west-ca.pem"
  },
  "right": {
    "host": "east.example",
    "port": 6380,
    "user": "replicator",
    "password_file": "east.password",
    "ca": "east-ca.pem"
  },
  "databases": [0, 3],
  "interval_seconds": 1,
  "full_sync_seconds": 300
}
```

Build the service with `cargo build --release -p rivet-ha --bin rivet-regions` and run `rivet-regions --config regions.json` for each configured link. Both directions synchronize. TLS uses the configured CA or system roots when `tls` is true. Optional `cert` and `key` fields enable mutual TLS. Credential and certificate paths resolve relative to the configuration file. The worker reads key revisions in bounded pages and sends changed states. On reconnection and at the full-sync interval, it compares every document again. `--once` performs one bidirectional pass and exits with a non-zero status if it fails. Otherwise the service keeps retrying: it reports `Regional replication interrupted: <reason>` on standard error once per outage and `Regional replication resumed` when a full pass succeeds again.

After `cargo build -p rivet-ha`, run `python tests/verify_regions.py --server target/debug/rivet-server` to verify three writable regions under partition, duplicate and stale delivery, transitive synchronization and process restart. The driver starts `rivet-regions` from the directory of `--server`, or from `RIVET_BIN_DIR` when that is set.
