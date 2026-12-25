# RIVET 0.4.0-rc.4

The services around the server are now native Rust programs. They no longer need a Python runtime or its packages, and both binary archives include them next to `rivet-server`.

| Program | Purpose | Archives |
|---|---|---|
| `rivet-quorum`, `rivet-shards`, `rivet-regions` | [Quorum endpoint](ha/README.md), [network shards](ha/SHARDING.md) and [regional replication](ha/REGIONS.md) | Windows, Linux |
| `rivet-gateway`, `rivet-memcached` | [HTTP, WebSocket, gRPC and memcached access](gateway/README.md) | Windows, Linux |
| `rivet-migrate`, `rivet-backup`, `rivet-cdc` | [Migration, S3 backup and change data capture](SERVER.md) | Windows, Linux |
| `rivet-upgrade` | [Live process upgrades](SERVER.md#unix-process-upgrades) | Linux |
| `rivet-operator` | [Kubernetes operator](SERVER.md#kubernetes-operator) | Linux |

Options, environment variables, wire replies, etcd records, shard volumes, S3 manifests and CDC checkpoints keep their formats, so an existing installation can switch one program at a time. The server, its commands and its protocols are the same as in 0.4.0-rc.3 apart from patch updates of dependencies.

## Upgrading

- Replace `python ha/quorum.py`, `python tools/migrate.py` and similar commands in service definitions with the program of the same purpose. The arguments stay the same.
- Apply the updated `deploy/kubernetes/operator.yaml` before starting the new operator. It watches resources, so its Role now includes `list` and `watch`. Build its image from the root of the source archive with `deploy/kubernetes/Dockerfile`.
- The Kafka destination of `rivet-cdc` waits for all in-sync replicas. A retry after a lost acknowledgement can repeat a record, so consumers deduplicate by event ID.
- The Rust library on crates.io stays at 0.4.0-rc.3. Its source is unchanged in this release.

The existing integration drivers run against the new programs. [Verification](VERIFICATION.md#rust-companion-services) · [Packaging](RELEASING.md)

# RIVET 0.4.0-rc.3

The standalone [Redis 8.0 profile](SERVER.md#runtime-compatibility-settings) adds pre-command memory checks, Redis hash field visibility, live listener changes and larger RESP transfers. Explicitly enable it with `RIVET_REDIS_COMPAT=8.0`. The full server still shares data across authorized protocols. The dedicated [RVT/2 service](NATIVE.md) remains independent.

- A Redis replica can resume a Rivet stream with PSYNC. The compatibility profile can also follow an authenticated Redis primary and cascade accepted updates to a Rivet replica. An unsupported transaction stops the stream without acknowledging or applying part of it.
- Two Rivet servers with durable state can hand over the primary role with FAILOVER. Credential rotation, output limits and client eviction apply to live connections. Protect the configuration directory before saving outgoing credentials with CONFIG REWRITE.
- Command discovery now includes key extraction, access flags and argument descriptions. Local cluster manifests persist slot coverage and configuration epochs. Dynamic cluster membership and arbitrary Redis module loading remain unsupported.
- Query buffers reuse available space after fragmentation. Redis-only synchronization avoids maintaining an unused native history. Sorted-set reads and large updates require fewer persistent vector operations. The random-score ZADD case took 4.9% longer than RC2.

The external Redis 8.0.4 runner matched every observed reference pass. The [verification report](VERIFICATION.md) covers the 54 units without reference passes, the shared process-control exception and the two-version comparisons. [Release measurements](benches/REDIS.md) · [Packaging](RELEASING.md)

# RIVET 0.4.0-rc.2

The dedicated [RVT/2 server](NATIVE.md) can now keep its data and database epochs across restarts. Set `RIVET_NATIVE_DATA_DIR` to an empty directory for the first launch. Each database has a journal and periodic checkpoints. A write is acknowledged after the journal has been synchronized to disk. The default remains in-memory operation. Keep separate storage directories for the dedicated and full servers.

The full server accepts [coordinated RVT/2 batches](RVT2.md#coordinated-batches) across its local shards. Use `Client::cluster_batch` or `rivet-cli --rvt2 --cluster`. The existing batch remains scoped to one database on one owner. Check the recorded revisions before repeating a counter increment if the connection drops during a commit. The full server can keep serving existing RESP2, RESP3 and RVT/1 clients against the same data, or start with `RIVET_RESP=off`.

Both servers support [explicit native grants](ACCESS.md) through `RIVET_NATIVE_ACCESS_FILE`. On the full server existing account authentication and tenant boundaries still apply. Without a separate policy, existing command permissions supply the corresponding native grants.

## Upgrading

Redis clients that read INFO SERVER now see the target interface version 8.0.0 in `redis_version`. Use `rivet_version` for the installed release and `server_name` for the product. This lets redis-cli keep its versioned command hints.

- Review Lua budgets. Invocation defaults change from 100 ms and 16 MiB to 1,500 ms and 64 MiB. Use `CONFIG SET rivet-script-timeout-ms 100 rivet-script-heap-bytes 16777216` to restore the previous limits. Library loading retains the previous limits.
- Enable administrative shutdown only on a single-namespace standalone server that needs it. Set `RIVET_ENABLE_SHUTDOWN=1` and restrict permission to trusted administrators. Outgoing MIGRATE transfers require a destination in `RIVET_MIGRATE_TARGETS` and a trusted transport.
- Plan space for the compact baseline created by BGREWRITEAOF. The main effects journal keeps its history and backup offsets. Keep existing rotation and retention procedures.
- Review the [compatibility results](VERIFICATION.md) and [paired measurements](benches/RVT2.md). In particular, the full server enforces a 16 MiB frame limit and validates memory admission before publishing writes.

This distribution is local. It includes the two servers, CLI, static C library, sources and Linux OCI image.

## RIVET 0.4.0-rc.1

The native listener now accepts RVT/2 alongside RVT/1. The new protocol carries ordered, atomic batches for one database, with an optional epoch and a revision guard per item. GET, PUT, DELETE, ADD and DOT use a common [typed execution kernel](LIBRARY.md#typed-binary-tables). The wire codec can borrow large response payloads during scatter/gather writes. Dense binary32 dot products select an AVX2 path on compatible x86-64 systems and keep the portable reduction order.

Use the full server for persistence, replication, tenant policies, TLS or shared access from Redis clients. Its defaults remain RESP on 6379 and RVT on 6380. Set `RIVET_RESP=off` to omit the RESP socket. Existing RVT/1 commands and client defaults stay available. The [standalone executable](NATIVE.md) runs a separate in-memory keyspace. It assigns each database to an owner and uses CPU affinity and first-touch placement on Linux. Changing executables requires a data migration if existing state must be retained.

The release includes both executables and `rivet-cli` on Linux and Windows. The CLI selects RVT/2 explicitly with `--rvt2`. On the full server it supports TLS and client certificates. Read the [wire specification](RVT2.md), [measurements](benches/RVT2.md) and [verification report](VERIFICATION.md) before deploying. This candidate is packaged locally. It does not change the public release.

## RIVET 0.3.0-rc.5

This candidate expands Redis client compatibility, compact collection storage and stream processing. A stock Redis replica can request a bounded full snapshot with legacy SYNC and consume subsequent changes on a dedicated connection. Native replication remains the path for partial resynchronization and durability acknowledgements.

Runtime append-only logging is available on standalone servers configured with a snapshot path. RIVET stores a binary effects journal. It does not write a Redis AOF. Diagnostic commands require an explicit startup setting.

RC5 matched 1,794 of 2,288 passing assertions from the Redis 8.0.4 external test run, up from 582 in RC4. Both Redis reference versions passed the separate command comparisons. Remaining differences include Lua execution budgets, propagation of blocking operations, consumer group wakeups and administrative commands. [Compatibility and performance results](VERIFICATION.md)

The server now stores contiguous list position revisions as ranges. A runtime SSSE3 path accelerates dense HyperLogLog merges while retaining portable scalar decoding. Redis clients can use MOVE, SWAPDB, CLIENT UNBLOCK, compact collections and expanded Lua libraries. Lua unpack checks the requested result count before reading any elements.

## Previous release candidate

### RIVET 0.3.0-rc.4

The dedicated Linux server led Redis, Valkey and Dragonfly in the 12 single-client comparisons on two Ryzen hosts. The largest margin was in pipelined reads on the Max+ 395 at depth 64, with 5,236,081 GET/s against the fastest peer's 2,469,309. Seven of 12 margins reached 20%. A separate depth-one test with four independent clients favored Redis. [Results, conditions and verification](VERIFICATION.md#workload-comparisons)

The native Rust client decodes replies straight into the destination buffers. Short RESP requests use checked word comparisons for case-insensitive command names and inline parsing for common field lengths. With bounded polling enabled, the server can read an immediately available continuation of an incomplete request before flushing a partial pipeline. It sends all completed replies even if the client waits before sending the rest. The default polling budget remains zero.

[Native reply measurements](benches/NATIVE_CLIENT.md) · [Frame decoding](benches/PROFILING.md#short-resp-headers) · [TCP measurements on two routes](benches/RYZEN_RESPONSE_FRAMES.md) · [Fragmented request checks](tests/verify_fragmented.py)

Two independent builds matched for each of the six Windows and Linux artifacts. Each target passed 59 Rust tests. On two physical Windows hosts a follower caught up after a network interruption, recovered 96 binary keys from its journal while disconnected and became primary. Both hosts confirmed durable writes after the switch. [Recovery results](VERIFICATION.md#two-host-windows-replication) · [Service lifecycle](tests/results/windows-service-rc4.json)

The Linux server matched 19,328 command replies and 88 separate sorted-set encoding checks across Redis 8.0.4 and 8.10.5. The broader external Redis 8.0.4 Tcl run matched 582 of 2,288 reference passes (25.44%). [Compatibility scope](VERIFICATION.md#official-redis-functional-tests)

## Changes included from RC3

The standalone server uses a keyed, copy-on-write page index. Short reads encode directly from stored bytes. Plain string writes transfer their input to the revision log, and newly inserted keys own their storage. In a keyspace larger than the history window, short values can reuse a private allocation across overwrites. Every accepted SET still receives a new revision.

A dedicated single-threaded server can poll for more network work after two closely spaced reads. Set `TOKIO_WORKER_THREADS=1` and `RIVET_NETWORK_POLL_US=300` to reproduce the measured configuration. The default poll budget is zero. The 300 microsecond setting can consume a full server core under load. [Ryzen measurements](benches/RESP_RYZEN.md) · [Instruction and memory profiles](benches/PROFILING.md)

Four matched runs on the 65,536-key Ryzen workload reduced peak RSS from 108.20 to 51.72 MiB after the short-value change. The corresponding 1,024-key workloads used roughly 2 MiB more at their peak. A separate 65,536-key workload verified the complete contents of 1,048,576 changing-value writes. [Memory and throughput samples](benches/RESP_RYZEN.md#reusing-short-value-buffers)

On the Ryzen 9 7945HX, RC3 led the strongest of the tested Redis, Valkey and Dragonfly configurations by 16.1–34.9% across six SET and GET workloads. At depth 64 it processed 1,490,423 SET/s and 1,579,873 GET/s. Two of the six median margins exceeded 20%. [Six-round comparison and default settings](benches/RYZEN_RC3.md)

The two builds of each target matched byte for byte across the server, CLI and C library. The Linux release matched 19,328 data replies across two Redis versions. The Redis 8.0.4 Tcl runner recorded 582 matches among 2,288 reference passes in its 93-unit external selection. [Test scope and results](VERIFICATION.md)

## Changes included from RC2

This release candidate extends the embedded library, network server and deployment tools. The [server guide](SERVER.md) lists commands and configuration. The [verification report](VERIFICATION.md) records reference versions, upstream pass rates and measured workloads.

### RC2 performance changes

- RESP and RVT/1 decoders resolve command names through an indexed lookup and parse argument bounds before transferring the input frame. Empty arguments release their reference to the receive allocation.
- Standalone clients can execute up to 32 ready data commands under one engine lock. They still authorize and complete each command in order. Large and aggregate replies are encoded after the lock is released.
- Ordinary string writes share one inspection of the previous value across type-specific indexes. Reads skip field-expiry work when the expiration schedule is empty. The existing keyed hash and exact access counters are preserved.
- Mutations confined to one logical database update its revisions directly when the optional cross-database consumers and storage modes are inactive. Replication, journals, cache tracking, keyspace events and triggers retain their normal completion paths.
- Command statistics use the registered command index. Monitoring reads the execution clock after formatting monitor output so relative expiration starts when the command runs.
- The Linux server uses compiler profiles trained on verified RESP2, RESP3 and RVT/1 requests across fifteen commands. The same static executable ships in the Linux archive and the OCI image. [Build and training instructions](tools/pgo/README.md)
- Durable Wasm triggers now enqueue expirations of the source and declared target before the callback runs. Expired-key events survive callback failure and journal recovery. The callback's own writes still avoid recursive delivery.

In the primary Linux workload, RC2 processed 2.32× as many SET and 2.78× as many GET requests per second as RC1. Median pipeline p99 fell from 1.343 to 0.607 ms for SET and from 1.031 to 0.463 ms for GET. Eight connections each used a pipeline depth of 16. [Three workloads and five servers](benches/RESP_PERFORMANCE.md) · [Verification](VERIFICATION.md) · [CPU profiles](benches/PROFILING.md)

## Implementation decisions

- Keep RESP2, RESP3 and RVT/1 on the same data engine. Preserve the existing native opcodes and use named requests for the expanded command set. Ship RVT/1 clients for Python, Go, Node.js and Java and linkable C libraries for Windows and Linux.
- Keep Redis data semantics for ordinary commands. Expose stronger guarantees explicitly through revision guards, fenced leases and rollback transactions. Track collection members separately so consumers can request changes since a revision.
- Use shared persistent indexes for forkless snapshots, a framed effect journal for revision recovery and content-addressed chunks for incremental S3 backup. Use XChaCha20-Poly1305 for configured at-rest encryption. Spill eligible large payloads into immutable SSD segments and bound the resident read cache.
- Keep asynchronous replicas and Sentinel failover available for familiar deployments. Use etcd Raft for the optional quorum endpoint and dedicated CRDT commands for independently writable regions. The embedded replica serves local reads from replicated state.
- Use 16,384 Redis hash slots. In one process, independently locked workers coordinate multi-owner operations in a fixed order. Across hosts, each owner keeps its data on a local volume and etcd records one decision for all participants. Cross-owner Lua accesses its declared keys.
- Use compact arrays or packed bytes for small collections. Apply each configured eviction policy to eligible keys and use exact access counters for LFU. Keep client tracking, revision validation and cache-fill leases available separately.
- Index HASH and JSON documents for text, tag, numeric and exact vector queries. Use a separate HNSW graph for approximate nearest-neighbor queries on vector sets. Keep schemas in durable catalog storage and rebuild search indexes from documents on recovery.
- Support Lua libraries, sandboxed Wasm callbacks, durable change triggers and registered Rust extension types. Store command effects in the same journal as ordinary writes.
- Keep tenant ACLs, quotas and storage independent. Scope CDC checkpoints by source, database, filter and destination. Advance a checkpoint after delivery acknowledgment and preserve event identity on retry.
- Keep HTTP/OpenAPI, WebSocket, gRPC, the browser console and memcached TCP in optional gateways. Export native request metrics and OTLP traces without keys or arguments. Linux socket I/O can use io_uring. A Unix upgrade transfers listeners and state and forwards established sessions until their clients disconnect.
- Use a distinct local release-candidate version. Each distribution records its source revision. Verify the checksums, launch the packaged binaries and link a C application against the packaged library before distribution.

## Deployment boundaries

- The official Redis Tcl results and the command-level differential tests measure different workloads. Consult the per-unit report before selecting a deployment for a particular Redis application.
- Search operates on the local worker's documents. The SSD tier covers large strings, bitmap payloads, list elements and registered extension payloads. Indexes and other collection data remain resident. Recovery rebuilds the SSD segments from a snapshot or journal.
- Stock Redis Sentinels can promote RIVET replicas. Data replication uses RVREPL between RIVET peers. An asynchronous promotion can lose an acknowledged write when another replica becomes primary. A retained cursor can cross a promotion along a shared history. A divergent branch or an expired retention window requires a new snapshot. Consumers should handle repeat delivery after an acknowledgment or checkpoint failure.
- Network-shard and quorum transactions have explicit key, image and request-size limits. Stock cluster clients can enforce a single slot before sending a command. A direct RESP connection can submit cross-owner operations. [Network shard guide](ha/SHARDING.md) · [Quorum guide](ha/README.md)
- The standalone quorum endpoint serves data commands and transactions with one dedicated password. Scripts, blocking operations, subscriptions and tenant administration use other deployment modes. Network-shard transactions use database zero and declared keys. The independent worker and multi-region failure tests ran on one physical host.
- Lua scripts run with a deadline. The EVAL debug and breakpoint helpers use Redis's ordinary execution behavior with the interactive script debugger disabled.
- Root replication covers the primary namespace. Tenant storage has separate journals and backups. Pause source writes during live migration. Native snapshots preserve linked time-series rules, Wasm catalogs and registered types. Redis RDB export supports database-zero search schemas and rejects native Wasm catalogs and registered types. Redis RDB import rejects unsupported producer-deduplication and unowned-pending stream metadata.

## External verification and publication

The Windows RC2 and RC3 executables each passed an elevated SCM lifecycle test on a second physical host. Each served RESP and RVT/1 as LocalService, recovered the acknowledged value after Restart-Service, reached Stopped and was removed from SCM. [Lifecycle check](tests/verify_windows_service.ps1) · [RC3 result](tests/results/windows-service-rc3.json) · [RC2 result](tests/results/windows-service-rc2.json). The local candidate and its verification report can be distributed independently of the previously published v0.2.0 release.
