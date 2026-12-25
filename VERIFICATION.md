# Compatibility and verification

## RIVET 0.4.0-rc.4

The release binaries were built from `ec2017db`. The server behaves as in 0.4.0-rc.3. Its source differs in one documentation attribute and one feature gate, and locked dependencies received patch updates. The companion services are the native programs described [below](#rust-companion-services). The integration drivers ran against the release binaries of both platforms. [Artifact digests and passed suites](tests/results/release-ec2017db.json)

| Platform | Workspace Rust tests passed | Integration suites passed | Clippy with warnings denied |
|---|---:|---:|---|
| Linux x86-64 | 369 | 52 | Pass |
| Windows x64 | 368 | 58 | Pass |

- The Windows run compared data commands, HyperLogLog, JSON, hash field expiry, sorted sets, streams, search, time series, probabilistic types, vectors, RESP and migration with Redis 8.0.4. It also covered the quorum endpoint, plain and encrypted network shards, backup on an S3-compatible service and all four CDC destinations.
- The Linux run covered the profile-guided server, TLS rotation, live upgrades with and without mutual TLS, a Redis Sentinel election, Redis replication in both directions, the gateways and regional replication.
- The Linux server uses a new training profile with 172,800 checked operations. In 77 alternating pairs of short pipelined runs its median throughput was 1.01 times 0.4.0-rc.3 for SET and equal for GET. [Profile](tools/pgo/README.md#040-rc4-profile)

The external Redis functional matrix and the workload comparisons in this document were recorded for earlier releases and were not repeated for this one.

## RIVET 0.4.0-rc.3

The release binaries were built from `5d789a06`. Subsequent test revisions scope an unused server constant out of client-only builds, distinguish version-specific key discovery, respect the configured script deadline and wait for the initial search scan. [Artifact digests, test revisions, dependency list and comparison outputs](tests/results/release-5d789a06.json)

| Platform | Workspace Rust tests passed | Integration suites passed | Clippy with warnings denied |
|---|---:|---:|---|
| Linux x86-64 | 100 | 50 | Pass |
| Windows x64 | 99 | 34 | Pass |

The two opt-in measurements excluded from each standard test run were executed separately in release mode. Both the checked pipeline and paired vector measurement passed on both platforms. Linux also passed independent kernel, RVT/2 codec, native-only and client-only checks. The [native dependency list](tests/results/release-5d789a06.json) excludes server scripting and TLS dependencies. The Linux release used a static profile-guided build and jemalloc. The trainer validated 172,800 replies across four transports.

### Redis client coverage

The [external Redis 8.0.4 matrix](tests/results/redis-8.0.4-5d789a06.json) matched **2,288 of 2,288** reference passes, up from 2,200 in RC2. The test harness counted the intersection of passing case names within each unit, preserving duplicates. Both processes started fresh per unit. Each unit had 120 seconds. Only Rivet ran with `RIVET_REDIS_COMPAT=8.0`.

- 38 contributing units completed successfully. These include interactive redis-cli, command discovery, scripts, functions, transactions and blocking operations.
- The set unit passed 107 cases on each server, then both encountered the same missing child PID in the external harness. The harness cannot manipulate a child process owned by an external server. Later cases contribute no results.
- 54 units produced zero reference passes. They provide no coverage evidence. No failed assertion was counted as a match. The list suite reported nine ignored large-memory scenarios on the Redis side. Multi-gigabyte values are outside the Rivet limits and excluded from the pass count. The result describes this external run. It does not establish equivalence across all Redis modes.

Run from the source checkout with the Redis 8.0.4 test tree, Tcl and the corresponding Redis executables installed.

```sh
python3 tests/upstream_matrix.py --server "$RC3/rivet-server" --redis-source "$REDIS_SOURCE" \
  --scope functional --redis-compat --rivet-revision 5d789a06 --timeout 120 \
  --report /tmp/redis-804.json --logs /tmp/redis-804
```

### Additional comparisons

The 16 separate suites passed with both default settings and the 8.0 profile against each reference. Per configuration the data suites matched 9,671 replies against Redis 8.0.4 and 9,753 against 8.10.5. Additional checks covered 44 sorted-set transitions, command discovery, ACLs, tracking, Lua functions and RESP. The two data totals describe distinct reference versions. Repeating the same checks with a different configuration does not double the coverage.

The Redis 8.0.4 core binary exposed 265 root commands and 394 names including subcommands. Case-insensitive lookup found all 265 roots and 389 names on Rivet. Full root metadata was identical in 168 cases after comparing unordered flags as sets. Some metadata differs for native extensions, command options and server-specific flags. Each of GETKEYS and GETKEYSANDFLAGS matched 403 probes, including 222 key lists and 181 errors. The separate Redis distribution images also expose module commands. Their inventories differ from the core binary.

The isolated [Sentinel election](tests/verify_sentinel.py) ran three Rivet processes and three Redis Sentinels. The promoted node retained an acknowledged write, accepted a new one, acquired both replicas and retained its role after restart. Other fixtures exercised [coordinated failover](tests/verify_coordinated_failover.py), a [stock Redis follower](tests/verify_redis_psync.py), [two Redis primaries](tests/verify_redis_upstream.py), [bidirectional RDB](tests/verify_rdb.py), [listeners and large values](tests/verify_redis_limits.py), [output limits](tests/verify_output_limits.py) and [credential rotation](tests/verify_runtime_credentials.py).

### Boundaries and repeat runs

- Redis Cluster clients can use hash tags, MOVED and ASK within the configured topology. CLUSTER MEET, FORGET, REPLICATE, RESET and FAILOVER require a different cluster membership model. The standalone FAILOVER path requires a directly attached Rivet replica and durable state on both nodes. FORCE is rejected.
- External Redis upstream replication admits a bounded set of effects and a snapshot of at most 512 MiB. Input frames and transactions on that stream are limited to 16 MiB. Recovery after process restart uses a full snapshot. Arbitrary native Redis module binaries cannot be loaded.
- Redis 8.10.5 accepts a destination-only PFMERGE in COMMAND GETKEYS. Redis 8.0.4 and Rivet reject the same discovery request. The test asserts both results and checks the shared form with a source.
- The first profile run exceeded a four-second socket timeout in a deliberately nonterminating Lua write. The test now waits for the server deadline plus four seconds. The 8.10.5 reference also returned a different tag score in one run while data was being indexed. The final fixture waits for both empty indexes to finish their initial scan. Score and ordering checks are unchanged. All four reference and profile combinations passed the updated tests.

[RESP throughput, batch latency and sorted-set measurements](benches/REDIS.md) · [RVT/2 isolation and performance](benches/RVT2.md)

## RIVET 0.4.0-rc.2

Product `fcd86b83` was built on both platforms. Verification revision `16ad246d` updates only the snapshot fixture. The test opens two loopback connections before SAVE and sets a temporary writer delay so a 50 ms polling interval can observe concurrent reads on fast storage. The separate RSS measurement keeps the default writer settings. The [cluster fixture](tests/verify_cluster.py) distinguishes an invalid request without an epoch from a revision conflict with a valid epoch. [Artifact digests, integration suites, dependency list and Redis results](tests/results/release-fcd86b83.json)

| Platform | Rust tests passed | Opt-in measurements skipped | Integration suites passed | Clippy with warnings denied |
|---|---:|---:|---:|---|
| Linux x86-64 | 94 | 2 | 38 | Pass |
| Windows x64 | 93 | 2 | 29 | Pass |

The Linux build also tested the kernel, codec and dedicated executable separately. Its standalone dependency tree excludes the Redis dispatch layer, both legacy codecs, scripting runtimes and TLS stack. It includes ring for SHA-256. Both hosts ran the vector measurement separately from the normal tests. See the [protocol, cluster and vector results](benches/RVT2.md).

### Native behavior

- [Durable storage](tests/verify_native_persistence.py) covered acknowledgement after synchronization, exclusive directory ownership, abrupt process loss, reassignment of database owners, seven torn journal tails, detection of complete corrupt records, checkpoint replacement, changing history length and fault handling. An open destination file blocked checkpoint replacement on Windows during development. Repeating this test on both platforms passed after closing the old handle under the directory lock.
- [Access checks](tests/verify_native_access.py) covered revocation during an open session, policy reload failure, tenant isolation, database grants and compatibility with existing command permissions. [Shared access](tests/verify_rvt2.py) and [replication](tests/verify_rvt2_replication.py) tested visibility across protocols and followers.
- Three local primaries exercised mixed operations, simultaneous guarded commits, one feed revision for a coordinated decision, memory rejection, reads of 2, 64 and 65 items, denied and migrating keys, atomic transfer and encrypted restart. This fixture runs multiple shards in one process. It does not simulate independent host loss.
- [MIGRATE](tests/verify_migrate.py), [background rewrite](tests/verify_aof_rewrite.py), [shutdown](tests/verify_shutdown.py), [replica disconnection](tests/verify_replica_stale.py), [expiry while paused](tests/verify_pause_expiry.py) and [consumer groups](tests/verify_stream_groups.py) ran on both platforms. Linux also tested live TLS identity and trust rotation, socket handoff and a stock Redis follower.
- Four additional Linux suites checked [migration and rollback](tests/verify_migration.py) with Redis 8.0.4, [encrypted background snapshots](tests/verify_background_save.py), [regional convergence](tests/verify_regions.py) after partition and replay, and [fragmented requests](tests/verify_fragmented.py). The Windows build also passed the snapshot, regional and fragmentation checks. The last suite verified 7,804 replies on Linux and 3,902 on Windows with polling set to zero and 300 microseconds. Linux used both a small and the default TCP maximum segment size.

### Redis 8 comparisons

Both reference servers passed all 14 dedicated comparisons. Ten data suites matched **9,671 replies on Redis 8.0.4** and **9,753 on Redis 8.10.5**, including 24 HyperLogLog responses per protocol per server. Each version also passed 44 sorted-set storage transitions plus the client tracking, functions and wire suites. The approximate vector index recovered 238 of 240 exact neighbors on each reference workload.

The [93-unit Redis 8.0.4 external run](tests/results/redis-8.0.4-fcd86b83.json) matched **2,200 of 2,288 reference passes (96.15%)**. Each unit starts with fresh servers and has a 120-second timeout. The [runner](tests/upstream_matrix.py) counts matching passing names within each unit, preserving duplicate names. A unit can stop early with an error after partial success. Only 39 units produced passing reference cases. Of those, 28 matched every reference pass. The 54 units with zero reference passes contribute no evidence of compatibility. This metric covers observed names in the external test mode and cannot quantify command coverage.

| Unit | RC1 matches | RC2 matches | RC2 reference passes |
|---|---:|---:|---:|
| Scripting | 45 | 307 | 307 |
| Functions | 93 | 96 | 96 |
| Stream consumer groups | 43 | 62 | 62 |
| Streams | 77 | 82 | 82 |
| MULTI | 42 | 60 | 60 |
| Geo | 63 | 64 | 64 |
| DUMP | 5 | 13 | 13 |
| INFO KEYSIZES | 0 | 17 | 17 |
| Introspection | 2 | 29 | 39 |
| Sorted sets | 320 | 322 | 324 |

A [paired repeat of CLI and string tests](tests/results/redis-8.0.4-fcd86b83-recheck.json) used the original RC1 and RC2 server binaries in separate containers. The CLI reported 41 matches out of 51 on both servers. Earlier development builds incorrectly exposed the Rivet product release as the Redis interface version. The fixed server identifies itself as Rivet and reports 8.0.0 in the compatibility field. Both version-sensitive command hint tests passed. The string rerun reported 81 of 82 on RC1 and 80 of 82 on RC2. The 1 ms TTL boundary has varied across runs. The figures above retain the first full run on the packaged binary.

### Remaining differences in the external run

The following units account for the 88 unmatched reference passes. Some cases never ran after a previous command stopped the unit.

| Unit | Unmatched | Observed difference |
|---|---:|---|
| Tracking | 26 | The fixture relies on a SETBIT temporarily exceeding maxmemory before eviction on the next read. RIVET rejects the oversized write before publication. |
| HyperLogLog | 13 | A malformed sparse value above 32 MiB exceeds the 16 MiB frame limit and the connection closes. |
| Interactive CLI | 10 | Subscription mode and changing the diskless replication setting differ. |
| SLOWLOG | 11 | Changing masteruser at runtime stops the fixture. |
| Introspection | 10 | The configured listening port cannot be changed at runtime. |
| Latency | 6 | A script with a million SADD calls reaches the configured invocation deadline. |
| List | 4 | Blocked operation propagation, dirty counters and a list encoding transition differ. |
| Expiration | 3 | Expiration propagation and transaction boundaries differ on the Redis replica stream. |
| Sorted sets | 2 | Encoding after DEBUG RELOAD and blocked pop propagation differ. |
| Query buffer | 1 | The server grows the input allocation as bytes arrive. |
| String | 2 | The reference harness enables a trimming assertion only under jemalloc. The GETEX PXAT timing check observed 10,001 ms against a 10,000 ms upper bound. |

The set unit matched all 107 reference passes but later stopped on a fixture-only save delay. The supported Redis follower mode uses full SYNC. Native followers provide revision-based partial synchronization. See the [server limits](SERVER.md#redis-compatibility) before deployment.

## RIVET 0.4.0-rc.1

The measured production revision is `2fd7e595`. A subsequent test-only move in `e3d35627` put topology tests below the platform declarations to satisfy Windows Clippy. The distribution carries the reports and an additional cluster check. [Binary hashes, commands and test summaries](tests/results/release-2fd7e595.json)

| Platform | Rust tests passed | Opt-in measurements skipped | Integration suites passed | Clippy with warnings denied |
|---|---:|---:|---:|---|
| Linux x86-64 | 81 | 2 | 18 | Pass |
| Windows x64 | 80 | 2 | 14 | Pass |

The Linux-only CPU-list parser test accounts for the different Rust totals. The all-feature workspace and the dedicated kernel, codec, native server, client and server feature builds were checked separately on Linux. The standalone dependency graph contains no Lua, Wasm, Rustls or HTTP implementation. The dedicated build excludes the command dispatcher and both legacy codecs through Cargo features.

[Shared database tests](tests/verify_rvt2.py) checked binary interoperation among RESP2, RESP3, RVT/1 and RVT/2, guarded mutations, expiry, memory rollback, WATCH, tracking, ACL reload, client pause, forced termination, journal replay and startup without a RESP listener. [Replication](tests/verify_rvt2_replication.py) checked a live RIVET follower and stock Redis 8.0.4 follower together. [Cluster checks](tests/verify_cluster.py) exercised local and rejected cross-slot batches on three shards. [CLI checks](tests/verify_rvt2_cli.py) covered TLS, mutual TLS, untrusted certificates, invalid server names and prevention of plaintext fallback.

The [standalone test](tests/verify_native_topology.py) exercised 192 concurrent counter updates, guards, ordering, authorization and capacity limits. Linux tested two pinned workers on one real memory node and a one-CPU deployment. A deterministic topology test covers three uneven synthetic nodes. Multi-socket scaling has not been measured. See the [five-configuration protocol study and paired vector timings](benches/RVT2.md).

### Redis compatibility in the 0.4 candidate

The [initial 93-unit external run](tests/results/redis-8.0.4-2fd7e595.json) matched **1,791 of 2,288 reference passes (78.28%)** on Redis 8.0.4. The 93 reference totals were unchanged from RC5. Only 39 units produced reference passes. The count compares passing test names within each unit, including duplicate names. A passing subset can coexist with errors or early termination in the same unit. It is not a percentage of supported Redis commands.

Three units changed by one match each. The initial string failure reported a 10,001 ms remaining lifetime against a 10,000 ms upper bound. The CLI run missed the interactive empty-result assertion. Consumer-group checks include blocked-client timeouts. A separate [paired recheck](tests/results/redis-8.0.4-2fd7e595-recheck.json) ran the original RC5 binary and the new server side by side in isolated containers using the same Redis tests and timeouts. The matching test names were identical for both binaries in each repeated unit.

| Group | Redis passes | Initial RC5 | Initial 0.4 | Repeat RC5 | Repeat 0.4 |
|---|---:|---:|---:|---:|---:|
| String | 82 | 81 | 80 | 81 | 81 |
| Interactive CLI | 51 | 41 | 40 | 41 | 41 |
| Stream consumer groups | 62 | 44 | 43 | 43 | 43 |

All 13 dedicated comparison suites passed against Redis 8.0.4 and 8.10.5. The nine data suites matched 9,623 and 9,705 replies respectively. Each version also passed 44 sorted-set storage transitions. Separate tracking, functions and RESP suites ran on each version. The dedicated comparisons and the upstream matrix measure different workloads. Known gaps in the external suite remain, including scripting, blocking behavior, stream consumer groups and administrative commands.

## Official Redis functional tests

RC5 at `8ebdd540` matched **1,794 of 2,288 reference passes (78.41%)** in the same 93 Redis 8.0.4 units as RC4. This adds 1,212 matching assertions. All 93 per-unit reference totals were unchanged and no unit lost matches. [Full results and Linux server SHA-256](tests/results/redis-8.0.4-8ebdd540.json)

| Redis unit | RC4 matches | RC5 matches | Redis passes |
|---|---:|---:|---:|
| type/list | 0 | 282 | 286 |
| type/zset | 222 | 320 | 324 |
| type/set | 0 | 107 | 107 |
| type/hash | 0 | 81 | 81 |
| type/string | 19 | 81 | 82 |
| type/stream | 12 | 77 | 82 |
| type/stream-cgroups | 23 | 44 | 62 |
| functions | 13 | 93 | 96 |
| scripting | 21 | 45 | 307 |
| multi | 11 | 42 | 60 |
| tracking | 5 | 32 | 58 |
| sort | 0 | 54 | 54 |
| pubsub | 10 | 36 | 36 |
| protocol | 1 | 27 | 27 |
| scan | 4 | 25 | 25 |

The unmodified upstream Tcl runner used fresh external servers and a 120-second timeout per unit. Both isolated servers enabled diagnostic commands. RC5 uses `RIVET_ENABLE_DEBUG=1` for these tests only. The [comparison tool](tests/upstream_matrix.py) intersects passing names within each unit, including multiplicities. Of 93 units, 54 produced no reference passes, including cluster units. No score is assigned to those cases. The percentage measures this fixture only.

The 494 unmatched passes include assertions that did not run after earlier failures. The large MessagePack script reached the Lua memory ceiling. Three function tests expect a busy script after the 100 ms deadline. Client tracking encountered the stricter write memory check. Other differences include wakeup and propagation order for blocked clients, consumer group errors, introspection, command help and diagnostic counters. The set unit matched every counted case but exited with an error on the unsupported `rdb-key-save-delay` configuration. A matching assertion count alone does not imply a clean runner exit.

RC4 at `9f918891` matched **582 of 2,288 reference passes (25.44%)** across 93 Redis 8.0.4 units. The number of matches in every unit was unchanged from RC3. One initial fixture lacked the executable at `src/redis-cli`. Both servers repeated that unit using the stock 8.0.4 CLI, yielding 41 matching passes out of 51. [RC4 results by unit](tests/results/redis-8.0.4-9f918891.json) · [Release digests](tests/results/release-9f918891.json)

The RC3 Linux server at `deee0a3e` matched **582 of 2,288 reference passes (25.44%)** in 93 Redis 8.0.4 units. Its binary digest matches the server used for the six-round benchmark. [RC3 results by unit](tests/results/redis-8.0.4-deee0a3e.json) · [Release binary digests](tests/results/release-deee0a3e.json)

The shipping RC2 Linux executable at `2d200d0` produced **582 matches out of 2,288 reference passes (25.44%)** in 93 units of the stock Redis 8.0.4 Tcl runner. The per-unit report includes the SHA-256 of the tested binary. The earlier optimized build at `9429519` returned the same counts using the same fixtures and 120-second unit timeout. [RC2 per-unit results](tests/results/redis-8.0.4-2d200d0.json) · [Earlier optimized build](tests/results/redis-8.0.4-9429519.json)

The Redis 8.0.4 Tcl runner recorded **581 matching passes out of 2,287 reference passes (25.40%)** on RIVET revision `9a6b625`. The run included 93 of the 96 units in the upstream default suite. Each unit ran against a fresh stock Redis process and a fresh RIVET process. The comparison counted passing assertions with the same test name in the same unit on both servers. An early fixture failure on RIVET contributed zero for subsequent reference passes. [Per-unit results](tests/results/redis-8.0.4-9a6b625.json)

The upstream runner's external-server mode executed reference assertions in 39 units. The other 54 produced no reference passes, including all 13 cluster units. The stock `unit/type/set` fixture required a managed child PID after 107 passing assertions. One stock assertion in `integration/redis-cli` failed and was excluded from the denominator. The sorted-set unit matched 222 of 324 reference passes before RIVET rejected a replication configuration parameter. The three omitted units were `unit/violations`, `integration/corrupt-dump` and `integration/corrupt-dump-fuzzer`. Upstream maintains its module API and Sentinel test runners separately. The percentage describes the observed reference assertions in this run. The cluster-client, Sentinel, replication and module comparisons in this repository exercise separate fixtures.

The same 93 units on revision `e579006` recorded 329/2,286 (14.39%). [Previous release development run](tests/results/redis-8.0.4-e579006.json)

Revision `ced36dd` recorded 288/2,288 (12.59%). [Previous expanded run](tests/results/redis-8.0.4-ced36dd.json)

An earlier run on revision `15eb35e` recorded 235/2,038 (11.53%) in 34 selected units. Its smaller selection and shorter time limit give it a different denominator. [Earlier measurements](tests/results/redis-8.0.4-15eb35e.json)

Install the upstream Redis binaries and Tcl, check out Redis revision `0ebb3381cd146c45f4ea14d5999d257a1649221d` and create a Python environment with `redis`. Run the following on Linux, using a disposable local checkout for upstream temporary files.

```sh
python tests/upstream_matrix.py --server /path/to/rivet-server \
  --redis-source /path/to/redis-8.0.4 --redis-server /path/to/redis-server \
  --rivet-revision "$(git rev-parse HEAD)" --logs /tmp/rivet-tcl-logs \
  --report /tmp/rivet-tcl-results.json --scope functional --timeout 120
```

## Dense HyperLogLog

The [paired benchmark](tests/bench_hll.py) populates eight dense HyperLogLogs with 8,192 input values each. It alternates the order of scalar and vectorized execution for six pairs in a single process on each host. A TCP client sends batches of 16 PFCOUNT commands. Each sample warms up for five batches, then measures 1,600 requests. Every response was checked against the same cardinality estimate of 64,771.

| Host and RC5 binary | Scalar requests/s | SSSE3 requests/s | Median ratio |
|---|---:|---:|---:|
| Ryzen 9 7945HX, Windows x64 | 7,224.75 | 51,128.25 | 7.08× |
| Ryzen AI Max+ 395, Linux amd64 under WSL2 | 7,473.55 | 48,880.65 | 6.54× |

Use `python tests/bench_hll.py --server /path/to/rivet-server` on an SSSE3 host. Each ratio compares medians from one binary with only the decoder setting changed. These figures apply to multi-key dense counts. They do not measure a lead over another server. The two hosts ran different operating systems. [All paired samples and binary hashes](tests/results/release-8ebdd540.json)

## List position revisions

In isolated two-CPU development builds the [list revision check](tests/verify_list_revisions.py) issued 1,536 LPUSH operations with distinct values. Individual elapsed times in milliseconds were 2,059.5 / 2,090.7 / 2,350.5 before range storage and 538.0 / 501.4 / 461.3 afterwards. The median improved by 4.17×. Repeating a single value yielded 507.9 / 462.1 / 456.6 and 528.7 / 454.2 / 463.5 respectively, a 0.3% increase in median time. The test checks 240 model updates and six full snapshots. This comparison isolates a development change. It is separate from the packaged server measurements.

## Workload comparisons

The same RC4 Linux executable ran on two physical computers with identical peer executables and load generator. The one-client comparison covered 244,800,000 timed commands in 216 fresh server processes. The six workloads on each host used a dedicated server CPU, a separate client CPU, eight connections and six balanced rounds. A 300 µs polling budget was enabled explicitly for RIVET. The 7945HX used the inherited WSL2 network route. The Max+ 395 used an isolated Podman loopback network. Each comparison uses peers on the same host.

RC4 had the highest median throughput in all 12 cases. The 20% throughput threshold was met in three of six cases on the 7945HX and four of six on the Max+ 395. For each case, the median of RC4's six p99 measurements was 23.3% to 61.5% lower than the **lowest** peer median p99, selected independently of throughput. With pipelines, the client measures time to the first readable response. [7945HX data](benches/RYZEN_RC4.md) · [Max+ 395 data](benches/RYZEN_395.md)

```sh
python tools/check_ryzen_matrix.py --release tests/results/release-9f918891.json \
  --prefix benches/results/ryzen-7945hx/rc4-9f918891 \
  --second-prefix benches/results/ryzen-395/rc4-9f918891 --latency
```

Add `--require-target` to make a result below 20% in any workload exit with status 1. The [four-process control](benches/completion/RYZEN_INDEPENDENT_CLIENTS.md) used a different load shape on private loopback. At depth one on the 7945HX, RC4 delivered 92,399 SET/s and 97,332 GET/s, respectively 6.0% and 2.7% below Redis. The extra load processes changed the distribution of work between server and clients.

The RC3 comparison on a second physical host used 122.4 million timed requests, six balanced rounds and eight connections per server. The dedicated RC3 configuration ranked first in each command and pipeline combination. Relative to the fastest peer median, the SET/GET margins were 18.3%/22.2% at depth one, 16.1%/34.9% at depth 16 and 19.4%/17.4% at depth 64. Two of the six margins exceeded the 20% target. During these runs RC3 consumed 98–100% of a CPU. A separate comparison covered the default zero polling budget and sparse traffic. [RC3 rates, latency, CPU, RSS and raw samples](benches/RYZEN_RC3.md)

The [independent depth-one check](benches/completion/RYZEN_CEILING.md) verified the entire data set after each sample. A minimal epoll implementation on the embedded C API was 0.9% faster for SET and 1.8% faster for GET than the full server in that check. The [changing-payload test](benches/results/profile-deee0a3e/verified-rc3.json) verified all 65,536 keys in the shipping server after each of four writes per key. Peak RSS reached 51.72 MiB.

The earlier Intel release comparison measured 71 million requests over 55 server runs on one WSL2 host. At pipeline depth 16, RC2 reached 474,834 SET/s and 776,398 GET/s, 2.32× and 2.78× the respective RC1 medians. Its server CPU time across the two operations fell from 4.125 to 1.675 microseconds per request. At depth one, RC2's GET median reached 108,519/s versus Redis's 105,764/s, with overlapping ranges. With 64 outstanding requests per connection, RC2 reached 388,224 SET/s and 821,071 GET/s. [All five servers, round-by-round data and latency](benches/RESP_PERFORMANCE.md)

Callgrind counted the server's userspace instructions for 20,000 SET requests and a separate 20,000 GET requests. The symbolized copy of each build had the same machine code as its shipping executable. The RC2 Linux server executes 70.8% fewer instructions per SET and 64.4% fewer per GET than RC1 in this workload. [Callgrind data and reproduction](benches/PROFILING.md)

| Linux server | Instructions per SET | Instructions per GET |
| --- | ---: | ---: |
| RC1, standard build | 13,374 | 7,700 |
| RC2, standard build | 5,303 | 3,801 |
| RC2, shipping profile-guided build | 3,907 | 2,738 |
| RC3, shipping profile-guided build | 1,756 | 1,084 |
| RC4, shipping profile-guided build | 1,771 | 1,087 |

The compiler training run used 129,600 verified responses across 15 commands and three wire protocols. On the intermediate `5c5d4c0` revision, the median pipelined P16 SET rate rose from 210,927 to 365,512 requests/s with profile feedback. GET rose from 428,272 to 500,107. Median P16 GET p99 also increased from 0.663 to 1.287 ms. At depth one, the two paired runs disagreed on the faster build. [Compiler experiments](benches/PROFILING.md#profile-guided-optimization-trial)

The Windows comparison used a single response-validating client for both RESP2 and RVT/1. The ordinary MSVC server shipped in RC2. A separate comparison tested compiler profile feedback with the same source revision, target and client. Native GET at depth 64 improved in one pair and regressed in the other. [Windows RC1 versus RC2](SERVER.md#windows-wire-protocols) · [Windows compiler trial and raw samples](benches/WINDOWS_PGO.md)

### Earlier benchmark configurations

The earlier 0.3.0-rc.1 comparison ran on WSL2 with the server pinned to CPU 0 and the Redis benchmark client pinned to CPU 1. These logical CPUs share one physical core on the test host. Each of three runs issued one million requests per operation using eight connections, a pipeline depth of 16, 1,024 warm keys and 64-byte values. The table gives the median requests per second. The report records individual latencies, image identifiers and the SHA-256 of the measured executable. [Release candidate measurements](benches/results/resp-9a6b625.json) · [Reproduction instructions](SERVER.md#standalone-server-comparison)

| Server | SET/s | GET/s |
| --- | ---: | ---: |
| RIVET `9a6b625` | 187,441 | 269,107 |
| Redis 8.10.5 | 438,020 | 576,037 |
| Valkey 9.0.1 | 213,721 | 271,444 |
| Dragonfly 1.34.1 | 354,359 | 267,594 |

An earlier four-server RESP benchmark used eight clients, a pipeline depth of 16, 1,024 warm keys and 64-byte values. Each run measured 100,000 requests. The three-run medians correspond to the recorded server versions, CPU allocation and local WSL2 environment. [Raw runs and environment](benches/results/resp-9da1aa1.json) · [Benchmark driver](tools/compare_servers.py)

The repeated run on revision `e579006` measured the following median requests per second with the same workload. Other builds and verification jobs shared the host during the run. [Raw repeated run](benches/results/resp-e579006.json)

| Server | SET/s | GET/s |
| --- | ---: | ---: |
| RIVET | 116,414 | 179,211 |
| Redis 8.10.5 | 343,643 | 344,828 |
| Valkey 9.0.1 | 340,136 | 462,963 |
| Dragonfly 1.34.1 | 134,409 | 213,220 |

## Redis command comparisons

RC5 at `8ebdd540` passed 13 suites each against Redis 8.0.4 and 8.10.5. Nine of these compared 9,623 and 9,705 data replies respectively. Each version also contributed 44 sorted-set encoding checks. Separate suites covered tracking, RESP and function interchange. HNSW retrieved 238 of 240 exact neighbors on each version. [Release hashes, counts and command results](tests/results/release-8ebdd540.json)

Linux and Windows each passed 66 workspace tests and Clippy with all features and targets. One opt-in measurement was ignored on each. Linux passed ten standalone integration checks including a stock Redis follower and 37 compact collection comparisons. Windows passed nine integration checks. Both hosts exercised journal enablement with a stale snapshot, an explicit reload, a forced restart, a durable disable and a second forced restart.

The RC4 Linux server passed all 13 reference suites on both Redis 8.0.4 and 8.10.5. The nine data suites matched 9,623 and 9,705 replies respectively, with 44 additional sorted-set encoding comparisons per reference. HNSW returned 238 of 240 exact neighbors on each. [Command counts and suite output](tests/results/data-9f918891.json)

Both RC4 targets passed 59 Rust tests and Clippy. The opt-in pipeline timing experiment runs separately. Each server, CLI and static library matched a second build byte for byte. The Windows server passed 25 integration scenarios, a LocalService lifecycle and a two-host recovery test. Linux passed eight standalone scenarios alongside the reference suites. [Release checks and hashes](tests/results/release-9f918891.json) · [Windows service](tests/results/windows-service-rc4.json) · [Two-host recovery](#two-host-windows-replication)

The [TCP fragmentation test](tests/verify_fragmented.py) sends a complete command followed by each possible nonempty partial prefix of a binary GET or SET. The client waits for the first reply before sending the rest. It compares every reply at multiple depths and checks that a write half-close after 33 complete requests and an incomplete final SET returns exactly 33 replies. With polling disabled and enabled, RESP2, RESP3 and RVT/1 returned 3,902 checked replies on Windows. Linux returned 7,804 including an additional run with a 1,448-byte TCP segment limit.

```sh
python tests/verify_fragmented.py /path/to/rivet-server
```

## Earlier release checks

The RC3 Linux server matched 9,623 replies on Redis 8.0.4 and 9,705 on 8.10.5. An additional 44 sorted-set encoding comparisons passed on each version. The HNSW test matched 238 of 240 exact neighbors on each. The 13 suites per version also exercised tracking, functions and RESP. These command counts and the upstream Tcl assertion counts use separate denominators. [All suites and counts](tests/results/data-deee0a3e.json)

Each operating system passed 52 Rust tests and Clippy with all features and targets. The deterministic Windows release passed 25 integration scenarios plus a Windows service restart under LocalService. The profile-guided Linux release passed eight standalone integration scenarios alongside the reference checks. The two builds of each platform matched across the server, CLI and static library. [Checks and artifact digests](tests/results/release-deee0a3e.json) · [RC3 service lifecycle](tests/results/windows-service-rc3.json)

The earlier Windows server at `2d200d0` matched 9,623 replies against Redis 8.0.4 and 9,705 against Redis 8.10.5. The nine data suites included collections, streams, hash-field expiration, JSON, time series, probabilistic types, vector sets and indexed search. A separate 44 comparisons on each version covered sorted-set encoding thresholds, rollback, replication and configuration recovery. The HNSW fixture returned 238 of the 240 exact nearest neighbors on both runs. [Final counts by family](tests/results/data-2d200d0.json) · [Earlier optimized run](tests/results/data-5c5d4c0.json) · [Previous release candidate](tests/results/data-9a6b625.json)

The RC2 Windows and Linux workspaces passed 35 Rust tests per platform and Clippy with all features and targets. The packaged Windows executable passed 25 integration scenarios. The profile-guided Linux executable passed seven covering administration, journaling, transactions, memory limits, Lua functions, ACLs and Wasm triggers. Two deterministic tests reproduced a lost expiration event in the previous implementation. Both passed on RC2, and the Windows trigger integration passed five independent repeats. [Release checks and binary hashes](tests/results/release-2d200d0.json)

## Forkless snapshot memory

On Linux, an encrypted background snapshot captured 128 MiB of string payloads while clients continued to write. The server RSS before the save was 233,356 KiB. The process high-water mark after the save was 233,560 KiB, an increase of 204 KiB. Restoring the file recovered the pre-write values in both databases. The measurement covers the specified workload and its small set of concurrent changes. Run `tests/verify_background_save.py --server <binary> --rss-report memory.json` on Linux to repeat it. [Memory measurement](tests/results/encrypted-snapshot-188ef4c.json)

## Rust companion services

On 2026-12-19 the quorum endpoint, network shards, regional replication, HTTP and gRPC gateway, memcached gateway, migration, backup, change data capture, upgrade supervisor and Kubernetes operator became native Rust programs. They keep their flags, environment variables, wire replies, etcd records, SQLite volumes, S3 manifests and checkpoints. The existing drivers changed only how they start each program.

- On Windows, the [quorum](tests/verify_quorum.py) fixture partitioned a three-member etcd group. The [network shard](tests/verify_host_shards.py) fixture passed with plain and encrypted volumes. The [regional](tests/verify_regions.py), [memcached](tests/verify_memcached.py), [HTTP and gRPC](tests/verify_gateway.py), [change data capture](tests/verify_cdc.py) and [backup](tests/verify_backup.py) drivers passed. CDC covered webhook, PostgreSQL, Kafka and NATS sinks, and the backup used an S3-compatible service with conditional creation. [Migration](tests/verify_migration.py), [search migration](tests/verify_search_migration.py), [time series](tests/verify_series.py), probabilistic and vector transfers passed against Redis 8.0.4.
- On Linux, [live upgrade](tests/verify_handoff.py) passed with and without mutual TLS. The memcached, gateway and regional drivers also passed. The [Kubernetes](tests/verify_kubernetes.py) fixture passed on kind with Kubernetes v1.36.1, including a refusal to adopt a Service owned by another object.
- In side-by-side runs with the previous implementations:
  - CDC produced identical event IDs and webhook bodies.
  - Backup produced identical manifests, and each version restored the other's backups.
  - Memcached replies were byte-identical over 270 exchanges.
  - Shard volumes and etcd records stayed readable when the old and new services took turns.
- The workspace passed formatting and Clippy with warnings denied. 368 tests passed on Windows and 369 on Linux.

The Kafka sink waits for all in-sync replicas but has no idempotent producer. A retry after a lost acknowledgement can repeat a record, so consumers deduplicate by event ID.

## Independent integration checks

The 0.3.0-rc.1 Windows and Linux Rust workspaces each passed 26 tests. Clippy completed on both platforms. All 25 Windows integration scenarios passed across the initial run and the repeat. The first memcached run encountered a temporary log cleanup error. Both memcached and the browser gateway passed after the test harness waited for the Windows child processes to exit.

The Kubernetes, quorum, regional and Sentinel fixtures ran separate processes or containers on one physical host. A separate [replication fixture](#two-host-windows-replication) used two physical hosts. Kubernetes v1.36.1 recovered the primary volume after pod replacement, reconciled three instances, required mutual TLS on the replication link and retained three persistent volumes after resource deletion. Three stock Redis Sentinels elected a new RIVET primary while four external sinks resumed their existing change-stream checkpoints. The Linux OCI distribution restored a saved value when started in a new read-only, unprivileged container with the same volume.

The following tests start processes on private endpoints. Tests with a reference port or external service need disposable data. The scripts accept `--help`.

| Area | What the tests observe | Reproduction |
| --- | --- | --- |
| Data types and migration | Compare replies with stock Redis, import and re-export Redis dumps, recover vector and text indexes after restart | [Collections](tests/verify_data.py) · [Streams](tests/verify_streams.py) · [Vectors](tests/verify_vectors.py) · [Search migration](tests/verify_search_migration.py) |
| Recovery and storage | Recover after abrupt termination under three fsync policies. Restore incremental S3 backups by revision. Read spilled payloads across restart, replication and encrypted segments | [Journal](tests/verify_journal.py) · [Backup](tests/verify_backup.py) · [SSD tier](tests/verify_tier.py) |
| Replication and events | Exercise delayed and interrupted links, promotion by three stock Sentinels, and cursor-based delivery to real Kafka, NATS, PostgreSQL and HTTP endpoints | [Replication](tests/verify_replication.py) · [Sentinel](tests/verify_sentinel.py) · [CDC sinks](tests/verify_cdc.py) |
| Cluster and quorum | Check slot moves with an ordinary Redis Cluster client, guarded transactions after restart, and acknowledged writes after a Raft leader failure or partition | [Local workers](tests/verify_cluster.py) · [Network shards](tests/verify_host_shards.py) · [Quorum](tests/verify_quorum.py) |
| Application consistency | Concurrent clients compete for a lease, attempt fenced writes and roll back transactions. Three regional replicas accept independent writes during a partition and merge after reconnection | [Transaction histories](tests/verify_transactions.py) · [Regional replication](tests/verify_regions.py) |
| Embedded library and protocols | Replay fixed-seed mixed operations, split valid request frames at different byte boundaries, check parser limits and exercise the C and language bindings | [Simulation](src/server/simulation.rs) / [Concurrency](tests/consistency.rs) · [Parsers](tests/protocol_fuzz.rs) · [Clients](tests/verify_bindings.py) · [C ABI](tests/bindings/c_api.c) |
| Gateways and operations | Compare all three memcached TCP dialects, resume a WebSocket cursor, check native spans and keep existing sessions through Linux process replacement and rollback | [Memcached](tests/verify_memcached.py) · [HTTP and gRPC](tests/verify_gateway.py) · [Telemetry](tests/verify_observability.py) · [Live upgrade](tests/verify_handoff.py) |
| Deployment | Roll out a primary and two replicas with mutual TLS in Kubernetes and restore persistent data after pod replacement. The Windows service check installs, starts, stops and removes a temporary service and requires an administrator | [Kubernetes](tests/verify_kubernetes.py) · [Windows SCM](tests/verify_windows_service.ps1) · [Package verification](RELEASING.md) |

The [server guide](SERVER.md), [network shard guide](ha/SHARDING.md) and [quorum guide](ha/README.md) specify command coverage, retention windows and transaction size limits for each deployment mode.


## Source revisions for earlier measurements

Image tags and raw reports retain the identifiers used on the test host. The corresponding commits below have identical Git trees and are present in the delivery history.

| Measurement | Test host revision | Checkout |
| --- | --- | --- |
| Earlier comparison with 93 upstream units | `ced36dd` | `f81f2a95` |
| Data comparisons, upstream tests and repeated workload | `e579006` | `cd2d72c2` |
| Encrypted snapshot server and measurement script | `188ef4c`, `ae96b4a` | `7f970173`, `3b3966f2` |
| Three Sentinels, four CDC destinations and network-shard transactions | `4f5d0bb` | `0f7f6251` |

## Two-host Windows replication

The two-host fixture runs the same Windows executable on both computers. It requires Python with redis-py, a working noninteractive OpenSSH alias for the second Windows host, and an existing trusted SSH host key. Both servers bind to loopback in new temporary directories. One SSH forward carries client commands to the second computer. A separate reverse forward carries the replication stream so the test can interrupt it independently.

```powershell
python tests/verify_cross_host.py --server path/to/rivet-server.exe --ssh-host second-host --output result.json
```

The RC3 and RC4 runs each verified 96 binary keys on both hosts, DB 3 and an absolute expiry. A disconnected follower timed out on a guarded revision read, caught up with one partial synchronization, and acknowledged persistence on both machines. After forced termination it recovered the values from its journal while the replication tunnel remained closed. The fixture promoted the recovered node, made the former primary follow it and checked durable acknowledgements in the new direction. Its JSON records the executable digest, revision offsets and cleanup outcome. [RC3 evidence](tests/results/cross-host-windows-rc3.json) and [RC4 evidence](tests/results/cross-host-windows-rc4.json)
