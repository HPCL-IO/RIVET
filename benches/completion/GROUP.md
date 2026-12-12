# Full standalone server on a shared epoll group

The same static Linux executable ran the ordinary Tokio scheduler and an experimental epoll group. Both configurations executed the full RIVET connection future, including Engine, sessions, ACL checks, transaction state, blocking requests, push delivery, quotas and TLS. The group used edge-triggered direct TCP sockets and a bounded polling window. TCP_NODELAY, the 300 µs poll budget, protocol and client parameters were identical.

The executable came from `a94412802812d0ad92562f62f3d19a1f3d38e35b` and had SHA-256 `73fde10934e6f08653093c053a848525c41de51dec94b9294b626539b8079f3a`. PGO combined 129,600 verified training replies per scheduler in one LLVM profile with SHA-256 `264746ad974c4a1638a8ca09ac28ab9731c5106243c99c2e694e25460146b24f`. Each scheduler ran the repository training workload once against the same instrumented server. The group training used a launcher that set `RIVET_EXPERIMENTAL_EPOLL=1` before invoking that server. LLVM merged both raw profile directories before the single profile-use build.

The 72 samples contain 40,800,000 timed commands and 1,622,016 separately checked keys. Each scheduler ran in six alternating pairs with the [stock client and full keyspace checks](STOCK.md). The CPU-availability subset requires at least 90% on both cores at both ends of both paired measurements. In total 56 of 72 individual samples met that condition. Instructions are userspace instructions per timed command and include polling. P99 is in milliseconds. Paired columns give median throughput changes and wins. [All raw samples](../results/completion-wsl-group.json.gz)

| Depth | Command | Tokio/s | Tokio p99 | Tokio instructions | Group/s | Group p99 | Group instructions | Paired, all | Paired, available |
|---:|---|---:|---:|---:|---:|---:|---:|---|---|
| 1 | SET | 99,135 | 0.255 | 11,094 | 101,592 | 0.207 | 7,296 | +10.5% (4/6) | +16.0% (3/3) |
| 1 | GET | 76,702 | 1.659 | 11,121 | 87,553 | 1.255 | 6,798 | +18.0% (4/6) | +36.0% (2/3) |
| 16 | SET | 1,161,841 | 0.311 | 2,117 | 1,228,815 | 0.275 | 1,907 | -3.4% (3/6) | -3.4% (3/6) |
| 16 | GET | 1,481,013 | 0.227 | 1,482 | 1,457,806 | 0.243 | 1,301 | -7.3% (2/6) | -7.3% (2/6) |
| 64 | SET | 2,020,340 | 0.575 | 1,681 | 1,757,141 | 1.927 | 1,659 | +2.8% (3/6) | +6.4% (2/3) |
| 64 | GET | 2,675,752 | 0.587 | 1,102 | 3,216,471 | 0.375 | 1,031 | +7.7% (4/6) | +8.2% (4/5) |

The group improved P1 median paired throughput and reduced median p99 for both commands. The P16 GET group lost four of six pairs, all on available cores. At P64 the GET median improved and the SET throughput and latency medians showed considerable between-round variation. This supports testing the group at P1 on a quiet physical host before changing any production setting.

The group passed external tests for RESP2/3 and RVT, monitoring and client shutdown, ACL, tracking, blocking moves, process replacement with live subscriptions, TLS and mTLS rotation, transactions, replication, quotas, memory policies and snapshot restart. A dedicated test observed the accepted descriptors in the shared epoll group and verified progress of independent connections while one client consumed a large reply slowly. A subsequent scheduling guard on `acf417a3` has a separate test for admission and completion in bounded batches.

```sh
python3 benches/completion/group.py --server /path/to/rivet-server \
  --revision a94412802812d0ad92562f62f3d19a1f3d38e35b --profile /path/to/training.profdata \
  --server-cpu 4 --client-cpu 6 --output grouped.json
```

## Adaptive ownership on the same socket

Revision `85a972bf8390e89633d2d9379d840ce59582a416` starts each accepted TCP connection in the group. After four consecutive reads each contain at least four fully decoded commands, the same live connection future moves to Tokio's ordinary scheduler and the same TCP descriptor moves to its reactor. Twelve consecutive reads containing a single command return the session to the group. Reads containing incomplete commands leave the evidence unchanged. The decision uses decoded frames and does not depend on request byte length.

The Linux verifier inspects the actual kernel epoll memberships before and after both moves. Eight individually acknowledged 128 KiB writes stayed in the group. A pipeline switched the established connection to the regular reactor, then scalar reads returned it to the group. The selected database, client ID and WATCH state survived both transitions. Concurrent progress, blocked delivery, backpressure, response order, half-close and shutdown passed in single- and multi-worker configurations. The library's 43 Linux tests passed along with real-server ACL, tenant, replication, tracking, TLS/mTLS rotation, live mTLS upgrade, transaction, journal and eviction suites.

The same server executable (SHA-256 `797603586fc63adf8ede62101a689c1a4500693d476c380b574fab4b2d431d29`) ran both modes. The combined training profile had SHA-256 `326710ed9bf4f17f1b9db2f9da5cb32ee1be9c869d428e417cd859c15d2f1381`. The six alternating pairs per workload used the stock client and full keyspace readback with the same settings as above. Of 72 measurements, 41 met the 90% availability condition. All 1,622,016 verification reads passed. The different throughput medians and median paired changes reflect large variation within this run. [All raw samples](../results/completion-wsl-adaptive.json.gz)

| Depth | Command | Tokio/s | Tokio p99 | Tokio instructions | Adaptive/s | Adaptive p99 | Adaptive instructions | Paired, all | Paired, available |
|---:|---|---:|---:|---:|---:|---:|---:|---|---|
| 1 | SET | 41,529 | 2.791 | 16,885 | 31,754 | 3.983 | 9,747 | -1.0% (3/6) | +2.3% (1/2) |
| 1 | GET | 55,895 | 1.371 | 14,740 | 49,296 | 2.671 | 7,944 | +15.0% (3/6) | -18.3% (0/1) |
| 16 | SET | 354,463 | 3.671 | 2,988 | 490,818 | 2.139 | 2,643 | +4.7% (3/6) | -8.0% (0/1) |
| 16 | GET | 740,209 | 0.791 | 1,728 | 504,170 | 2.607 | 1,951 | -25.2% (2/6) | -24.1% (1/3) |
| 64 | SET | 428,377 | 8.367 | 2,076 | 1,103,958 | 1.459 | 1,797 | +54.2% (4/6) | +101.6% (3/3) |
| 64 | GET | 758,977 | 7.243 | 1,275 | 710,273 | 7.327 | 1,345 | -12.9% (3/6) | +12.4% (2/3) |

An independent observation of the kernel epoll registrations during stock traffic counted eight grouped client sockets in all 109 P1 observations. At P16 and P64, all eight established sockets had moved to Tokio in all 76 and 79 observations respectively. A one-second idle interval produced zero process CPU ticks. The adaptive owner switch worked as designed. Gains varied by command and pipeline depth, and only one complete P1 GET pair met the availability threshold. These results leave the default scheduler unchanged.

An [eight-connection socket timeline](TIMELINE.md) measures complete request/reply turns in the stock client and both ends of the standalone and direct-storage TCP paths.
