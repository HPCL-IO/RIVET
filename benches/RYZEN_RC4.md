# Standalone RC4 and RC2 on Ryzen 9 7945HX

The RC4 server from 9f918891aa60098fdc27d937b22de0d45d9ff438 used `TOKIO_WORKER_THREADS=1` and `RIVET_NETWORK_POLL_US=300` on its dedicated core. The archived RC2 server used its shipped defaults. The three competitors supplied four configurations at each pipeline depth. Six balanced rounds measured 122,400,000 timed requests in fresh server processes.

Each participant occupied every position once at each depth. The balanced order also placed every distinct ordered pair of participants in consecutive positions exactly once. The primary comparison is the candidate median divided by the highest peer median in the same workload. A second comparison finds the fastest peer within each individual round. The 20% target was registered before these runs.

| Depth | Command | Candidate/s | Best peer/s | Change in medians | Paired changes, min–max | Paired rounds ≥20% |
|---:|---|---:|---:|---:|---:|---:|
| 1 | SET | 43,145 | 36,356 (Dragonfly 1.34.1) | +18.7% | +4.0% to +20.6% | 1/6 |
| 1 | GET | 42,938 | 35,949 (Dragonfly 1.34.1) | +19.4% | +9.9% to +23.0% | 2/6 |
| 16 | SET | 563,406 | 479,508 (Redis, 100 Hz) | +17.5% | +9.3% to +17.9% | 0/6 |
| 16 | GET | 679,900 | 515,997 (Redis 8.10.5) | +31.8% | +25.6% to +34.0% | 6/6 |
| 64 | SET | 1,531,508 | 1,213,670 (Redis 8.10.5) | +26.2% | +19.0% to +34.5% | 5/6 |
| 64 | GET | 1,595,327 | 1,323,429 (Redis 8.10.5) | +20.5% | +8.9% to +29.7% | 2/6 |

The ratio-of-medians criterion was met in 3 of the six command/workload combinations. Each latency entry below is the median of six per-run p99 values. At pipeline depths above one, Redis Benchmark assigns the time to the first readable response of a batch to the replies in that batch. The brackets show the lowest and highest measured throughput. CPU is process user plus system time divided by wall time.

The server and client ran on guest CPUs 4 and 6, which the WSL2 guest reports as separate physical core IDs. Every server had the same 8 GiB virtual-address-space limit. The 8-connection workload ran inside Ubuntu 22.04.3 on Windows 11 Pro with the Turbo host power plan. The RC2 release, Redis, Valkey and Dragonfly build provenance and the selection of peer settings are recorded in the accompanying benchmark report. [Runtime and peers](RESP_RYZEN.md)

## Depth 1 · 65,536 keys · 256 bytes

Each round measured 200,000 SET and 200,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/rc4-9f918891-p1.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 37,139 [32,573–38,632] | 0.359 | 50% / 50% | 36,371 [31,928–37,502] | 0.363 | 48% / 50% |
| RIVET 9f918891 | 43,145 [38,700–43,802] | 0.279 | 100% / 59% | 42,938 [39,761–44,474] | 0.275 | 100% / 59% |
| Redis 8.10.5 | 34,345 [32,129–37,223] | 0.399 | 40% / 46% | 34,432 [30,488–36,304] | 0.391 | 40% / 46% |
| Valkey 9.0.1 | 35,521 [31,153–37,714] | 0.391 | 42% / 47% | 34,185 [33,261–34,904] | 0.391 | 40% / 46% |
| Dragonfly 1.34.1 | 36,356 [32,295–38,850] | 0.379 | 52% / 49% | 35,949 [31,913–38,344] | 0.367 | 51% / 50% |
| Dragonfly, epoll 300 µs | 35,490 [32,196–38,395] | 0.371 | 53% / 49% | 35,893 [32,315–38,484] | 0.375 | 51% / 49% |

## Depth 16 · 1,024 keys · 64 bytes

Each round measured 1,000,000 SET and 1,000,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/rc4-9f918891-p16.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 471,948 [458,716–487,567] | 0.455 | 75% / 53% | 557,331 [533,903–575,043] | 0.379 | 63% / 53% |
| RIVET 9f918891 | 563,406 [532,765–578,369] | 0.343 | 99% / 62% | 679,900 [652,316–690,608] | 0.287 | 100% / 63% |
| Redis 8.10.5 | 476,197 [458,716–498,256] | 0.447 | 64% / 49% | 515,997 [497,265–526,316] | 0.455 | 50% / 46% |
| Valkey 9.0.1 | 465,012 [455,166–500,250] | 0.479 | 68% / 49% | 495,674 [474,834–522,193] | 0.487 | 51% / 45% |
| Dragonfly 1.34.1 | 366,370 [333,890–381,679] | 0.739 | 78% / 40% | 373,065 [348,554–405,022] | 0.715 | 73% / 36% |
| Redis, 100 Hz | 479,508 [468,165–496,771] | 0.459 | 66% / 50% | 510,636 [482,160–532,481] | 0.463 | 50% / 46% |

## Depth 64 · 1,024 keys · 64 bytes

Each round measured 500,000 SET and 500,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/rc4-9f918891-p64.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 1,056,032 [1,033,091–1,131,294] | 0.807 | 93% / 61% | 1,219,551 [1,165,501–1,222,543] | 0.675 | 82% / 64% |
| RIVET 9f918891 | 1,531,508 [1,483,774–1,582,348] | 0.451 | 97% / 68% | 1,595,327 [1,538,560–1,766,813] | 0.451 | 100% / 76% |
| Redis 8.10.5 | 1,213,670 [1,157,482–1,246,963] | 0.763 | 83% / 47% | 1,323,429 [1,272,285–1,412,520] | 0.655 | 76% / 59% |
| Valkey 9.0.1 | 1,092,967 [1,028,872–1,207,807] | 0.895 | 85% / 44% | 1,218,164 [1,184,910–1,278,793] | 0.763 | 78% / 58% |
| Dragonfly 1.34.1 | 674,772 [650,237–732,111] | 1.423 | 86% / 24% | 839,674 [826,489–892,914] | 1.183 | 93% / 43% |
| Redis, 100 Hz | 1,163,022 [1,118,640–1,246,963] | 0.799 | 84% / 47% | 1,297,120 [1,199,118–1,362,420] | 0.691 | 73% / 60% |

## Host observations

To reproduce the summary from the individual timings and check each executable against the release digest, run the command below at the distribution root. The optional `--require-target` flag reports failure when any median misses the registered 20% threshold. [Checker](../tools/check_ryzen_matrix.py) · [Release digest](../tests/results/release-9f918891.json)

```sh
python tools/check_ryzen_matrix.py --prefix benches/results/ryzen-7945hx/rc4-9f918891 --release tests/results/release-9f918891.json
```

The benchmark window ran from 2026-12-12T11:44:09+00:00 through 2026-12-12T11:55:25+00:00. Windows Performance Data Helper supplied 134 host-wide observations within the window at five-second intervals, with additional samples around startup and shutdown in the raw file. The Windows frequency counter reports a nominal clock. Processor Performance measures delivered performance relative to nominal across the host. These host-wide values cannot isolate the instantaneous frequency of a guest CPU. [Raw Windows samples](results/ryzen-7945hx/rc4-9f918891-host.jsonl)

| Windows host counter | Minimum | Median | Maximum |
|---|---:|---:|---:|
| % processor performance | 149.76 | 157.55 | 182.77 |
| processor frequency | 2,501.00 | 2,501.00 | 2,501.00 |
| % processor utility | 28.82 | 46.19 | 111.27 |
| processor queue length | 0.00 | 0.00 | 1.00 |

Linux one-minute load ranged from 1.16 to 2.25 (median 1.70). The guest recorded 0 steal ticks on the server vCPU and 0 on the client vCPU across all timed commands. Hyper-V controls physical scheduling. The guest steal counter alone cannot establish exclusive physical CPU access.

The candidate server SHA-256 is 05e7e573d0a1f917626800c13068445ff4534fa60e7d313de3f83bf4e2d08f70. This run used the inherited WSL network route to 127.0.0.1 through the virtual loopback0 interface. [Route and TCP segment sizes](RYZEN_LOOPBACK.md) [Driver](../tools/compare_linux_processes.py)
