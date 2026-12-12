# Standalone RC3 and RC2 on Ryzen 9 7945HX

Release candidate RC3 (deee0a3e) ran with TOKIO_WORKER_THREADS=1 and RIVET_NETWORK_POLL_US=300, allocating a dedicated reactor core with a 300 µs bounded poll interval against the archived RC2 and four peer configurations in each workload. The six-round matrix contains 122,400,000 timed requests and retained all complete samples. The release executable and the archived RC2 ran from their measured binary images in fresh processes. RC2 used its shipped defaults. RC3 defaults to a zero polling budget; a separate matched comparison below measures that configuration.

Each participant occupied every position once at each depth. The balanced order also placed every distinct ordered pair of participants in consecutive positions exactly once. The primary comparison is the candidate median divided by the highest peer median in the same workload. A second comparison finds the fastest peer within each individual round. The 20% target was registered before these runs.

| Depth | Command | Candidate/s | Best peer/s | Change in medians | Paired changes, min–max | Paired rounds ≥20% |
|---:|---|---:|---:|---:|---:|---:|
| 1 | SET | 44,214 | 37,360 (Dragonfly, epoll 300 µs) | +18.3% | +13.0% to +18.2% | 0/6 |
| 1 | GET | 44,307 | 36,255 (Dragonfly 1.34.1) | +22.2% | +14.6% to +23.0% | 2/6 |
| 16 | SET | 547,345 | 471,319 (Redis 8.10.5) | +16.1% | +9.2% to +17.2% | 0/6 |
| 16 | GET | 662,971 | 491,280 (Redis 8.10.5) | +34.9% | +24.5% to +38.4% | 6/6 |
| 64 | SET | 1,490,423 | 1,248,521 (Redis 8.10.5) | +19.4% | +12.7% to +23.9% | 3/6 |
| 64 | GET | 1,579,873 | 1,345,971 (Redis, 100 Hz) | +17.4% | +11.0% to +22.4% | 2/6 |

The ratio-of-medians criterion was met in 2 of the six command/workload combinations. Each latency entry below is the median of six per-run p99 values. At pipeline depths above one, Redis Benchmark assigns the time to the first readable response of a batch to the replies in that batch. The brackets show the lowest and highest measured throughput. CPU is process user plus system time divided by wall time.

The server and client ran on guest CPUs 4 and 6, which the WSL2 guest reports as separate physical core IDs. Every server had the same 8 GiB virtual-address-space limit. The 8-connection workload ran inside Ubuntu 22.04.3 on Windows 11 Pro with the Turbo host power plan. The RC2 release, Redis, Valkey and Dragonfly build provenance and the selection of peer settings are recorded in the accompanying benchmark report. [Runtime and peers](RESP_RYZEN.md)

## Recompute the comparison

Run `python tools/check_ryzen_matrix.py` at the distribution root. It reads all 216 timed intervals from the three JSON files below and compares the candidate digest with the Linux release report. It verifies the workload parameters, individual sample order, balanced positions, CPU assignments, peer settings, key counts and consistent binary identities. Add `--require-target` to return a failing exit status if any median ratio is below 1.20. The RC3 data passes validation and reaches the threshold in two cases. [Recalculation script](../tools/check_ryzen_matrix.py) · [Release report](../tests/results/release-deee0a3e.json)

## Depth 1 · 65,536 keys · 256 bytes

Each round measured 200,000 SET and 200,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight values on an independent connection after the timed SET and GET pair. [All six rounds](results/ryzen-7945hx/rc3-deee0a3e-p1.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 37,668 [37,113–40,177] | 0.359 | 49% / 52% | 37,334 [36,543–39,643] | 0.347 | 47% / 50% |
| RIVET deee0a3e | 44,214 [41,964–44,893] | 0.271 | 100% / 60% | 44,307 [42,526–45,882] | 0.271 | 100% / 60% |
| Redis 8.10.5 | 35,939 [33,881–37,140] | 0.383 | 42% / 47% | 35,540 [33,223–37,223] | 0.387 | 40% / 46% |
| Valkey 9.0.1 | 35,418 [33,767–38,168] | 0.383 | 41% / 47% | 33,843 [31,969–35,619] | 0.403 | 39% / 45% |
| Dragonfly 1.34.1 | 36,546 [34,370–38,752] | 0.383 | 50% / 50% | 36,255 [35,721–38,573] | 0.371 | 51% / 49% |
| Dragonfly, epoll 300 µs | 37,360 [35,746–38,911] | 0.371 | 50% / 50% | 36,053 [34,783–37,334] | 0.387 | 49% / 48% |

## Depth 16 · 1,024 keys · 64 bytes

Each round measured 1,000,000 SET and 1,000,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight values on an independent connection after the timed SET and GET pair. [All six rounds](results/ryzen-7945hx/rc3-deee0a3e-p16.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 470,152 [465,116–477,783] | 0.451 | 74% / 54% | 535,332 [530,786–599,880] | 0.387 | 64% / 53% |
| RIVET deee0a3e | 547,345 [534,759–581,058] | 0.339 | 100% / 63% | 662,971 [651,042–708,717] | 0.287 | 99% / 63% |
| Redis 8.10.5 | 471,319 [462,535–497,018] | 0.463 | 65% / 50% | 491,280 [443,066–502,765] | 0.475 | 48% / 44% |
| Valkey 9.0.1 | 468,056 [466,200–477,783] | 0.479 | 68% / 49% | 483,795 [471,921–569,476] | 0.475 | 50% / 44% |
| Dragonfly 1.34.1 | 354,433 [340,483–387,597] | 0.755 | 76% / 38% | 363,575 [346,981–393,856] | 0.743 | 71% / 35% |
| Redis, 100 Hz | 470,489 [462,107–531,915] | 0.475 | 65% / 50% | 486,851 [472,367–516,262] | 0.467 | 50% / 45% |

## Depth 64 · 1,024 keys · 64 bytes

Each round measured 500,000 SET and 500,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight values on an independent connection after the timed SET and GET pair. [All six rounds](results/ryzen-7945hx/rc3-deee0a3e-p64.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 1,097,727 [1,094,162–1,126,198] | 0.783 | 93% / 59% | 1,179,642 [1,103,753–1,231,527] | 0.651 | 79% / 60% |
| RIVET deee0a3e | 1,490,423 [1,445,179–1,515,248] | 0.471 | 98% / 69% | 1,579,873 [1,488,190–1,602,667] | 0.475 | 100% / 71% |
| Redis 8.10.5 | 1,248,521 [1,222,572–1,282,133] | 0.755 | 84% / 47% | 1,305,524 [1,288,680–1,336,976] | 0.691 | 74% / 59% |
| Valkey 9.0.1 | 1,148,253 [1,108,718–1,199,118] | 0.887 | 85% / 42% | 1,243,809 [1,222,572–1,312,412] | 0.727 | 76% / 56% |
| Dragonfly 1.34.1 | 665,402 [584,150–741,887] | 1.483 | 84% / 24% | 869,002 [819,725–892,904] | 1.147 | 94% / 44% |
| Redis, 100 Hz | 1,210,766 [1,193,394–1,243,861] | 0.783 | 84% / 46% | 1,345,971 [1,259,526–1,385,055] | 0.659 | 74% / 59% |

## Host observations

The benchmark window ran from 2026-12-12T09:53:27+00:00 through 2026-12-12T10:04:31+00:00. Windows Performance Data Helper supplied 132 host-wide observations within the window at five-second intervals, with additional samples around startup and shutdown in the raw file. The Windows frequency counter reports a nominal clock. Processor Performance measures delivered performance relative to nominal across the host. These host-wide values cannot isolate the instantaneous frequency of a guest CPU. [Raw Windows samples](results/ryzen-7945hx/rc3-deee0a3e-host.jsonl)

| Windows host counter | Minimum | Median | Maximum |
|---|---:|---:|---:|
| % processor performance | 0.00 | 154.27 | 167.32 |
| processor frequency | 2,501.00 | 2,501.00 | 2,501.00 |
| % processor utility | 23.04 | 43.39 | 58.26 |
| processor queue length | 0.00 | 0.00 | 0.00 |

Linux one-minute load ranged from 1.23 to 2.23 (median 1.58). The guest recorded 0 steal ticks on the server vCPU and 0 on the client vCPU across all timed commands. Hyper-V controls physical scheduling. The guest steal counter alone cannot establish exclusive physical CPU access.

The candidate server SHA-256 is bd5f8f18a7006bc0029dce3494394c5d169df9ac3d3475dcc004d4949d0cebb1. The complete Linux and Windows RC2 packages and their original checksums were preserved. [Driver](../tools/compare_linux_processes.py)

## Peak resident memory

The table gives the maximum per-process Linux VmHWM in MiB across the six complete runs of each profile. Each server was newly started and populated before every run.

| Depth | RC3 dedicated | Archived RC2 | Redis | Valkey | Dragonfly | Additional peer |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 51.65 | 205.16 | 38.30 | 31.76 | 45.80 | 46.57 |
| 16 | 10.53 | 8.93 | 13.83 | 7.92 | 27.56 | 13.88 |
| 64 | 10.55 | 8.95 | 13.94 | 7.96 | 27.70 | 13.94 |

The additional peer is Dragonfly epoll with 300 µs shard polling at P1 and Redis 100 Hz at P16/P64.

## Default and dedicated CPU profiles

Two reverse-order rounds on the same packaged RC3 executable compared the unmodified environment with TOKIO_WORKER_THREADS=1 and RIVET_NETWORK_POLL_US=300. The default process used a single CPU by affinity and a zero polling budget. Each timed interval ran the full workload on eight clients. After each sample, the server saw three quiet seconds and a sequence of single-key reads spread over increasingly long gaps. The quiet and sparse probes are recorded independently of the throughput samples.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Server CPU SET/GET | Client CPU SET/GET |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Default | 35,858 | 37,894 | 0.371 / 0.343 | 42% / 42% | 48% / 50% |
| 1 | Dedicated | 43,870 | 43,068 | 0.275 / 0.283 | 100% / 100% | 61% / 58% |
| 16 | Default | 507,644 | 570,353 | 0.411 / 0.375 | 60% / 49% | 53% / 51% |
| 16 | Dedicated | 546,309 | 653,498 | 0.347 / 0.303 | 100% / 99% | 62% / 61% |
| 64 | Default | 1,533,955 | 1,456,589 | 0.527 / 0.527 | 83% / 66% | 61% / 67% |
| 64 | Dedicated | 1,526,804 | 1,577,529 | 0.455 / 0.503 | 98% / 99% | 71% / 73% |

[P1 samples](results/ryzen-7945hx/default-deee0a3e-p1.json) · [P16 samples](results/ryzen-7945hx/default-deee0a3e-p16.json) · [P64 samples](results/ryzen-7945hx/default-deee0a3e-p64.json)

| Profile | Quiet interval (s) | Server CPU time (s) |
|---|---:|---:|
| Default | 18.02 | 0.01 |
| Dedicated | 18.02 | 0.03 |

| Profile | Requested idle gap (µs) | Actual median gap (µs) | Median RTT (µs) | p99 RTT (µs) | Reads |
|---|---:|---:|---:|---:|---:|
| Default | 250 | 316 | 189 | 400 | 768 |
| Default | 600 | 668 | 199 | 343 | 768 |
| Default | 2000 | 2,078 | 298 | 471 | 768 |
| Default | 10000 | 10,086 | 384 | 528 | 768 |
| Dedicated | 250 | 316 | 188 | 367 | 768 |
| Dedicated | 600 | 668 | 197 | 355 | 768 |
| Dedicated | 2000 | 2,077 | 306 | 465 | 768 |
| Dedicated | 10000 | 10,088 | 389 | 559 | 768 |

Sparse RTTs are pooled per profile and requested gap across all six post-workload probes. The workstation guest reports process CPU time in 10 ms ticks.

## More connections at the same request counts

At 128 live client connections, the load driver and server retained the same guest CPUs and resource limits as in the eight-connection RC3 matrix. Each of six balanced rounds measured one million SETs and GETs per participant at P16 and 500,000 at P64, with 1,024 keys and 64-byte values. All keys were populated before timing. Rates and p99 values are medians across rounds. The depth-one full-state experiment used 200,000 requests and the larger canonical key space. [P1 at 128 connections](completion/RYZEN_CEILING_128.md)

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Server CPU SET/GET | Client CPU SET/GET |
|---:|---|---:|---:|---:|---:|---:|
| 16 | Archived RC2 | 1,002,527 | 1,310,616 | 2.531 / 2.039 | 94% / 93% | 89% / 92% |
| 16 | Dedicated RC3 | 1,314,060 | 1,476,022 | 1.999 / 1.047 | 93% / 92% | 93% / 93% |
| 16 | Redis | 1,103,144 | 1,414,472 | 2.595 / 2.023 | 94% / 92% | 80% / 91% |
| 16 | Valkey | 1,041,125 | 1,345,897 | 2.715 / 2.223 | 94% / 92% | 77% / 88% |
| 16 | Dragonfly | 641,231 | 693,241 | 4.111 / 4.115 | 96% / 96% | 56% / 58% |
| 16 | Redis 100 Hz | 1,116,094 | 1,418,451 | 2.579 / 1.999 | 94% / 92% | 81% / 92% |
| 64 | Archived RC2 | 1,579,884 | 1,919,516 | 5.827 / 4.847 | 85% / 83% | 67% / 71% |
| 64 | Dedicated RC3 | 2,985,292 | 3,460,802 | 3.143 / 3.559 | 74% / 73% | 72% / 74% |
| 64 | Redis | 1,960,910 | 2,227,414 | 5.075 / 4.939 | 83% / 79% | 45% / 56% |
| 64 | Valkey | 1,712,438 | 1,992,286 | 5.671 / 5.519 | 83% / 81% | 42% / 50% |
| 64 | Dragonfly | 874,225 | 854,787 | 13.503 / 12.323 | 91% / 92% | 25% / 32% |
| 64 | Redis 100 Hz | 1,941,938 | 2,304,295 | 5.131 / 4.847 | 82% / 78% | 44% / 57% |

The margins to the fastest peer median were P16 SET +17.7% (Redis100), P16 GET +4.1% (Redis100), P64 SET +52.2% (Redis), P64 GET +50.2% (Redis100).

[P16 samples](results/ryzen-7945hx/rc3-128-p16.json) · [P64 samples](results/ryzen-7945hx/rc3-128-p64.json)

### Direct-epoll scaling at P1

Four balanced rounds compared the acf417a3 socket backend at 128 connections with the normal backend of the same application, packaged RC3 and Dragonfly epoll 300 µs. Every participant processed the same 200,000 timed requests per operation as the eight-connection control. The stock client occupied about 97% of its CPU in each case.

| Profile | SET/s | GET/s | p99 SET/GET (ms) | Held sockets per epoll fd | Nested epoll registrations |
|---|---:|---:|---:|---|---:|
| acf417a3, default sockets | 104,466 | 102,224 | 0.955 / 0.923 | 128, 128 | 0 |
| acf417a3, direct epoll | 102,434 | 103,174 | 0.959 / 0.971 | 0, 0, 128 | 2 |
| RC3 | 103,635 | 102,968 | 0.967 / 0.931 | 128, 128 | 0 |
| Dragonfly epoll 300 µs | 101,714 | 103,230 | 1.563 / 1.479 | 128 | 0 |

Direct epoll changed SET by −1.9% and GET by +0.9% relative to the same executable using the normal socket path. Every held socket answered PING before the descriptor audit. [Complete sample](results/ryzen-7945hx/scale128-acf417a3-p1.json)
