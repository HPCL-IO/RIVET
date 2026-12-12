# Combined storage changes on Ryzen 9 7945HX

Product revision 36b63b3c was measured at a 300 µs bounded poll interval against its compact-value predecessor and four peer configurations in each workload. The six-round matrix contains 122,400,000 timed requests and retained all complete samples. All measurements used fresh server processes and the same external client.

Each participant occupied every position once at each depth. The balanced order also placed every distinct ordered pair of participants in consecutive positions exactly once. The primary comparison is the candidate median divided by the highest peer median in the same workload. A second comparison finds the fastest peer within each individual round. The 20% target was registered before these runs.

| Depth | Command | Candidate/s | Best peer/s | Change in medians | Paired changes, min–max | Paired rounds ≥20% |
|---:|---|---:|---:|---:|---:|---:|
| 1 | SET | 43,595 | 37,155 (Dragonfly, epoll 300 µs) | +17.3% | +5.2% to +20.2% | 1/6 |
| 1 | GET | 43,370 | 37,601 (Dragonfly, epoll 300 µs) | +15.3% | +11.9% to +26.6% | 2/6 |
| 16 | SET | 549,453 | 479,850 (Redis 8.10.5) | +14.5% | +5.5% to +15.5% | 0/6 |
| 16 | GET | 662,049 | 511,996 (Redis, 100 Hz) | +29.3% | +19.6% to +37.6% | 5/6 |
| 64 | SET | 1,470,871 | 1,239,239 (Redis 8.10.5) | +18.7% | +4.7% to +24.0% | 1/6 |
| 64 | GET | 1,555,723 | 1,319,314 (Redis, 100 Hz) | +17.9% | +7.9% to +29.7% | 1/6 |

The ratio-of-medians criterion was met in 1 of the six command/workload combinations. Each latency entry below is the median of six per-run p99 values. At pipeline depths above one, Redis Benchmark assigns the time to the first readable response of a batch to the replies in that batch. The brackets show the lowest and highest measured throughput. CPU is process user plus system time divided by wall time.

The server and client ran on guest CPUs 4 and 6, which the WSL2 guest reports as separate physical core IDs. Every server had the same 8 GiB virtual-address-space limit. The 8-connection workload ran inside Ubuntu 22.04.3 on Windows 11 Pro with the Turbo host power plan. The predecessor, Redis, Valkey and Dragonfly build provenance and the selection of peer settings are recorded in the accompanying benchmark report. [Runtime and peers](RESP_RYZEN.md)

## Depth 1 · 65,536 keys · 256 bytes

Each round measured 200,000 SET and 200,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/full-36b63b3c-p1.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET fbf3d884 | 43,573 [42,744–44,813] | 0.275 | 100% / 59% | 42,872 [41,684–46,468] | 0.279 | 100% / 59% |
| RIVET 36b63b3c | 43,595 [41,771–44,534] | 0.279 | 100% / 59% | 43,370 [42,499–46,598] | 0.275 | 100% / 60% |
| Redis 8.10.5 | 34,694 [33,333–35,499] | 0.399 | 40% / 45% | 35,352 [34,501–37,209] | 0.395 | 41% / 47% |
| Valkey 9.0.1 | 35,087 [32,489–38,971] | 0.387 | 41% / 47% | 34,104 [33,681–37,460] | 0.391 | 39% / 45% |
| Dragonfly 1.34.1 | 36,196 [35,205–38,903] | 0.367 | 51% / 49% | 35,595 [34,825–36,437] | 0.387 | 49% / 48% |
| Dragonfly, epoll 300 µs | 37,155 [35,926–40,700] | 0.367 | 52% / 50% | 37,601 [34,692–38,858] | 0.359 | 51% / 51% |

## Depth 16 · 1,024 keys · 64 bytes

Each round measured 1,000,000 SET and 1,000,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/full-36b63b3c-p16.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET fbf3d884 | 548,250 [514,139–569,801] | 0.339 | 100% / 62% | 664,015 [656,168–684,932] | 0.291 | 100% / 62% |
| RIVET 36b63b3c | 549,453 [544,662–564,653] | 0.335 | 99% / 62% | 662,049 [654,879–677,048] | 0.291 | 99% / 63% |
| Redis 8.10.5 | 479,850 [473,261–515,996] | 0.455 | 65% / 50% | 491,642 [457,875–517,866] | 0.467 | 49% / 45% |
| Valkey 9.0.1 | 476,097 [467,290–488,759] | 0.463 | 68% / 50% | 484,709 [419,287–538,503] | 0.475 | 50% / 44% |
| Dragonfly 1.34.1 | 366,033 [342,231–388,199] | 0.751 | 78% / 38% | 369,275 [336,361–387,898] | 0.723 | 72% / 35% |
| Redis, 100 Hz | 473,940 [467,290–516,262] | 0.467 | 65% / 50% | 511,996 [469,704–550,964] | 0.455 | 51% / 47% |

## Depth 64 · 1,024 keys · 64 bytes

Each round measured 500,000 SET and 500,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/full-36b63b3c-p64.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET fbf3d884 | 1,490,456 [1,445,179–1,562,525] | 0.459 | 99% / 69% | 1,564,969 [1,400,574–1,597,470] | 0.443 | 99% / 71% |
| RIVET 36b63b3c | 1,470,871 [1,385,102–1,538,560] | 0.459 | 99% / 69% | 1,555,723 [1,457,749–1,689,297] | 0.471 | 98% / 73% |
| Redis 8.10.5 | 1,239,239 [1,210,731–1,322,836] | 0.747 | 84% / 47% | 1,293,798 [1,262,646–1,462,003] | 0.671 | 74% / 60% |
| Valkey 9.0.1 | 1,187,785 [1,133,859–1,225,569] | 0.823 | 85% / 44% | 1,261,056 [1,231,598–1,322,836] | 0.727 | 78% / 57% |
| Dragonfly 1.34.1 | 620,376 [615,046–676,620] | 1.515 | 83% / 22% | 841,767 [798,754–952,442] | 1.151 | 94% / 41% |
| Redis, 100 Hz | 1,222,755 [1,160,167–1,259,526] | 0.783 | 83% / 46% | 1,319,314 [1,179,321–1,351,373] | 0.703 | 73% / 58% |

## Host observations

The benchmark window ran from 2026-12-12T09:23:35+00:00 through 2026-12-12T09:34:20+00:00. Windows Performance Data Helper supplied 129 host-wide observations within the window at five-second intervals, with additional samples around startup and shutdown in the raw file. The Windows frequency counter reports a nominal clock. Processor Performance measures delivered performance relative to nominal across the host. These host-wide values cannot isolate the instantaneous frequency of a guest CPU. [Raw Windows samples](results/ryzen-7945hx/36b63b3c-host.jsonl)

| Windows host counter | Minimum | Median | Maximum |
|---|---:|---:|---:|
| % processor performance | 0.00 | 153.85 | 163.65 |
| processor frequency | 2,501.00 | 2,501.00 | 2,501.00 |
| % processor utility | 4.67 | 42.65 | 61.69 |
| processor queue length | 0.00 | 0.00 | 0.00 |

Linux one-minute load ranged from 1.09 to 1.73 (median 1.49). The guest recorded 0 steal ticks on the server vCPU and 0 on the client vCPU across all timed commands. Hyper-V controls physical scheduling. The guest steal counter alone cannot establish exclusive physical CPU access.

The candidate server SHA-256 is 0e0317c8e58e6988340d8e28799647b03aab48a6668491273903e24e75caddf6. The executable digests for every participant are included in the raw results. [Driver](../tools/compare_linux_processes.py)

## Predecessor and resident memory

Both builds ran at the same polling interval. The changes in throughput below divide their medians from the same six rounds. Peak RSS is the largest process high-water mark observed after SET or GET.

| Depth | SET change | GET change | Predecessor peak RSS (MiB) | Candidate peak RSS (MiB) |
|---:|---:|---:|---:|---:|
| 1 | +0.1% | +1.2% | 49.52 | 51.22 |
| 16 | +0.2% | -0.3% | 8.61 | 10.23 |
| 64 | -1.3% | -0.6% | 8.61 | 10.26 |
