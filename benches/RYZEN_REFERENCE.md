# Six-round standalone RESP reference on Ryzen 9 7945HX

Product revision ef2121f3 was measured at a 300 µs bounded poll interval against the archived RC2 and four peer configurations in each workload. The six-round matrix contains 122,400,000 timed requests and retained all complete samples. A separately identified timing-label error stopped the first launch while recording its first operation. It completed no sample or round. The successful run started from the first participant.

Each participant occupied every position once at each depth. The balanced order also placed every distinct ordered pair of participants in consecutive positions exactly once. The primary comparison is the candidate median divided by the highest peer median in the same workload. A second comparison finds the fastest peer within each individual round. The 20% target was registered before these runs.

| Depth | Command | Candidate/s | Best peer/s | Change in medians | Paired changes, min–max | Paired rounds ≥20% |
|---:|---|---:|---:|---:|---:|---:|
| 1 | SET | 42,598 | 36,600 (Dragonfly 1.34.1) | +16.4% | +10.3% to +20.9% | 1/6 |
| 1 | GET | 41,570 | 35,865 (Dragonfly, epoll 300 µs) | +15.9% | +9.4% to +21.8% | 1/6 |
| 16 | SET | 523,165 | 486,945 (Redis, 100 Hz) | +7.4% | +4.1% to +9.8% | 0/6 |
| 16 | GET | 668,594 | 504,578 (Redis 8.10.5) | +32.5% | +25.1% to +36.9% | 6/6 |
| 64 | SET | 1,428,649 | 1,204,884 (Redis 8.10.5) | +18.6% | +11.5% to +18.9% | 0/6 |
| 64 | GET | 1,550,453 | 1,282,103 (Redis 8.10.5) | +20.9% | +14.5% to +23.4% | 2/6 |

The ratio-of-medians criterion was met in 2 of the six command/workload combinations. Each latency entry below is the median of six per-run p99 values. At pipeline depths above one, Redis Benchmark assigns the time to the first readable response of a batch to the replies in that batch. The brackets show the lowest and highest measured throughput. CPU is process user plus system time divided by wall time.

The server and client ran on guest CPUs 4 and 6, which the WSL2 guest reports as separate physical core IDs. Every server had the same 8 GiB virtual-address-space limit. The 8-connection workload ran inside Ubuntu 22.04.3 on Windows 11 Pro with the Turbo host power plan. The RC2 release, Redis, Valkey and Dragonfly build provenance and the selection of peer settings are recorded in the accompanying benchmark report. [Runtime and peers](RESP_RYZEN.md)

## Depth 1 · 65,536 keys · 256 bytes

Each round measured 200,000 SET and 200,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/full-ef2121f3-p1.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 36,901 [35,862–37,622] | 0.371 | 46% / 49% | 36,229 [35,311–36,785] | 0.363 | 45% / 49% |
| RIVET ef2121f3 | 42,598 [41,076–45,300] | 0.283 | 100% / 61% | 41,570 [40,626–43,507] | 0.287 | 100% / 60% |
| Redis 8.10.5 | 34,729 [31,412–37,474] | 0.383 | 41% / 46% | 34,459 [33,591–36,684] | 0.391 | 39% / 46% |
| Valkey 9.0.1 | 34,157 [32,531–37,362] | 0.395 | 40% / 46% | 34,115 [30,859–35,417] | 0.395 | 39% / 46% |
| Dragonfly 1.34.1 | 36,600 [34,264–37,474] | 0.351 | 51% / 49% | 35,731 [34,807–37,251] | 0.387 | 49% / 48% |
| Dragonfly, epoll 300 µs | 35,691 [34,965–37,376] | 0.363 | 51% / 49% | 35,865 [34,764–36,832] | 0.379 | 49% / 48% |

## Depth 16 · 1,024 keys · 64 bytes

Each round measured 1,000,000 SET and 1,000,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/full-ef2121f3-p16.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 460,094 [447,227–470,810] | 0.475 | 76% / 54% | 557,262 [521,921–587,544] | 0.383 | 63% / 53% |
| RIVET ef2121f3 | 523,165 [514,139–537,634] | 0.351 | 100% / 62% | 668,594 [652,742–711,744] | 0.283 | 100% / 63% |
| Redis 8.10.5 | 471,146 [467,071–489,716] | 0.455 | 65% / 50% | 504,578 [471,254–526,593] | 0.459 | 49% / 45% |
| Valkey 9.0.1 | 466,962 [443,066–502,513] | 0.467 | 67% / 49% | 496,522 [445,831–515,996] | 0.475 | 52% / 45% |
| Dragonfly 1.34.1 | 354,416 [329,707–367,377] | 0.771 | 78% / 38% | 368,193 [340,599–389,864] | 0.727 | 73% / 34% |
| Redis, 100 Hz | 486,945 [467,290–507,357] | 0.443 | 65% / 50% | 493,699 [456,204–522,193] | 0.463 | 49% / 45% |

## Depth 64 · 1,024 keys · 64 bytes

Each round measured 500,000 SET and 500,000 GET requests per participant. The driver first filled the exact keyspace using depth-64 writes and verified eight independently read values after each timed sample. [All six rounds](results/ryzen-7945hx/full-ef2121f3-p64.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 1,053,804 [1,033,124–1,089,394] | 0.807 | 91% / 59% | 1,196,276 [1,152,120–1,228,580] | 0.647 | 80% / 63% |
| RIVET ef2121f3 | 1,428,649 [1,358,783–1,449,368] | 0.479 | 99% / 71% | 1,550,453 [1,529,061–1,582,380] | 0.475 | 99% / 73% |
| Redis 8.10.5 | 1,204,884 [1,170,979–1,285,404] | 0.791 | 83% / 47% | 1,282,103 [1,202,000–1,351,430] | 0.695 | 74% / 59% |
| Valkey 9.0.1 | 1,135,148 [1,121,148–1,190,552] | 0.851 | 85% / 42% | 1,240,782 [1,210,673–1,358,783] | 0.735 | 79% / 57% |
| Dragonfly 1.34.1 | 658,814 [616,562–713,312] | 1.531 | 86% / 23% | 835,471 [809,104–892,904] | 1.135 | 95% / 43% |
| Redis, 100 Hz | 1,203,466 [1,176,489–1,265,904] | 0.771 | 83% / 48% | 1,270,731 [1,259,519–1,319,282] | 0.679 | 75% / 59% |

## Host observations

The benchmark window ran from 2026-12-12T08:34:21+00:00 through 2026-12-12T08:45:35+00:00. Windows Performance Data Helper supplied 134 host-wide observations within the window at five-second intervals, with additional samples around startup and shutdown in the raw file. The Windows frequency counter reports a nominal clock. Processor Performance measures delivered performance relative to nominal across the host. These host-wide values cannot isolate the instantaneous frequency of a guest CPU. [Raw Windows samples](results/ryzen-7945hx/ef2121f3-host.jsonl)

| Windows host counter | Minimum | Median | Maximum |
|---|---:|---:|---:|
| % processor performance | 142.33 | 151.56 | 165.37 |
| processor frequency | 2,501.00 | 2,501.00 | 2,501.00 |
| % processor utility | 23.92 | 42.54 | 54.19 |
| processor queue length | 0.00 | 0.00 | 0.00 |

Linux one-minute load ranged from 1.14 to 2.13 (median 1.62). The guest recorded 0 steal ticks on the server vCPU and 0 on the client vCPU across all timed commands. Hyper-V controls physical scheduling. The guest steal counter alone cannot establish exclusive physical CPU access.

The candidate server SHA-256 is f9615eb8a2854a72e4aa87fd66e5c8f6ef04fc9d881f0067e6c851627528198b. The complete Linux and Windows RC2 packages and their original checksums were preserved. [Driver](../tools/compare_linux_processes.py)
