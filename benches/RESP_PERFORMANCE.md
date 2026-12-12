# Standalone RESP release comparison

At pipeline depth 16, RIVET RC2 sustained a median 474,834 SET/s and 776,398 GET/s. That was 2.32× and 2.78× the archived RC1 binary on the same host. The five-server comparison covered 71,000,000 timed requests across three workloads.

## Environment and interpretation

The December 12, 2026 run used an Intel(R) Core(TM) i9-10900KF CPU @ 3.70GHz and Linux 6.18.58.1-microsoft-standard-WSL2 under WSL2. Eight connections shared one Redis Benchmark 8.10.5 process on logical CPU 2. Every server thread ran on logical CPU 0, on a different physical core. Each client and server shared a private loopback network. The host also ran unrelated workloads. The raw reports record host load, busy time on each pinned CPU and the run order.

Each measured sample started a fresh standalone, memory-only server. The initial order was RC1, Redis, RC2, Valkey and Dragonfly. Each round moved the first server to the end, giving every server each start position once in the five-round workload. A SET warm-up populated at least 99% of the requested keys before the timed SET run and subsequent GET run. Redis used its distributed jemalloc build. Valkey used a local build of the 9.0.1 tag with libc and `-O2`. Dragonfly used epoll, one proactor and a 256 MiB limit.

Values are medians across rounds, with observed minima and maxima in brackets. The latency columns show each run’s 99th percentile in milliseconds. Redis Benchmark measures from the batch write to the first readable reply and attributes this latency to the replies in that pipeline. At depth one, each connection has one outstanding request. The CPU column gives median server user plus system time in microseconds per timed request, averaged over both commands and including client connection setup and teardown. [Benchmark implementation and reproduction](PROFILING.md)

## Depth 16 · 1,024 keys · 64 bytes

Each of 5 rounds measured 1,000,000 SET requests and 1,000,000 GET requests per server after 100,000 warm-up writes. [Raw samples](results/resp-2d200d0-p16.json)

| Server | SET/s | SET p99 (ms) | GET/s | GET p99 (ms) | CPU (µs/req) |
|---|---:|---:|---:|---:|---:|
| RIVET RC1 | 204,834 [177,211–215,193] | 1.343 [1.279–2.247] | 278,784 [251,319–289,855] | 1.031 [0.839–1.359] | 4.12 |
| RIVET RC2 | 474,834 [359,195–515,198] | 0.607 [0.551–1.311] | 776,398 [574,382–910,747] | 0.463 [0.383–0.703] | 1.68 |
| Redis 8.10.5 | 921,659 [739,098–952,381] | 0.295 [0.263–0.511] | 919,963 [892,061–1,103,753] | 0.319 [0.247–0.495] | 1.04 |
| Valkey 9.0.1 | 698,812 [623,053–718,391] | 0.359 [0.311–0.575] | 795,545 [674,764–873,362] | 0.391 [0.271–0.719] | 1.31 |
| Dragonfly 1.34.1 | 394,477 [371,609–418,060] | 0.735 [0.655–1.215] | 427,168 [379,939–443,853] | 0.695 [0.639–0.871] | 2.41 |

Redis 8.10.5 led SET throughput. RC2 reached 2.32× the RC1 SET median and exceeded RC1 in 5 of 5 paired rounds. Redis 8.10.5 led GET throughput. RC2 reached 2.78× the RC1 GET median and exceeded RC1 in 5 of 5 paired rounds.

## Depth 1 · 65,536 keys · 256 bytes

Each of 3 rounds measured 200,000 SET requests and 200,000 GET requests per server after 786,432 warm-up writes. [Raw samples](results/resp-2d200d0-p1.json)

| Server | SET/s | SET p99 (ms) | GET/s | GET p99 (ms) | CPU (µs/req) |
|---|---:|---:|---:|---:|---:|
| RIVET RC1 | 46,642 [43,450–46,795] | 0.447 [0.431–0.567] | 65,274 [62,402–68,799] | 0.343 [0.327–0.359] | 17.73 |
| RIVET RC2 | 88,417 [79,586–88,652] | 0.271 [0.255–0.327] | 108,519 [97,087–117,165] | 0.215 [0.183–0.255] | 9.78 |
| Redis 8.10.5 | 118,413 [89,485–137,741] | 0.191 [0.151–0.303] | 105,764 [96,572–126,342] | 0.223 [0.159–0.247] | 7.70 |
| Valkey 9.0.1 | 117,509 [108,578–127,307] | 0.175 [0.159–0.231] | 120,627 [91,491–122,026] | 0.175 [0.167–0.279] | 7.92 |
| Dragonfly 1.34.1 | 89,888 [87,413–96,805] | 0.271 [0.255–0.279] | 96,712 [92,721–109,170] | 0.247 [0.207–0.263] | 10.08 |

Redis 8.10.5 led SET throughput. RC2 reached 1.90× the RC1 SET median and exceeded RC1 in 3 of 3 paired rounds. Valkey 9.0.1 led GET throughput. RC2 reached 1.66× the RC1 GET median and exceeded RC1 in 3 of 3 paired rounds.

## Depth 64 · 1,024 keys · 64 bytes

Each of 3 rounds measured 500,000 SET requests and 500,000 GET requests per server after 100,000 warm-up writes. [Raw samples](results/resp-2d200d0-p64.json)

| Server | SET/s | SET p99 (ms) | GET/s | GET p99 (ms) | CPU (µs/req) |
|---|---:|---:|---:|---:|---:|
| RIVET RC1 | 248,648 [236,646–284,919] | 5.927 [4.399–6.519] | 420,195 [346,523–479,877] | 2.343 [1.799–6.287] | 3.28 |
| RIVET RC2 | 388,224 [344,138–415,309] | 5.679 [3.895–5.783] | 821,071 [696,423–883,449] | 1.135 [1.047–1.287] | 1.93 |
| Redis 8.10.5 | 1,234,647 [771,654–1,308,984] | 0.751 [0.655–2.775] | 1,470,682 [1,333,419–1,773,163] | 0.655 [0.503–0.695] | 0.75 |
| Valkey 9.0.1 | 905,855 [636,173–963,453] | 0.903 [0.895–4.631] | 1,016,325 [1,004,080–1,282,133] | 0.983 [0.623–1.007] | 1.05 |
| Dragonfly 1.34.1 | 431,434 [389,433–506,105] | 3.663 [2.551–5.127] | 446,856 [187,068–572,119] | 6.263 [1.951–20.623] | 2.31 |

Redis 8.10.5 led SET throughput. RC2 reached 1.56× the RC1 SET median and exceeded RC1 in 3 of 3 paired rounds. Redis 8.10.5 led GET throughput. RC2 reached 1.95× the RC1 GET median and exceeded RC1 in 3 of 3 paired rounds.

## Highest observed RIVET rates

The highest RC2 SET median across these workloads was 474,834 requests/s at depth 16. The highest individual round reached 515,198 requests/s at depth 16.

The highest RC2 GET median across these workloads was 821,071 requests/s at depth 64. The highest individual round reached 910,747 requests/s at depth 16.

## Executables and instruction counts

RC1 used the Linux archive from source revision 9b640a6, with server SHA-256 53e63ce491e1bbf5831a5ea457d191be38e3bd80a0d2ac02af4c51f2ba1fe69d. RC2 used the profile-guided Linux release from product revision 2d200d0, with server SHA-256 8cf78ee1a9be8ea66930c1bf2a257a39c864c54b00008e4fb8467f71ee6dd03b. Rebuilding from the frozen compiler profile reproduced the full RC2 executable byte for byte. The three raw reports identify all five server images and the client by image digest.

Callgrind counted 3,907 instructions per SET and 2,738 per GET in the RC2 server, down from 13,374 and 7,700 in RC1 on the same 20,000-request workload. Profiling used symbolized executables whose machine-code sections matched the archived releases. [Instruction counts and raw profiles](PROFILING.md#release-instruction-counts) · [Release build](../RELEASING.md)
