# Standalone P1 and the minimal epoll server on Ryzen 9 7945HX

The harness resumed the final round after a host-service verification window. All 60 samples from the first five rounds matched the pre-interruption checkpoint. The sixth round used the scheduled order, the same binary digests and the same workload.

A single-thread C++ epoll loop using the real RIVET C ABI served the same stock Redis Benchmark client as the packaged RC3 and four competitor configurations. The diagnostic accepts a small set of commands. The packaged server runs the full command, session and observability paths. Both received a 300 µs bounded polling budget on guest CPU 4. The client ran on CPU 6, a different guest physical core ID, with eight connections, depth one, 65,536 keys and 256-byte values. The process address-space limit was 8 GiB. Each participant ran in each position once during six rounds.

Each timed operation contained 200,000 requests. SET and GET ran in alternating order between rounds. Before SET, all keys held the bytewise complement of the stock client value. After SET, every key had to contain either that marker or the exact stock value, with a lower bound on the number of overwritten keys. GET started with the exact stock value on all keys, and every key was checked again after its timed run. The setup and verification ran outside the timers. Each SET/GET interval collected client and server CPU separately with hardware event sampling disabled.

| Server | SET/s [min–max] | SET p99 ms | SET CPU server/client | GET/s [min–max] | GET p99 ms | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC3 | 43,328 [42,150–45,393] | 0.275 | 100% / 60% | 43,537 [41,331–46,030] | 0.279 | 100% / 59% |
| Minimal epoll with C ABI | 43,731 [42,052–44,673] | 0.279 | 100% / 59% | 44,322 [43,159–45,249] | 0.271 | 100% / 61% |
| Redis 8.10.5 | 35,120 [32,825–35,467] | 0.391 | 40% / 46% | 35,842 [33,807–37,147] | 0.379 | 41% / 47% |
| Valkey 9.0.1 | 35,297 [33,636–37,030] | 0.395 | 41% / 46% | 35,126 [33,540–37,369] | 0.387 | 40% / 46% |
| Dragonfly 1.34.1 | 36,361 [35,543–36,928] | 0.371 | 52% / 49% | 36,758 [35,791–38,873] | 0.351 | 52% / 50% |
| Dragonfly epoll 300 µs | 36,062 [35,913–36,805] | 0.363 | 52% / 49% | 36,556 [35,329–38,700] | 0.359 | 51% / 50% |

SET throughput on the minimal loop differed from packaged RC3 by +0.9% and from the fastest peer (Dragonfly 1.34.1) by +20.3%.
GET throughput on the minimal loop differed from packaged RC3 by +1.8% and from the fastest peer (Dragonfly 1.34.1) by +20.6%.

Across all 72 intervals, 4,718,592 post-run key values were checked in full. SET changed 62,271–62,548 distinct keys per interval. The checked stock payload SHA-256 was d18708e97f0c77a4cd13ad03cb71a51f6e236cdabb7bb7b592b366623535db55.

The C++ loop came from 93e7cb1 and linked the C ABI archive from 2d200d0d; archive SHA-256 7e61f628af8565f945e20c3eec9c7a3f47115f7e67ab9dfa48916a935fccccb8. The independent static Linux diagnostic ELF was 0f126b407a0e5628b22c24d357603da1f392a71a13a0455180618390ba29c639. The RC3 server ELF was bd5f8f18a7006bc0029dce3494394c5d169df9ac3d3475dcc004d4949d0cebb1. The harness records the storage-library revision difference because it prevents attributing the entire comparison to transport alone. Other executable digests and the original launcher digests appear in the JSON.

Reproduce this selection with stock.py using --p1-ceiling --server-cpu 4 --client-cpu 6 --rounds 6 --p1-requests 200000 --poll-us 300 --no-hardware-counters --memory-gib 8 and paths for the completion probe, RC3, stock benchmark and output file. Redis, Valkey and Dragonfly must resolve on PATH. When glibc loader launchers are required, --binary-file LABEL=ELF records each underlying binary separately from the launcher. [Harness](stock.py) · [All measurements](../results/ryzen-7945hx/p1-ceiling-deee0a3e.json)
