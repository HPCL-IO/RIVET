# Standalone P1 at 128 connections on Ryzen 9 7945HX

With the same 200,000 commands per operation as the eight-connection comparison, one stock client thread consumed 97% of its CPU for all six participants. RC3 delivered 104,823 SET/s and 102,485 GET/s. Those medians were 0.4% above Redis for SET and 2.3% below Valkey for GET. RC3's p99 was 0.931 ms on both operations. The fastest peer for each operation recorded 1.411 ms for SET and 1.391 ms for GET. This convergence motivated a separate four-client-core test. [Eight-connection control](RYZEN_CEILING.md)

A single-thread C++ epoll loop using the real RIVET C ABI served the same stock Redis Benchmark client as the packaged RC3 and four competitor configurations. The diagnostic accepts a small set of commands. The packaged server runs the full command, session and observability paths. Both received a 300 µs bounded polling budget on guest CPU 4. The client ran on CPU 6, a different guest physical core ID, with 128 connections, depth one, 65,536 keys and 256-byte values. The process address-space limit was 8 GiB. Each participant ran in each position once during six rounds.

Each timed operation contained 200,000 requests. SET and GET ran in alternating order between rounds. Before SET, all keys held the bytewise complement of the stock client value. After SET, every key had to contain either that marker or the exact stock value, with a lower bound on the number of overwritten keys. GET started with the exact stock value on all keys, and every key was checked again after its timed run. The setup and verification ran outside the timers. Each SET/GET interval collected client and server CPU separately with hardware event sampling disabled.

| Server | SET/s [min–max] | SET p99 ms | SET CPU server/client | GET/s [min–max] | GET p99 ms | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC3 | 104,823 [100,756–105,876] | 0.931 | 97% / 97% | 102,485 [101,266–104,112] | 0.931 | 97% / 97% |
| Minimal epoll with C ABI | 105,904 [103,040–107,527] | 0.899 | 97% / 97% | 104,988 [103,093–105,764] | 0.903 | 97% / 97% |
| Redis 8.10.5 | 104,385 [102,828–106,101] | 1.411 | 90% / 97% | 104,823 [102,354–105,430] | 1.423 | 90% / 97% |
| Valkey 9.0.1 | 104,031 [103,413–107,296] | 1.387 | 90% / 97% | 104,904 [103,573–105,430] | 1.391 | 90% / 97% |
| Dragonfly 1.34.1 | 103,494 [101,420–105,097] | 1.611 | 95% / 97% | 103,789 [101,885–104,932] | 1.515 | 95% / 97% |
| Dragonfly epoll 300 µs | 103,122 [101,937–106,213] | 1.595 | 95% / 97% | 104,221 [102,512–104,439] | 1.551 | 95% / 97% |

SET throughput on the minimal loop differed from packaged RC3 by +1.0% and from the fastest peer (Redis 8.10.5) by +1.5%.
GET throughput on the minimal loop differed from packaged RC3 by +2.4% and from the fastest peer (Valkey 9.0.1) by +0.1%.

Across all 72 intervals, 4,718,592 post-run key values were checked in full. SET changed 62,323–62,511 distinct keys per interval. The checked stock payload SHA-256 was d18708e97f0c77a4cd13ad03cb71a51f6e236cdabb7bb7b592b366623535db55.

The C++ loop came from 93e7cb1 and linked the C ABI archive from 2d200d0d; archive SHA-256 7e61f628af8565f945e20c3eec9c7a3f47115f7e67ab9dfa48916a935fccccb8. The independent static Linux diagnostic ELF was 0f126b407a0e5628b22c24d357603da1f392a71a13a0455180618390ba29c639. The RC3 server ELF was bd5f8f18a7006bc0029dce3494394c5d169df9ac3d3475dcc004d4949d0cebb1. The harness records the storage-library revision difference because it prevents attributing the entire comparison to transport alone. Other executable digests and the original launcher digests appear in the JSON.

Reproduce this selection with stock.py using --p1-ceiling --connections 128 --server-cpu 4 --client-cpu 6 --rounds 6 --p1-requests 200000 --poll-us 300 --no-hardware-counters --memory-gib 8 and paths for the completion probe, RC3, stock benchmark and output file. Redis, Valkey and Dragonfly must resolve on PATH. When glibc loader launchers are required, --binary-file LABEL=ELF records each underlying binary separately from the launcher. [Harness](stock.py) · [All measurements](../results/ryzen-7945hx/p1-ceiling-128-deee0a3e.json)
