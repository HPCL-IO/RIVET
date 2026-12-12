# Stock-client TCP comparison

This local comparison uses the same unmodified `redis-benchmark 8.10.5` executable, TCP loopback and eight connections for all six participants. The RIVET standalone binary is `a2605d8febd14f6cfa8fa0586fa3b1ef208aa90c`. The epoll and deferred io_uring participants share the completion probe and RC2 embedded library described in the [completion experiment](README.md). Redis 8.10.5 and Valkey 9.0.1 use their defaults with persistence disabled. Dragonfly 1.34.1 uses its native io_uring driver and one proactor. RIVET and both probe paths use a 300 Âµs server poll budget. Dragonfly uses `shard_thread_busy_polling_usec=300`.

The experiment pins each server process, including its helper threads, to guest CPU 4. The single-threaded stock client uses CPU 6, on another physical core. The host is an Intel Core i9-10900KF running WSL2 Linux 6.18.58.1. Each server has a fresh working directory or a fresh embedded store, a private runtime configuration and a loopback listener. The harness records ring and epoll descriptors from procfs, executable hashes, client and server user/system time, server hardware events and context switches. It samples guest CPU availability before and after each timed block.

| Depth | Requests per command per round | Random keys | Value size |
|---|---:|---:|---:|
| 1 | 200,000 | 65,536 | 256 B |
| 16 | 1,000,000 | 1,024 | 64 B |
| 64 | 500,000 | 1,024 | 64 B |

Six rounds place each participant in every position at each depth. Odd rounds run SET first, even rounds GET first. Each run obtains the stock value bytes directly from a calibration write to a one-key database and seeds the exact `key:%012d` keyspace. Before a timed SET, every key holds a distinguishable marker of equal length. A separate connection reads every key afterward, verifies that each result is exactly the marker or exactly the stock value, and checks that the observed number of distinct writes is compatible with the request count. Before a timed GET, every key holds the expected stock value. The verifier reads the full keyspace and checks every byte again afterward. Warmup, population, canaries and verification are outside the timed command blocks.

The CSV throughput and p99 come from the stock benchmark. At P1, p99 measures a round trip. At higher depths the stock client records when the first reply becomes readable for a batch. CPU and hardware counters include client startup and socket closure in their measurement interval. The hardware counters include bounded polling while awaiting the next request. The command loop in the probe has fewer features than standalone RIVET, so a throughput difference includes both network and command-processing costs.

## Six-round results

The 216 samples cover 122,400,000 timed commands and 4,866,048 independently verified keys. P1 SET changed between 62,354 and 62,570 of 65,536 keys per sample. All participants returned identical reference payload hashes at each value size. Host contention was substantial. Only 125/216 samples had at least 90% available CPU time for both cores on both canaries. Each cell below lists the across-round median throughput in thousands of commands per second followed by the median p99 in milliseconds. [Full raw data](../results/completion-wsl-stock.json.gz)

| Server | P1 SET | P1 GET | P16 SET | P16 GET | P64 SET | P64 GET |
|---|---:|---:|---:|---:|---:|---:|
| RIVET | 89.4 / 0.435 | 101.9 / 0.223 | 279.3 / 5.279 | 509.1 / 2.975 | 946.0 / 5.607 | 1,193.7 / 5.607 |
| epoll | 114.2 / 0.183 | 97.7 / 0.283 | 410.9 / 3.167 | 983.6 / 0.663 | 1,097.8 / 4.959 | 2,372.9 / 1.107 |
| defer | 115.2 / 0.207 | 115.4 / 0.199 | 482.1 / 2.239 | 471.1 / 5.123 | 1,658.5 / 2.983 | 1,869.3 / 3.235 |
| Redis | 95.9 / 0.311 | 104.1 / 0.255 | 231.3 / 6.619 | 238.1 / 6.311 | 955.8 / 4.179 | 770.2 / 6.583 |
| Valkey | 83.7 / 0.355 | 73.5 / 0.531 | 267.5 / 5.319 | 292.6 / 4.351 | 693.8 / 3.867 | 885.6 / 3.651 |
| Dragonfly/uring | 75.3 / 0.375 | 80.3 / 0.379 | 154.5 / 9.079 | 185.6 / 5.531 | 385.8 / 5.763 | 341.2 / 4.331 |

The following pairs use throughput ratios *within* each round. Each cell gives the median paired change and the rounds won. The availability subset requires each participant in a pair to pass both CPU checks before and after the timed operation. Some of these subsets contain just two pairs.

| Depth | Command | epoll vs RIVET, all | epoll vs RIVET, available | defer vs epoll, all | defer vs epoll, available |
|---:|---|---|---|---|---|
| 1 | SET | +42.0%, 5/6 | +32.5%, 2/2 | +9.0%, 4/6 | -3.0%, 1/3 |
| 1 | GET | +7.7%, 5/6 | +7.7%, 4/4 | +5.4%, 4/6 | +7.7%, 3/4 |
| 16 | SET | +47.6%, 5/6 | +4.0%, 1/2 | +6.0%, 4/6 | +106.8%, 3/3 |
| 16 | GET | +108.8%, 4/6 | -0.2%, 1/3 | -39.1%, 0/6 | -22.5%, 0/2 |
| 64 | SET | +4.8%, 3/6 | +17.7%, 2/3 | +48.4%, 5/6 | +72.1%, 3/3 |
| 64 | GET | +37.5%, 6/6 | +28.0%, 2/2 | -27.4%, 2/6 | -2.6%, 1/2 |

At P1, hardware counters reported median userspace instructions per SET/GET of 10,948/9,318 for standalone RIVET, 4,340/4,270 for direct epoll, and 9,857/11,268 for deferred multishot. Median client CPU at that depth was 81%/88%, 93%/90% and 91%/92% respectively. Direct epoll won five of six paired P1 rounds for each command. The absolute GET medians have a different ordering, demonstrating the impact of substantial between-round host variation. Deferred multishot lost all six P16 GET pairs to direct epoll. These observations justify a comparison using the complete RIVET command/session path behind a direct epoll loop. The difference measured here includes the simplified command surface.

## Reproduction

Build the probe as described in the [completion experiment](README.md), make the three peer executables and stock client available on PATH, and choose two CPUs assigned to different physical cores. The driver requires Python 3.11 or later, procfs, `taskset` and kernel support for multishot receives and provided buffers. The raw data includes any hardware events the kernel denied.

```sh
python3 benches/completion/stock.py --server /tmp/completion-server \
  --rivet /path/to/rivet-server --server-cpu 4 --client-cpu 6 --output stock.json
```
