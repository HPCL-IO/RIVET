# Ryzen 9 7945HX standalone RESP benchmarks

The six-round reference for ef2121f3 covers 122.4 million requests, balanced run order and five-second host observations. [Release reference measurement](RYZEN_REFERENCE.md)

The success criterion was set before testing any candidate. In each of the six combinations of command and pipeline depth, a candidate must reach at least 120% of the highest competing median requests per second, on the same resources. The latency and sample ranges are reported separately.

## Host and workload

The benchmark ran on a 16-core, 32-thread AMD Ryzen 9 7945HX with 63.2 GiB of system RAM, Windows 11 Pro build 26300, the Turbo power plan, and Ubuntu 22.04.3 under WSL2. Linux reported kernel 6.18.58.1-microsoft-standard-WSL2. Each fresh server was pinned to logical CPU 4. The one-thread client was pinned to CPU 6. The guest reports distinct core IDs 2 and 3 and SMT sibling pairs 4–5 and 6–7. Hyper-V schedules the guest processors on the shared machine.

Every server had an 8 GiB virtual address-space ceiling and ran in a private working directory with loopback-only ports. RIVET used its default Tokio TCP backend and in-memory state. Redis and Valkey disabled snapshots and AOF. Dragonfly used one proactor, epoll and a 256 MiB data budget. Every workload used eight connections. The large keyspace and values at P1 test a different workload from P16 and P64.

The driver rotated the server order, warmed each keyspace with SET, and checked that at least 99% of keys existed before starting separate SET and GET invocations. Requests/s, p99 and CPU values below are medians of the runs. CPU percentages use the measured process user and kernel seconds divided by elapsed time. At depth one, p99 describes individual round trips. Redis Benchmark attributes the time to the first readable reply of a pipelined batch to all replies in that batch. [Driver](../tools/compare_linux_processes.py) · [Redis Benchmark timing](PROFILING.md#throughput-and-latency)

## RC2 baseline at depth 16

Each of 5 rounds used 1,000,000 requests per command per server, 1,024 keys, 64-byte values and 100,000 warm-up writes. [Individual samples](results/ryzen-7945hx/baseline-single-p16.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 473,261 [464,468–484,731] | 0.455 | 74% / 54% | 565,931 [550,964–581,734] | 0.375 | 63% / 54% |
| Redis 8.10.5 | 478,698 [469,484–491,159] | 0.463 | 65% / 50% | 517,598 [491,884–544,366] | 0.463 | 49% / 46% |
| Valkey 9.0.1 | 471,921 [463,177–495,050] | 0.471 | 67% / 49% | 493,340 [470,588–503,271] | 0.479 | 50% / 44% |
| Dragonfly 1.34.1 | 350,631 [348,068–370,233] | 0.791 | 77% / 37% | 364,034 [361,664–406,009] | 0.719 | 71% / 35% |

For SET, Redis 8.10.5 set the peer reference at 478,698/s. RC2 reached 98.9% of that rate and the 120% threshold is 574,438/s. For GET, Redis 8.10.5 set the peer reference at 517,598/s. RC2 reached 109.3% of that rate and the 120% threshold is 621,118/s.

## RC2 baseline at depth 1

Each of 3 rounds used 200,000 requests per command per server, 65,536 keys, 256-byte values and 786,432 warm-up writes. [Individual samples](results/ryzen-7945hx/baseline-single-p1.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 38,760 [37,453–40,104] | 0.343 | 49% / 52% | 37,030 [36,331–38,380] | 0.367 | 46% / 50% |
| Redis 8.10.5 | 37,573 [37,078–38,073] | 0.367 | 43% / 48% | 33,693 [33,659–38,895] | 0.391 | 39% / 45% |
| Valkey 9.0.1 | 35,304 [35,261–35,900] | 0.391 | 40% / 46% | 34,704 [33,789–35,461] | 0.391 | 40% / 46% |
| Dragonfly 1.34.1 | 37,693 [37,411–37,929] | 0.343 | 51% / 50% | 37,425 [36,778–40,112] | 0.359 | 51% / 50% |

For SET, Dragonfly 1.34.1 set the peer reference at 37,693/s. RC2 reached 102.8% of that rate and the 120% threshold is 45,232/s. For GET, Dragonfly 1.34.1 set the peer reference at 37,425/s. RC2 reached 98.9% of that rate and the 120% threshold is 44,910/s.

## RC2 baseline at depth 64

Each of 3 rounds used 500,000 requests per command per server, 1,024 keys, 64-byte values and 100,000 warm-up writes. [Individual samples](results/ryzen-7945hx/baseline-single-p64.json)

| Server | SET/s [min–max] | SET p99 (ms) | SET CPU server/client | GET/s [min–max] | GET p99 (ms) | GET CPU server/client |
|---|---:|---:|---:|---:|---:|---:|
| RIVET RC2 | 1,086,956 [1,063,898–1,089,394] | 0.815 | 92% / 58% | 1,250,080 [1,176,470–1,269,036] | 0.671 | 80% / 63% |
| Redis 8.10.5 | 1,237,703 [1,237,703–1,282,133] | 0.759 | 83% / 46% | 1,315,874 [1,282,126–1,329,808] | 0.647 | 73% / 58% |
| Valkey 9.0.1 | 1,184,910 [1,152,148–1,210,731] | 0.823 | 84% / 44% | 1,256,354 [1,184,853–1,298,784] | 0.743 | 77% / 57% |
| Dragonfly 1.34.1 | 615,046 [608,311–668,492] | 1.519 | 83% / 21% | 846,078 [819,715–860,630] | 1.159 | 93% / 42% |

For SET, Redis 8.10.5 set the peer reference at 1,237,703/s. RC2 reached 87.8% of that rate and the 120% threshold is 1,485,243/s. For GET, Redis 8.10.5 set the peer reference at 1,315,874/s. RC2 reached 95.0% of that rate and the 120% threshold is 1,579,048/s.

## Release binaries

The RC2 executable came from the distributed static Linux archive. The Redis server and client and the Dragonfly server came from their release images, with each image's own dynamic loader and libraries. Redis reports jemalloc 5.3.0. The Valkey 9.0.1 source release was compiled on the benchmark machine with GCC 11.4.0 and the default optimized settings, including -O3 and link-time optimization. Valkey reports jemalloc 5.3.0. The raw data records every executable digest.

| Component | SHA-256 |
|---|---|
| RIVET RC2 | 8cf78ee1a9be8ea66930c1bf2a257a39c864c54b00008e4fb8467f71ee6dd03b |
| Redis 8.10.5 | 8bb38368206b9df093fd7ca60c374520e20295e467a91770e767c3995fdd3ade |
| Valkey 9.0.1 | d35625b8f256e4000f291d9d7cf536f7651086d1c6ef11c3013571dadd7d9466 |
| Dragonfly 1.34.1 | c9840878dce84a84db686b305247ab65860be104ebae19cc070ba0bfcce63d03 |
| Redis Benchmark 8.10.5 | cd39e34d2a2536cb936ae238bad64bec63de99644ce44290b41ebf273abc083d |

Redis image manifest 3a29772e64ac98933105f5b3f1f4cdab33be5b071c8c776531ff51ea4b36b293. Dragonfly image manifest 91eb68dcd088338c27c22a534bad9002f258c413401acf8f35d4afff197bc5e8. The Valkey source tarball from the 9.0.1 tag had SHA-256 9cfbc5f32a2a6058ee0f8c532b9c4d24167cc49d719f091dd75f1bb8353a1fc5.

## Reproduction

Put each peer executable in its own directory under bin. When a peer needs a bundled loader, put ld-linux-x86-64.so.2 and its shared libraries under lib in the same directory. The driver expects the Redis tools in redis/bin and Dragonfly in dragonfly/bin. Choose the optimized Valkey directory with --valkey-package. Put the archived RIVET server in the runtime root. Run the following from the project root for a five-round P16 comparison.

~~~sh
python3 tools/compare_linux_processes.py --runtime /tmp/resp-runtime --rivet RC2=rivet-rc2 \
  --valkey-package valkey-optimized --server-cpus 4 --client-cpus 6 --threads 1 \
  --connections 8 --pipeline 16 --keys 1024 --value-bytes 64 --requests 1000000 --rounds 5 --out p16.json
~~~

## First service changes

Product revision 2877a216 reused the RC2 compiler profile and produced static server SHA-256 96c1b20c2b7584234f510a5185a3855fdd4e0be377fec3a680ab2ba9da59f947. The paired trial alternated the archived RC2 and development servers on the same cores, with the same pipeline depths, keyspaces and value sizes as above. The tables use the median for each build across all rounds. Round counts at P1 and P64 allow only a preliminary comparison.

| Depth | Rounds and requests per command | RC2 SET/s | Trial SET/s | RC2 GET/s | Trial GET/s | RC2 p99 SET/GET (ms) | Trial p99 SET/GET (ms) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | 2 × 120,000 | 37,705 | 37,473 | 38,341 | 38,741 | 0.343 / 0.335 | 0.351 / 0.339 |
| 16 | 4 × 400,000 | 470,331 | 459,242 | 554,018 | 569,857 | 0.447 / 0.375 | 0.463 / 0.371 |
| 64 | 2 × 300,000 | 1,077,338 | 1,142,983 | 1,222,676 | 1,313,214 | 0.823 / 0.647 | 0.783 / 0.643 |

The trial improved median throughput at depth 64 by 6.1% for SET and 7.4% for GET. At depth 16, SET fell by 2.4% and GET rose by 2.9%. Both depth-one rate changes were within 1.1%. [Depth 1 samples](results/ryzen-7945hx/trial-2877a216-p1.json) · [Depth 16 samples](results/ryzen-7945hx/trial-2877a216-p16.json) · [Depth 64 samples](results/ryzen-7945hx/trial-2877a216-p64.json)

## Fresh compiler profile and single-core engine

Product revision 0c7ae643 used a freshly trained compiler profile and a single-core command path. The tested server had SHA-256 cbf963699137b5025a4f0e5f821a1d90816f9d97a2edc3487b7329213a2f7cc0. Each timed sample used the original single-client CPU assignment and three rounds. P16 and P64 included all the baseline peers. P1 retained Dragonfly, the highest preceding peer median on both commands.

| Depth | Measured requests per command | RC2 SET/s | Candidate SET/s | Best peer SET/s | RC2 GET/s | Candidate GET/s | Best peer GET/s | Candidate p99 SET/GET (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 160,000 | 37,409 | 37,331 | 36,004 (Dragonfly) | 37,771 | 36,892 | 36,731 (Dragonfly) | 0.359 / 0.343 |
| 16 | 500,000 | 470,367 | 481,232 | 488,759 (Redis) | 547,645 | 580,046 | 512,820 (Valkey) | 0.423 / 0.383 |
| 64 | 500,000 | 1,094,118 | 1,213,641 | 1,243,861 (Redis) | 1,243,781 | 1,385,130 | 1,329,808 (Redis) | 0.679 / 0.575 |

At depth 16 the candidate exceeded the leading GET peer by 13.1%. At depth 64 it was 2.4% behind Redis on SET and 4.2% ahead on GET. [P1](results/ryzen-7945hx/trial-0c7ae643-p1.json) · [P16](results/ryzen-7945hx/trial-0c7ae643-p16.json) · [P64](results/ryzen-7945hx/trial-0c7ae643-p64.json)

## Hardware events and scheduling

A separate run used Linux perf_event_open with user-mode cycles and retired instructions enabled for every existing server thread, plus inheritance for threads created during the run. The driver read voluntary and involuntary context switches from /proc and client resource usage. The median values are per command. Voluntary server switches are per 1,000 requests. Each counter had full running-time coverage. P1 used one run per server. P16 and P64 used two each.

| Depth | Server | Instructions SET/GET | Cycles SET/GET | Voluntary switches SET/GET per 1,000 |
|---:|---|---:|---:|---:|
| 1 | RC2 | 8,702 / 7,476 | 18,563 / 16,906 | 199.05 / 240.69 |
| 1 | Candidate | 7,386 / 5,759 | 17,457 / 15,753 | 232.69 / 214.34 |
| 1 | Dragonfly | 12,136 / 10,308 | 17,357 / 17,184 | 199.01 / 180.60 |
| 16 | RC2 | 4,075 / 2,876 | 3,268 / 2,332 | 11.17 / 11.63 |
| 16 | Candidate | 3,087 / 1,694 | 2,896 / 1,982 | 11.75 / 12.51 |
| 16 | Redis | 5,241 / 4,048 | 2,324 / 1,821 | 13.34 / 10.26 |
| 16 | Valkey | 6,656 / 5,195 | 2,729 / 1,995 | 11.41 / 10.25 |
| 64 | RC2 | 3,851 / 2,672 | 2,538 / 1,776 | 1.62 / 2.23 |
| 64 | Candidate | 2,886 / 1,511 | 2,156 / 1,314 | 1.75 / 2.96 |
| 64 | Redis | 5,120 / 3,960 | 1,872 / 1,435 | 2.18 / 3.00 |
| 64 | Valkey | 6,558 / 5,122 | 2,150 / 1,733 | 1.91 / 2.56 |

The depth-64 SET path retired fewer instructions in the candidate than in Redis, while consuming 15% more userspace cycles. Depth-one server context switches occurred roughly two orders of magnitude more frequently per request than at depth 64. [P1](results/ryzen-7945hx/counters-0c7ae643-p1.json) · [P16](results/ryzen-7945hx/counters-0c7ae643-p16.json) · [P64](results/ryzen-7945hx/counters-0c7ae643-p64.json)

## Client-thread calibration

A four-thread stock client restricted to guest CPUs 6, 8, 10 and 12 served eight connections against the same single-core servers. With 400,000 requests, its own reported finish times clustered at 250 ms intervals. Several depth-64 servers consequently reported 798,403 requests/s. These short samples identify a timing-resolution limit. The single-thread comparisons above retain independent CPU times and finer throughput resolution. [P16](results/ryzen-7945hx/headroom-four-p16.json) · [P64](results/ryzen-7945hx/headroom-four-p64.json)

## Bounded reactor polling

All three configurations used the same static RIVET server from revision 1c1be25f, SHA-256 a6fc3f6b20c4953989bf075ce7ece048afdbd7015e2c140b4cbbba59740741bf. Only the server received RIVET_NETWORK_POLL_US. Each case ran three times with the entire keyspace populated before timing. The depth-one warm-up used depth 64 to populate all 65,536 keys, followed by 160,000 timed single-request operations per command and eight connections.

| Depth | Maximum poll (µs) | SET/s | GET/s | p99 SET/GET (ms) | Server CPU SET/GET |
|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 36,943 | 36,422 | 0.343 / 0.359 | 46% / 45% |
| 1 | 25 | 37,089 | 35,682 | 0.383 / 0.367 | 61% / 59% |
| 1 | 100 | 41,984 | 40,952 | 0.335 / 0.311 | 95% / 95% |
| 16 | 0 | 462,963 | 551,471 | 0.447 / 0.351 | 70% / 56% |
| 16 | 25 | 471,698 | 573,980 | 0.431 / 0.383 | 81% / 74% |
| 16 | 100 | 513,699 | 606,469 | 0.391 / 0.351 | 96% / 96% |

At 100 µs, the server used about 95% of its assigned core at depth one. Throughput increased by 13.6% for SET and 12.4% for GET compared with the same binary at zero. [P1](results/ryzen-7945hx/poll-1c1be25f-p1.json) · [P16](results/ryzen-7945hx/poll-1c1be25f-p16.json)

## Polling and peer configuration trials

RIVET at 300 µs used a full server core during the depth-one workload. Frequencies of 100 and 300 µs on Dragonfly used its supported shard polling option. Its native io_uring backend ran on this kernel. [Individual samples and CPU](results/ryzen-7945hx/poll-1c1be25f-extended-p1.json)

| Server and P1 configuration | Median SET/s | Median GET/s | p99 SET/GET (ms) |
|---|---:|---:|---:|
| RIVET 1c1be25f, 100 µs | 41,569 | 40,568 | 0.359 / 0.375 |
| RIVET 1c1be25f, 300 µs | 42,328 | 42,724 | 0.287 / 0.279 |
| Dragonfly io_uring, default | 32,141 | 33,361 | 0.407 / 0.383 |
| Dragonfly io_uring, 100 µs | 33,195 | 31,815 | 0.415 / 0.407 |
| Dragonfly io_uring, 300 µs | 31,521 | 35,587 | 0.447 / 0.447 |

In a two-round calibration of depth-one peer settings, stock Valkey gave the highest median SET rate at 37,802/s. Dragonfly with epoll and 300 µs of shard polling gave the highest GET rate at 37,478/s. The supported 100 Hz setting for Redis and Valkey did not increase the highest observed throughput in that calibration. [Default and tuned peers](results/ryzen-7945hx/peer-tuning-p1.json)

The long four-thread client calibration measured five million requests per command on each server. With one server core, Redis returned 1,249,375 SET/s and 1,427,348 GET/s. The single round gives a calibration point for the client timing resolution at depth 64. [Long client calibration](results/ryzen-7945hx/headroom-long-p64.json)

## Incremental storage changes

Four alternating pairs compared 63d5a463 with 0c7ae643 on one core with polling disabled. At depth 64, 63d5a463 reached 1,239,391 SET/s and 1,414,996 GET/s, improvements of 3.4% and 1.4%. At depth 16 it reached 482,864 and 581,399 requests/s, up 1.4% and 0.9%. [Depth 64](results/ryzen-7945hx/trial-63d5a463-p64.json) · [Depth 16](results/ryzen-7945hx/trial-63d5a463-p16.json)

Three further rounds compared 357ffc8e with 63d5a463. The driver read eight randomly selected keys after each timed sample and checked the response sizes. At depth 64 with polling disabled, the new index returned 1,308,984 SET/s and 1,404,584 GET/s. At 300 µs the two builds reached nearly the same rates at depth 64, at 1,445,110/1,552,820 for 63d5a463 and 1,445,179/1,557,707 for 357ffc8e. At depth one with 300 µs, SET/GET changed from 43,357/42,998 to 42,800/42,748. [Depth 64](results/ryzen-7945hx/trial-357ffc8e-p64.json) · [Depth 1](results/ryzen-7945hx/trial-357ffc8e-p1.json)

## Integrated network and storage build

Revision 2fd81a64 combined the new string storage and network paths. Each table entry below gives a median over three rounds on the same server and client cores. Depths 16 and 64 used 700,000 requests per command per server. Depth one used 180,000 and included the 1,000 µs RIVET setting and Dragonfly's 300 µs epoll setting. Every sample completely populated the requested keyspace before the timing and verified eight sampled values afterward.

| Depth | Poll (µs) | Command | RIVET/s | Strongest peer/s in the same rounds | Change | RIVET p99 (ms) | RIVET CPU server/client |
|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 300 | SET | 43,176 | 36,578 (Dragonfly) | +18.0% | 0.279 | 100% / 58% |
| 1 | 300 | GET | 42,939 | 37,175 (DragonflyEpoll300) | +15.5% | 0.279 | 100% / 59% |
| 1 | 1000 | SET | 43,124 | 36,578 (Dragonfly) | +17.9% | 0.271 | 100% / 59% |
| 1 | 1000 | GET | 43,573 | 37,175 (DragonflyEpoll300) | +17.2% | 0.279 | 100% / 59% |
| 16 | 300 | SET | 546,448 | 476,839 (Valkey) | +14.6% | 0.343 | 100% / 63% |
| 16 | 300 | GET | 681,597 | 487,465 (Redis) | +39.8% | 0.287 | 99% / 63% |
| 64 | 300 | SET | 1,455,310 | 1,241,192 (Redis) | +17.3% | 0.503 | 98% / 69% |
| 64 | 300 | GET | 1,566,013 | 1,296,356 (Redis) | +20.8% | 0.455 | 99% / 73% |

At 300 µs the integrated build exceeded the 20% target for GET at depths 16 and 64. The other four combinations remained below the target. [P1](results/ryzen-7945hx/integrated-2fd81a64-p1.json) · [P16](results/ryzen-7945hx/integrated-2fd81a64-p16.json) · [P64](results/ryzen-7945hx/integrated-2fd81a64-p64.json)

## Userspace hardware counters and system CPU

Two separate runs per server and depth measured six generic hardware events with perf_event_open. The hardware counters exclude kernel and hypervisor execution. User and system CPU time came from Linux process accounting and is reported in microseconds per request. Cache misses are the generic event provided by this virtual CPU. The division by issued requests includes the polling instructions executed in the interval. All listed events had running time equal to enabled time.

| Depth | Server | Cmd | Instructions | Cycles | Cache misses per op | Branch misses per op | User/system CPU (µs/op) |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 | RIVET0 | SET | 6,144 | 14,415 | 438.59 | 69.14 | 3.60 / 10.85 |
| 1 | RIVET0 | GET | 5,157 | 13,046 | 358.54 | 61.53 | 3.25 / 10.75 |
| 1 | RIVET300 | SET | 85,447 | 55,848 | 96.96 | 421.37 | 12.35 / 10.65 |
| 1 | RIVET300 | GET | 85,045 | 56,954 | 93.01 | 422.64 | 12.55 / 11.05 |
| 1 | RIVET1000 | SET | 84,722 | 55,705 | 94.20 | 417.33 | 12.55 / 10.45 |
| 1 | RIVET1000 | GET | 87,586 | 56,365 | 75.80 | 436.03 | 12.75 / 10.60 |
| 1 | Valkey | SET | 8,228 | 11,224 | 424.85 | 56.51 | 2.60 / 10.45 |
| 1 | Valkey | GET | 6,729 | 10,766 | 418.71 | 56.01 | 2.70 / 10.75 |
| 1 | DragonflyEpoll300 | SET | 12,055 | 16,707 | 690.91 | 73.60 | 5.30 / 11.00 |
| 1 | DragonflyEpoll300 | GET | 10,286 | 15,500 | 615.11 | 68.94 | 3.95 / 12.00 |
| 64 | RIVET0 | SET | 1,909 | 1,533 | 13.37 | 2.46 | 0.38 / 0.27 |
| 64 | RIVET0 | GET | 1,068 | 992 | 13.70 | 1.97 | 0.28 / 0.22 |
| 64 | RIVET300 | SET | 3,146 | 1,888 | 7.78 | 7.79 | 0.44 / 0.27 |
| 64 | RIVET300 | GET | 2,676 | 1,752 | 7.93 | 9.16 | 0.34 / 0.31 |
| 64 | Redis | SET | 5,120 | 1,828 | 10.06 | 4.88 | 0.41 / 0.23 |
| 64 | Redis | GET | 3,963 | 1,366 | 9.76 | 4.69 | 0.33 / 0.22 |
| 64 | Valkey | SET | 6,559 | 2,094 | 10.38 | 3.66 | 0.47 / 0.23 |
| 64 | Valkey | GET | 5,123 | 1,709 | 11.75 | 3.82 | 0.44 / 0.20 |

At depth 64, RIVET without polling used 1,909 instructions per SET and 1,068 per GET. The 300 µs setting increased these counts to 3,146 and 2,676, and reduced cache misses from roughly 13–14 per operation to 8. The system CPU portion makes the cost of socket processing visible alongside userspace work. [P1 raw counters](results/ryzen-7945hx/cache-2fd81a64-p1.json) · [P64 raw counters](results/ryzen-7945hx/cache-2fd81a64-p64.json)

## Quiet connections and sparse GET latency

Each server kept an idle TCP connection open for three seconds after activity and a 200 ms settling period. No process accumulated a full 10 ms scheduling tick during this interval. This bounds the observed quiet CPU below about 0.33% of one core at this sampling resolution. The client then issued 128 single GET requests after each requested delay, using a persistent TCP_NODELAY connection on CPU 6. The table gives the actual median gap and the median and nearest-rank p99 response times from that single run. At longer gaps, the active-poll configurations had higher tail latency on this machine.

| Server | Requested gap (µs) | Actual median gap (µs) | Median RTT (µs) | p99 RTT (µs) |
|---|---:|---:|---:|---:|
| RIVET0 | 250 | 316 | 185 | 390 |
| RIVET0 | 600 | 670 | 200 | 290 |
| RIVET0 | 2,000 | 2,077 | 267 | 435 |
| RIVET0 | 10,000 | 10,087 | 338 | 504 |
| RIVET300 | 250 | 313 | 220 | 549 |
| RIVET300 | 600 | 668 | 232 | 552 |
| RIVET300 | 2,000 | 2,080 | 501 | 687 |
| RIVET300 | 10,000 | 10,088 | 572 | 816 |
| RIVET1000 | 250 | 311 | 167 | 943 |
| RIVET1000 | 600 | 664 | 176 | 446 |
| RIVET1000 | 2,000 | 2,076 | 560 | 1,240 |
| RIVET1000 | 10,000 | 10,089 | 665 | 1,333 |
| Redis | 250 | 316 | 193 | 334 |
| Redis | 600 | 669 | 204 | 369 |
| Redis | 2,000 | 2,077 | 302 | 456 |
| Redis | 10,000 | 10,088 | 374 | 541 |
| Valkey | 250 | 312 | 207 | 418 |
| Valkey | 600 | 670 | 207 | 347 |
| Valkey | 2,000 | 2,078 | 334 | 455 |
| Valkey | 10,000 | 10,090 | 403 | 532 |
| DragonflyEpoll300 | 250 | 316 | 191 | 350 |
| DragonflyEpoll300 | 600 | 670 | 209 | 325 |
| DragonflyEpoll300 | 2,000 | 2,083 | 276 | 362 |
| DragonflyEpoll300 | 10,000 | 10,087 | 400 | 710 |

[Sparse latency and quiet CPU samples](results/ryzen-7945hx/idle-2fd81a64.json)

## Redis I/O threads on one server core

The Redis 8.10.5 configuration recommends threaded I/O when at least four cores are available. A separate two-round comparison kept the server affined to its original single core and tried one, two and four I/O threads. The default single-thread setting had the highest median for both operations across all three workloads. [P1](results/ryzen-7945hx/redis-io-single-p1.json) · [P16](results/ryzen-7945hx/redis-io-single-p16.json) · [P64](results/ryzen-7945hx/redis-io-single-p64.json)

## Network and compiler experiments

### Reusable shutdown watches

Three rotating rounds compared 2df49544 with its 2fd81a64 predecessor using the 300 µs active-poll window. The reference server varied by workload. [P1](results/ryzen-7945hx/trial-2df49544-p1.json) · [P16](results/ryzen-7945hx/trial-2df49544-p16.json) · [P64](results/ryzen-7945hx/trial-2df49544-p64.json)

| Depth | Configuration | SET/s | GET/s | SET/GET p99 (ms) |
|---:|---|---:|---:|---:|
| 1 | Previous | 42,735 | 43,197 | 0.287 / 0.279 |
| 1 | Current | 42,872 | 43,057 | 0.287 / 0.279 |
| 16 | Previous | 536,746 | 673,575 | 0.343 / 0.287 |
| 16 | Current | 528,026 | 657,230 | 0.343 / 0.295 |
| 64 | Previous | 1,467,323 | 1,593,196 | 0.479 / 0.455 |
| 64 | Current | 1,388,992 | 1,570,106 | 0.487 / 0.455 |

### Thin link-time optimization

Two paired rounds compared builds of 2fd81a64, including a ThinLTO build that reused the existing compiler profile. Both ran with a 300 µs polling window. [P1](results/ryzen-7945hx/thinlto-2fd81a64-p1.json) · [P16](results/ryzen-7945hx/thinlto-2fd81a64-p16.json) · [P64](results/ryzen-7945hx/thinlto-2fd81a64-p64.json)

| Depth | Configuration | SET/s | GET/s | SET/GET p99 (ms) |
|---:|---|---:|---:|---:|
| 1 | Standard | 41,701 | 42,423 | 0.291 / 0.283 |
| 1 | ThinLTO | 44,981 | 43,185 | 0.263 / 0.283 |
| 16 | Standard | 541,462 | 677,677 | 0.347 / 0.291 |
| 16 | ThinLTO | 501,462 | 650,294 | 0.355 / 0.303 |
| 64 | Standard | 1,432,816 | 1,571,634 | 0.483 / 0.467 |
| 64 | ThinLTO | 1,427,066 | 1,683,977 | 0.491 / 0.419 |

### Grouped socket writes and polling cadence

Three rounds used one executable from experimental revision 0f6c7731 and the same 300 µs maximum poll. Grouped enabled per-batch socket writes. Gap800 inserted an 800 ns pause between network reactor polls. [P1](results/ryzen-7945hx/writes-0f6c7731-p1.json) · [P16](results/ryzen-7945hx/writes-0f6c7731-p16.json) · [P64](results/ryzen-7945hx/writes-0f6c7731-p64.json)

| Depth | Configuration | SET/s | GET/s | SET/GET p99 (ms) |
|---:|---|---:|---:|---:|
| 1 | Control | 42,180 | 42,511 | 0.279 / 0.287 |
| 1 | Grouped | 42,071 | 41,126 | 0.287 / 0.303 |
| 1 | Gap800 | 42,249 | 42,947 | 0.287 / 0.271 |
| 16 | Control | 538,302 | 663,265 | 0.343 / 0.287 |
| 16 | Grouped | 531,154 | 645,963 | 0.335 / 0.335 |
| 16 | Gap800 | 520,520 | 682,415 | 0.375 / 0.279 |
| 64 | Control | 1,485,714 | 1,556,886 | 0.447 / 0.487 |
| 64 | Grouped | 1,394,102 | 1,502,890 | 0.487 / 0.519 |
| 64 | Gap800 | 1,460,674 | 1,590,214 | 0.455 / 0.447 |

### Grouped writes with an 800 ns polling gap

Two paired rounds compared the combined settings with the experimental binary at both settings zero. [P1](results/ryzen-7945hx/writes-combined-0f6c7731-p1.json) · [P16](results/ryzen-7945hx/writes-combined-0f6c7731-p16.json) · [P64](results/ryzen-7945hx/writes-combined-0f6c7731-p64.json)

| Depth | Configuration | SET/s | GET/s | SET/GET p99 (ms) |
|---:|---|---:|---:|---:|
| 1 | Control | 41,456 | 41,733 | 0.291 / 0.291 |
| 1 | Both | 42,261 | 43,364 | 0.291 / 0.287 |
| 16 | Control | 534,179 | 673,315 | 0.343 / 0.279 |
| 16 | Both | 545,270 | 663,892 | 0.335 / 0.287 |
| 64 | Control | 1,415,890 | 1,528,286 | 0.483 / 0.479 |
| 64 | Both | 1,319,579 | 1,488,449 | 0.527 / 0.527 |

### Activate polling on neighboring reads

Three rounds compared 2fd81a64 (Prior), 2df49544 (Watch) and a8904336 (Burst). All used the same 300 µs maximum. The burst detector requires a second socket read within the activation window after quiet periods. [P1](results/ryzen-7945hx/burst-a8904336-p1.json) · [P16](results/ryzen-7945hx/burst-a8904336-p16.json) · [P64](results/ryzen-7945hx/burst-a8904336-p64.json)

| Depth | Configuration | SET/s | GET/s | SET/GET p99 (ms) |
|---:|---|---:|---:|---:|
| 1 | Prior | 42,180 | 42,735 | 0.279 / 0.279 |
| 1 | Watch | 43,536 | 44,248 | 0.279 / 0.271 |
| 1 | Burst | 42,975 | 41,963 | 0.279 / 0.279 |
| 16 | Prior | 543,478 | 683,994 | 0.343 / 0.271 |
| 16 | Watch | 520,291 | 625,000 | 0.359 / 0.311 |
| 16 | Burst | 536,481 | 663,130 | 0.335 / 0.295 |
| 64 | Prior | 1,466,346 | 1,567,408 | 0.447 / 0.463 |
| 64 | Watch | 1,457,819 | 1,515,248 | 0.487 / 0.511 |
| 64 | Burst | 1,453,581 | 1,562,525 | 0.471 / 0.479 |

### Sparse connections with the burst detector

Two runs per server measured 256 single GETs for each interval. The p99 uses the nearest rank across the measured responses for that interval. Prior, Watch and Burst refer to the same builds above. Sleep is the prior server with polling disabled. The burst detector brought response latency at the two longest idle gaps close to Sleep. All four intervals use measured time between the preceding reply and the next request send. [Raw gaps and response samples](results/ryzen-7945hx/idle-a8904336.json)

| Configuration | Actual median gap (µs) | Median RTT (µs) | p99 RTT (µs) |
|---|---:|---:|---:|
| Prior | 317 | 286 | 558 |
| Prior | 668 | 311 | 557 |
| Prior | 2,081 | 424 | 716 |
| Prior | 10,089 | 435 | 838 |
| Watch | 317 | 283 | 612 |
| Watch | 668 | 279 | 602 |
| Watch | 2,082 | 363 | 722 |
| Watch | 10,088 | 403 | 797 |
| Burst | 317 | 189 | 404 |
| Burst | 669 | 212 | 386 |
| Burst | 2,079 | 298 | 456 |
| Burst | 10,086 | 359 | 533 |
| Sleep | 316 | 183 | 339 |
| Sleep | 669 | 209 | 389 |
| Sleep | 2,080 | 309 | 444 |
| Sleep | 10,087 | 343 | 505 |

The six seconds of quiet observation yielded either zero or one 10 ms process CPU tick for each build. The continuous eight-client P1 burst used approximately one full server core in all three 300 µs configurations.

## Compiler layout and reactor training

The same 2fd81a64 source ran with the same 300 µs polling setting and eight connections in all three builds. The first round used Standard, CGU1, Reactors. The second used the exact reverse order. CGU1 used one code-generation unit for the application crates and a freshly trained profile. Reactors retained the original mixed training workload and added the same set of checked responses on the single-thread runtime. Each P1 sample measured 140,000 requests per command. Each P16 and P64 sample measured 620,000.

| Depth | Build | SET/s | GET/s | p99 SET/GET (ms) |
|---:|---|---:|---:|---:|
| 1 | Standard | 43,494 | 44,466 | 0.287 / 0.271 |
| 1 | CGU1 | 42,605 | 42,974 | 0.287 / 0.275 |
| 1 | Reactors | 42,722 | 42,075 | 0.283 / 0.287 |
| 16 | Standard | 527,828 | 653,462 | 0.347 / 0.295 |
| 16 | CGU1 | 555,388 | 660,240 | 0.323 / 0.287 |
| 16 | Reactors | 552,178 | 658,341 | 0.335 / 0.299 |
| 64 | Standard | 1,413,843 | 1,544,265 | 0.475 / 0.467 |
| 64 | CGU1 | 1,438,629 | 1,604,995 | 0.463 / 0.431 |
| 64 | Reactors | 1,406,832 | 1,550,030 | 0.507 / 0.459 |

CGU1 improved both high-depth medians in these two rounds, but the standard build gave higher medians for the two depth-one commands. A short sample can show approximately 101% of a core because Linux process accounting advances in 10 ms ticks. [P1](results/ryzen-7945hx/compiler-2fd81a64-p1.json) · [P16](results/ryzen-7945hx/compiler-2fd81a64-p16.json) · [P64](results/ryzen-7945hx/compiler-2fd81a64-p64.json)

## Additional peer settings at depth 16 and 64

A two-round trial tested Redis and Valkey defaults and 100 Hz configurations, plus Dragonfly's epoll and io_uring paths. Each server was restricted to the same core. The process file descriptor table contained an io_uring descriptor for both native io_uring profiles and an eventpoll descriptor for each epoll profile. The standard Valkey build led SET at P16 and Redis at 100 Hz led GET. Standard Redis led both depth-64 operations.

| Profile | P16 SET/s | P16 GET/s | P64 SET/s | P64 GET/s |
|---|---:|---:|---:|---:|
| Redis | 450,665 | 495,499 | 1,245,412 | 1,335,214 |
| Valkey | 465,990 | 484,962 | 1,156,182 | 1,242,363 |
| Dragonfly | 363,846 | 347,735 | 658,156 | 849,420 |
| Epoll300 | 354,126 | 351,523 | 644,401 | 836,437 |
| DefaultUring | 315,772 | 325,039 | 623,147 | 655,802 |
| Uring300 | 374,115 | 370,070 | 593,506 | 663,123 |
| Redis100 | 460,849 | 519,765 | 1,237,733 | 1,276,123 |
| Valkey100 | 459,559 | 461,462 | 1,154,962 | 1,228,691 |

The Redis I/O thread trial also used a four-thread client across four physical core IDs with three million requests per command at P64. A single server core gave 1,199,041 SET/s and 1,332,149 GET/s with default I/O processing, 705,053 and 855,920 with two server I/O threads, and 225,921 and 315,192 with four. [P16 peer profiles](results/ryzen-7945hx/peer-tuning-p16.json) · [P64 peer profiles](results/ryzen-7945hx/peer-tuning-p64.json) · [Four-thread client](results/ryzen-7945hx/redis-io-four-p64.json)

## SET ownership and receive-buffer capacity

Two separate trials used the full P1/P16/P64 request counts and key spaces with 300 microseconds of bounded polling. Both ran three builds in one order and then in the exact reverse order. Throughput and p99 are the medians of those two measurements. Raw samples include client and server CPU for each timed command.

### Value ownership

| Depth | Build | SET/s | GET/s | p99 SET/GET (ms) |
|---:|---|---:|---:|---:|
| 1 | aa2058c1 | 41,632 | 41,102 | 0.287 / 0.303 |
| 1 | ef2121f3 | 42,301 | 41,806 | 0.283 / 0.287 |
| 1 | 2fd81a64 | 42,420 | 42,134 | 0.283 / 0.279 |
| 16 | aa2058c1 | 521,538 | 645,534 | 0.347 / 0.319 |
| 16 | ef2121f3 | 525,685 | 677,647 | 0.355 / 0.291 |
| 16 | 2fd81a64 | 522,878 | 636,794 | 0.347 / 0.303 |
| 64 | aa2058c1 | 1,356,516 | 1,430,699 | 0.519 / 0.479 |
| 64 | ef2121f3 | 1,408,714 | 1,557,868 | 0.479 / 0.467 |
| 64 | 2fd81a64 | 1,439,072 | 1,589,629 | 0.455 / 0.451 |

[P1 samples](results/ryzen-7945hx/owned-aa2058c1-p1.json) · [P16 samples](results/ryzen-7945hx/owned-aa2058c1-p16.json) · [P64 samples](results/ryzen-7945hx/owned-aa2058c1-p64.json)

### Receive-buffer capacity

| Depth | Build | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | 60b9a2b4 | 43,721 | 42,692 | 0.275 / 0.279 | 184.84 |
| 1 | aa2058c1 | 41,734 | 43,857 | 0.291 / 0.279 | 180.52 |
| 1 | ef2121f3 | 41,982 | 42,956 | 0.287 / 0.275 | 178.13 |
| 16 | 60b9a2b4 | 547,201 | 641,255 | 0.347 / 0.299 | 11.02 |
| 16 | aa2058c1 | 508,393 | 642,110 | 0.355 / 0.303 | 10.87 |
| 16 | ef2121f3 | 532,363 | 665,337 | 0.339 / 0.291 | 9.14 |
| 64 | 60b9a2b4 | 1,447,768 | 1,545,782 | 0.471 / 0.479 | 11.02 |
| 64 | aa2058c1 | 1,385,126 | 1,495,264 | 0.507 / 0.495 | 10.88 |
| 64 | ef2121f3 | 1,358,303 | 1,458,286 | 0.507 / 0.507 | 9.13 |

[P1 samples](results/ryzen-7945hx/reads-60b9a2b4-p1.json) · [P16 samples](results/ryzen-7945hx/reads-60b9a2b4-p16.json) · [P64 samples](results/ryzen-7945hx/reads-60b9a2b4-p64.json)

The receive-buffer build improved both deep-pipeline medians relative to aa2058c1. At P1 it improved SET and reduced GET throughput in this short trial. At 65,536 keys and 256-byte values, the maximum RSS reached 184.84 MiB versus 180.52 MiB for aa2058c1 and 178.13 MiB for ef2121f3. For 60b9a2b4, RSS was 183.62–184.76 MiB just after warmup and 183.70–184.84 MiB after 200,000 additional SETs. Process high-water marks include the executable and all allocator-backed storage.

## Direct SET acknowledgement

The two reverse-order rounds compared a2605d8f and its parent 60b9a2b4 with stock Redis, Valkey, Dragonfly and one additional peer profile per depth.

Both RIVET builds used the same 300 µs poll budget. Each fresh server held the full warmed key space before SET and GET. The tables show median throughput and p99. The raw files include every run, CPU usage and memory.

| Depth | Server | SET/s | GET/s | p99 SET/GET (ms) |
|---:|---|---:|---:|---:|
| 1 | a2605d8f | 45,314 | 41,376 | 0.259 / 0.291 |
| 1 | 60b9a2b4 | 43,689 | 43,390 | 0.275 / 0.271 |
| 1 | Redis | 35,389 | 34,006 | 0.379 / 0.399 |
| 1 | Valkey | 35,144 | 33,448 | 0.379 / 0.415 |
| 1 | Dragonfly | 37,333 | 36,922 | 0.367 / 0.355 |
| 1 | Dragonfly epoll 300 µs | 36,396 | 37,238 | 0.375 / 0.359 |
| 16 | a2605d8f | 539,089 | 636,842 | 0.351 / 0.307 |
| 16 | 60b9a2b4 | 544,221 | 642,087 | 0.347 / 0.295 |
| 16 | Redis | 462,479 | 504,958 | 0.471 / 0.451 |
| 16 | Valkey | 484,139 | 486,986 | 0.463 / 0.491 |
| 16 | Dragonfly | 374,160 | 374,499 | 0.763 / 0.715 |
| 16 | Redis 100 Hz | 491,725 | 518,048 | 0.443 / 0.455 |
| 64 | a2605d8f | 1,460,473 | 1,587,898 | 0.475 / 0.435 |
| 64 | 60b9a2b4 | 1,468,516 | 1,493,559 | 0.471 / 0.467 |
| 64 | Redis | 1,214,128 | 1,305,758 | 0.763 / 0.663 |
| 64 | Valkey | 1,159,619 | 1,230,763 | 0.863 / 0.735 |
| 64 | Dragonfly | 658,898 | 845,353 | 1.499 / 1.115 |
| 64 | Redis 100 Hz | 1,218,036 | 1,340,777 | 0.779 / 0.671 |

[P1 samples](results/ryzen-7945hx/direct-a2605d8f-p1.json) · [P16 samples](results/ryzen-7945hx/direct-a2605d8f-p16.json) · [P64 samples](results/ryzen-7945hx/direct-a2605d8f-p64.json)

Median SET/GET margins for a2605d8f against the fastest peer in each cell were P1 +21.4%/+11.1%, P16 +9.6%/+22.9%, P64 +19.9%/+18.4%.

## Plain TCP write probe

Four rounds compared a2605d8f and the TCP probe 17f111d3. Each build ran in first position twice and in second position twice.

Both RIVET builds used the same 300 µs poll budget. Each fresh server held the full warmed key space before SET and GET. The tables show median throughput and p99. The raw files include every run, CPU usage and memory.

| Depth | Server | SET/s | GET/s | p99 SET/GET (ms) |
|---:|---|---:|---:|---:|
| 1 | 17f111d3 | 42,793 | 42,049 | 0.283 / 0.283 |
| 1 | a2605d8f | 43,511 | 41,568 | 0.267 / 0.287 |
| 16 | 17f111d3 | 551,125 | 655,959 | 0.331 / 0.295 |
| 16 | a2605d8f | 535,522 | 662,509 | 0.355 / 0.299 |
| 64 | 17f111d3 | 1,453,839 | 1,593,444 | 0.487 / 0.463 |
| 64 | a2605d8f | 1,468,744 | 1,600,205 | 0.467 / 0.447 |

[P1 samples](results/ryzen-7945hx/tcp-17f111d3-p1.json) · [P16 samples](results/ryzen-7945hx/tcp-17f111d3-p16.json) · [P64 samples](results/ryzen-7945hx/tcp-17f111d3-p64.json)

Median SET/GET margins for 17f111d3 against its parent a2605d8f were P1 -1.7%/+1.2%, P16 +2.9%/-1.0%, P64 -1.0%/-0.4%.

## Reactor event interval

Two rounds in opposite order set the Tokio reactor event interval to 4, 16 or 61 and left it unset in a fourth arm. All four arms ran the same 08024d71 executable.

The connection count was eight, and bounded polling was 300 µs in each arm. Throughput and p99 are medians.

| Depth | Interval | SET/s | GET/s | p99 SET/GET (ms) |
|---:|---|---:|---:|---:|
| 1 | Unset | 42,106 | 42,524 | 0.283 / 0.275 |
| 1 | 4 | 42,772 | 43,750 | 0.279 / 0.275 |
| 1 | 16 | 42,900 | 43,164 | 0.287 / 0.275 |
| 1 | 61 | 42,140 | 43,687 | 0.283 / 0.271 |
| 16 | Unset | 552,786 | 666,470 | 0.363 / 0.295 |
| 16 | 4 | 548,196 | 656,712 | 0.339 / 0.295 |
| 16 | 16 | 557,683 | 661,473 | 0.351 / 0.287 |
| 16 | 61 | 530,944 | 644,340 | 0.347 / 0.303 |
| 64 | Unset | 1,481,686 | 1,584,853 | 0.511 / 0.443 |
| 64 | 4 | 1,422,638 | 1,500,280 | 0.511 / 0.463 |
| 64 | 16 | 1,481,721 | 1,565,012 | 0.479 / 0.479 |
| 64 | 61 | 1,439,302 | 1,570,613 | 0.515 / 0.495 |

[P1 samples](results/ryzen-7945hx/reactor-08024d71-p1.json) · [P16 samples](results/ryzen-7945hx/reactor-08024d71-p16.json) · [P64 samples](results/ryzen-7945hx/reactor-08024d71-p64.json)

## Compact keys and resident memory

Four rounds compared compact-key revision 2efcd96a with a2605d8f under the canonical P1/P16/P64 workloads. Both ran first in two rounds and second in two. Process memory was sampled after warmup, after SET and after GET. The table reports the maximum Linux VmHWM across those four runs.

The connection count was eight, and bounded polling was 300 µs in each arm. Throughput and p99 are medians.

| Depth | Build | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | 2efcd96a | 43,549 | 43,248 | 0.279 / 0.279 | 108.01 |
| 1 | a2605d8f | 42,517 | 42,838 | 0.279 / 0.283 | 183.23 |
| 16 | 2efcd96a | 538,943 | 671,160 | 0.335 / 0.287 | 8.48 |
| 16 | a2605d8f | 534,827 | 667,126 | 0.363 / 0.291 | 9.18 |
| 64 | 2efcd96a | 1,479,422 | 1,583,395 | 0.463 / 0.451 | 8.51 |
| 64 | a2605d8f | 1,464,251 | 1,574,887 | 0.467 / 0.515 | 9.18 |

[P1 samples](results/ryzen-7945hx/keys-2efcd96a-p1.json) · [P16 samples](results/ryzen-7945hx/keys-2efcd96a-p16.json) · [P64 samples](results/ryzen-7945hx/keys-2efcd96a-p64.json)

At 65,536 warmed keys the compact build used 107.50–107.99 MiB RSS before the timed commands, compared with 181.47–183.21 MiB on a2605d8f. After a further 200,000 SETs, private dirty memory was 101.23–101.73 MiB on the compact build and 175.36–176.82 MiB on its comparison build. Peak RSS fell by 75.22 MiB (41.1%).

## Socket backend on one core

Two reverse-order rounds on 2efcd96a compared the standard Tokio sockets with the optional Linux io_uring network backend using zero and 300 microseconds of bounded polling. The process descriptor census verified at least one live io_uring instance on every ring run. P1 used 120,000 requests per operation, and P16/P64 used 400,000.

Throughput and p99 are medians. Process CPU is the median share of a single core during each measured command.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Server CPU SET/GET |
|---:|---|---:|---:|---:|---:|
| 1 | Tokio | 43,050 | 44,111 | 0.283 / 0.267 | 99% / 100% |
| 1 | Ring | 27,868 | 25,972 | 0.503 / 0.515 | 54% / 50% |
| 1 | Ring300 | 13,798 | 12,863 | 0.959 / 0.979 | 73% / 70% |
| 16 | Tokio | 553,277 | 638,764 | 0.331 / 0.303 | 100% / 99% |
| 16 | Ring | 368,804 | 358,907 | 0.615 / 0.571 | 58% / 46% |
| 16 | Ring300 | 189,110 | 192,242 | 1.043 / 1.015 | 75% / 70% |
| 64 | Tokio | 1,530,582 | 1,566,044 | 0.443 / 0.467 | 100% / 96% |
| 64 | Ring | 959,431 | 1,261,880 | 0.959 / 0.735 | 72% / 73% |
| 64 | Ring300 | 744,331 | 789,151 | 1.203 / 1.139 | 88% / 86% |

[P1 samples](results/ryzen-7945hx/rings-2efcd96a-p1.json) · [P16 samples](results/ryzen-7945hx/rings-2efcd96a-p16.json) · [P64 samples](results/ryzen-7945hx/rings-2efcd96a-p64.json)

## System allocator and jemalloc

Four rounds compared the application-wide jemalloc 5.3 build b82b3214 with its system-allocator parent a2605d8f. Both builds used the full canonical P1/P16/P64 request counts and 300 microseconds of bounded polling. Each build ran first twice and second twice.

Throughput and p99 are medians. Process CPU is the median share of a single core during each measured command. Peak RSS is the largest observed per-process Linux VmHWM across all rounds.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Server CPU SET/GET | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Jemalloc | 44,217 | 43,352 | 0.271 / 0.279 | 100% / 100% | 190.94 |
| 1 | System | 43,367 | 41,748 | 0.279 / 0.287 | 100% / 100% | 182.85 |
| 16 | Jemalloc | 540,099 | 652,450 | 0.335 / 0.299 | 100% / 99% | 12.34 |
| 16 | System | 565,719 | 676,532 | 0.331 / 0.287 | 100% / 99% | 9.19 |
| 64 | Jemalloc | 1,503,844 | 1,595,835 | 0.455 / 0.447 | 100% / 96% | 12.36 |
| 64 | System | 1,468,765 | 1,572,638 | 0.475 / 0.463 | 99% / 99% | 9.19 |

[P1 samples](results/ryzen-7945hx/jemalloc-b82b3214-p1.json) · [P16 samples](results/ryzen-7945hx/jemalloc-b82b3214-p16.json) · [P64 samples](results/ryzen-7945hx/jemalloc-b82b3214-p64.json)

## Processor counters after compacting keys

Each of two opposite-order rounds attached six Linux userspace hardware counters to the existing threads of every measured server. The canonical key spaces, 8 connections and bounded 300 µs poll budget for both RIVET revisions were preserved. P1 used 90,000 timed requests per operation, P16 used 300,000 and P64 used 400,000. Default Dragonfly served as the P1 control and Redis as the P16/P64 control. Counter runs measure the entire command interval, including userspace polling between requests. Their throughput includes instrumentation overhead.

| Depth | Server | Operation | Instructions/req | Cycles/req | Cache misses/req | Branch misses/req |
|---:|---|---|---:|---:|---:|---:|
| 1 | 2efcd96a | SET | 85,296 | 56,965 | 114.57 | 421.72 |
| 1 | 2efcd96a | GET | 89,035 | 57,628 | 90.08 | 442.06 |
| 1 | a2605d8f | SET | 90,981 | 58,086 | 94.58 | 448.38 |
| 1 | a2605d8f | GET | 87,965 | 56,535 | 80.49 | 435.88 |
| 1 | Dragonfly | SET | 12,087 | 16,449 | 680.73 | 74.49 |
| 1 | Dragonfly | GET | 10,301 | 15,539 | 622.43 | 70.47 |
| 16 | 2efcd96a | SET | 7,372 | 4,661 | 15.53 | 30.18 |
| 16 | 2efcd96a | GET | 6,034 | 3,777 | 10.85 | 26.49 |
| 16 | a2605d8f | SET | 7,030 | 4,615 | 16.82 | 28.61 |
| 16 | a2605d8f | GET | 6,644 | 3,934 | 8.91 | 29.47 |
| 16 | Redis | SET | 5,223 | 2,315 | 35.17 | 9.45 |
| 16 | Redis | GET | 4,039 | 1,753 | 31.05 | 8.13 |
| 64 | 2efcd96a | SET | 3,295 | 1,845 | 5.62 | 9.33 |
| 64 | 2efcd96a | GET | 2,606 | 1,656 | 7.90 | 9.30 |
| 64 | a2605d8f | SET | 3,070 | 1,771 | 7.54 | 8.30 |
| 64 | a2605d8f | GET | 2,666 | 1,716 | 8.41 | 9.60 |
| 64 | Redis | SET | 5,119 | 1,875 | 10.80 | 4.97 |
| 64 | Redis | GET | 3,963 | 1,416 | 10.50 | 4.77 |

The running-to-enabled time ratio was at least 99.9% for every hardware event in every measured interval. Linux generic cache misses describe the events exposed by this guest PMU. The raw samples also contain cache references, total branches, software context switches and CPU time.

[P1 samples](results/ryzen-7945hx/counters-2efcd96a-p1.json) · [P16 samples](results/ryzen-7945hx/counters-2efcd96a-p16.json) · [P64 samples](results/ryzen-7945hx/counters-2efcd96a-p64.json)

## Six-round P16 control after compacting keys

The compact-key build 2efcd96a used 300 µs polling, and archived RC2 ran with its default settings. Each fresh server processed one million SETs and one million GETs after filling all 1,024 keys. Six balanced rounds placed each build in every position once and covered every distinct adjacent ordering once. The four competitor profiles included Redis at standard and 100 Hz settings, Valkey and Dragonfly.

| Server | SET/s [min–max] | GET/s [min–max] | p99 SET/GET (ms) |
|---|---:|---:|---:|
| Compact | 552,957 [524,109–558,659] | 657,679 [637,349–679,348] | 0.339 / 0.295 |
| Archived | 465,350 [449,640–477,783] | 557,035 [543,478–581,395] | 0.459 / 0.375 |
| Redis | 476,712 [465,549–496,278] | 496,149 [488,281–552,486] | 0.455 / 0.459 |
| Valkey | 471,476 [461,467–484,496] | 484,202 [455,788–507,099] | 0.475 / 0.479 |
| Dragonfly | 360,167 [351,000–369,413] | 372,927 [355,872–379,795] | 0.743 / 0.703 |
| Redis100 | 473,822 [451,060–489,237] | 489,000 [472,144–526,593] | 0.455 / 0.463 |

SET exceeded the fastest peer median (Redis) by 16.0%. The compact build reached the 20% margin against the fastest peer in 0 of six individual rounds. The 20% throughput threshold in this comparison was 572,055 requests/s.
GET exceeded the fastest peer median (Redis) by 32.6%. The compact build reached the 20% margin against the fastest peer in 5 of six individual rounds. The 20% throughput threshold in this comparison was 595,379 requests/s.

[All 36 server runs](results/ryzen-7945hx/control-2efcd96a-p16.json)

## Single-reactor scheduling for eight connections

Four rounds at each depth ran the same 16ee9810 executable with RIVET_SOCKET_GROUP absent or set to 1. Both arms ran first twice and second twice. Eight connections used the full canonical workloads with a 300 µs poll budget. The tables give the medians of all four measurements. Each file includes per-run client/server CPU and process memory.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Server CPU SET/GET |
|---:|---|---:|---:|---:|---:|
| 1 | Default | 43,183 | 42,997 | 0.275 / 0.283 | 100% / 100% |
| 1 | Group | 43,572 | 42,932 | 0.275 / 0.279 | 100% / 100% |
| 16 | Default | 542,164 | 667,905 | 0.343 / 0.287 | 100% / 99% |
| 16 | Group | 523,758 | 663,645 | 0.355 / 0.299 | 100% / 99% |
| 64 | Default | 1,483,812 | 1,608,158 | 0.455 / 0.459 | 99% / 97% |
| 64 | Group | 1,517,509 | 1,528,374 | 0.447 / 0.487 | 97% / 99% |

Changes in median SET/GET throughput with RIVET_SOCKET_GROUP=1 were P1 +0.9%/-0.1%, P16 -3.4%/-0.6%, P64 +2.3%/-5.0%.

[P1 samples](results/ryzen-7945hx/sockets-16ee9810-p1.json) · [P16 samples](results/ryzen-7945hx/sockets-16ee9810-p16.json) · [P64 samples](results/ryzen-7945hx/sockets-16ee9810-p64.json)

## Reusing short value buffers

Four rounds compared value-buffer revision fbf3d884 with compact-key parent 2efcd96a under the canonical P1/P16/P64 workloads. Both ran first in two rounds and second in two. Process memory was sampled after warmup, after SET and after GET. The table reports the maximum Linux VmHWM across those four runs.

The connection count was eight, and bounded polling was 300 µs in each arm. Throughput and p99 are medians.

| Depth | Build | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | fbf3d884 | 42,810 | 42,914 | 0.287 / 0.279 | 51.72 |
| 1 | 2efcd96a | 42,141 | 43,239 | 0.283 / 0.275 | 108.20 |
| 16 | fbf3d884 | 539,905 | 659,633 | 0.343 / 0.283 | 10.62 |
| 16 | 2efcd96a | 536,337 | 652,572 | 0.347 / 0.291 | 8.49 |
| 64 | fbf3d884 | 1,524,488 | 1,615,617 | 0.443 / 0.467 | 10.66 |
| 64 | 2efcd96a | 1,490,556 | 1,562,806 | 0.455 / 0.463 | 8.50 |

[P1 samples](results/ryzen-7945hx/values-fbf3d884-p1.json) · [P16 samples](results/ryzen-7945hx/values-fbf3d884-p16.json) · [P64 samples](results/ryzen-7945hx/values-fbf3d884-p64.json)

Peak RSS fell by 56.48 MiB (52.2%) in the 65,536-key P1 workload. At 1,024 keys the largest observed peak rose by 2.13 MiB at P16 and 2.16 MiB at P64.

## Ordered linking on a2605d8f

The ordered-link executable was compared with the standard build of the same a2605d8f source.

Both profiles used eight connections, a 300 µs bounded poll budget and the canonical request/key counts. One round ran each profile in forward order and one in reverse. The table gives the median of both samples.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | Ordered | 44,008 | 43,483 | 0.275 / 0.271 | 184.12 |
| 1 | Standard | 42,774 | 42,751 | 0.279 / 0.283 | 181.88 |
| 16 | Ordered | 561,609 | 673,744 | 0.331 / 0.291 | 10.66 |
| 16 | Standard | 553,785 | 678,531 | 0.351 / 0.291 | 9.18 |
| 64 | Ordered | 1,477,560 | 1,634,209 | 0.467 / 0.447 | 10.71 |
| 64 | Standard | 1,472,928 | 1,571,667 | 0.471 / 0.459 | 9.18 |

[P1 samples](results/ryzen-7945hx/ordered-a2605d8f-p1.json) · [P16 samples](results/ryzen-7945hx/ordered-a2605d8f-p16.json) · [P64 samples](results/ryzen-7945hx/ordered-a2605d8f-p64.json)

## mimalloc on a2605d8f

Revision 6a8aceba substitutes mimalloc 3.7.2 for the standard Rust heap allocator. The comparison used its direct parent a2605d8f.

Both profiles used eight connections, a 300 µs bounded poll budget and the canonical request/key counts. One round ran each profile in forward order and one in reverse. The table gives the median of both samples.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | Mimalloc | 43,160 | 44,403 | 0.275 / 0.271 | 211.28 |
| 1 | Standard | 44,310 | 42,556 | 0.279 / 0.283 | 183.06 |
| 16 | Mimalloc | 551,578 | 675,712 | 0.355 / 0.291 | 13.13 |
| 16 | Standard | 567,288 | 669,133 | 0.327 / 0.283 | 9.21 |
| 64 | Mimalloc | 1,473,772 | 1,589,674 | 0.475 / 0.467 | 13.13 |
| 64 | Standard | 1,454,577 | 1,590,832 | 0.455 / 0.483 | 9.17 |

[P1 samples](results/ryzen-7945hx/mimalloc-6a8aceba-p1.json) · [P16 samples](results/ryzen-7945hx/mimalloc-6a8aceba-p16.json) · [P64 samples](results/ryzen-7945hx/mimalloc-6a8aceba-p64.json)

## x86-64-v3 on compact keys

A build targeting x86-64-v3 was compared with the standard x86-64 executable from the same 2efcd96a source.

Both profiles used eight connections, a 300 µs bounded poll budget and the canonical request/key counts. One round ran each profile in forward order and one in reverse. The table gives the median of both samples.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | V3 | 42,671 | 43,158 | 0.283 / 0.287 | 109.57 |
| 1 | Standard | 42,814 | 42,796 | 0.283 / 0.275 | 108.24 |
| 16 | V3 | 555,769 | 658,846 | 0.335 / 0.299 | 10.25 |
| 16 | Standard | 554,099 | 649,394 | 0.343 / 0.307 | 8.47 |
| 64 | V3 | 1,486,140 | 1,509,860 | 0.467 / 0.483 | 10.27 |
| 64 | Standard | 1,488,506 | 1,639,885 | 0.459 / 0.443 | 8.51 |

[P1 samples](results/ryzen-7945hx/v3-2efcd96a-p1.json) · [P16 samples](results/ryzen-7945hx/v3-2efcd96a-p16.json) · [P64 samples](results/ryzen-7945hx/v3-2efcd96a-p64.json)

## Inline history entries

The f2f25553 build was compared with its standard a2605d8f predecessor using the same release profile.

Both profiles used eight connections, a 300 µs bounded poll budget and the canonical request/key counts. One round ran each profile in forward order and one in reverse. The table gives the median of both samples.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | Inline | 43,327 | 43,380 | 0.279 / 0.275 | 184.49 |
| 1 | Standard | 43,641 | 43,343 | 0.279 / 0.279 | 183.11 |
| 16 | Inline | 547,687 | 658,979 | 0.363 / 0.303 | 10.89 |
| 16 | Standard | 552,337 | 656,633 | 0.335 / 0.295 | 9.17 |
| 64 | Inline | 1,494,867 | 1,618,294 | 0.479 / 0.459 | 10.93 |
| 64 | Standard | 1,479,462 | 1,611,306 | 0.471 / 0.479 | 9.20 |

[P1 samples](results/ryzen-7945hx/inline-f2f25553-p1.json) · [P16 samples](results/ryzen-7945hx/inline-f2f25553-p16.json) · [P64 samples](results/ryzen-7945hx/inline-f2f25553-p64.json)

## Revision accounting and equal-value ownership

Six rounds at each depth measured all six possible orders of 36b63b3c, 91fd370f and f38207d5. All builds used the standard Redis Benchmark SET/GET workloads and a 300 µs poll budget.

Throughput and p99 are medians. The client always used eight live connections.

| Depth | Revision or peer | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | 36b63b3c | 43,893 | 43,815 | 0.275 / 0.283 | 49.53 |
| 1 | 91fd370f | 43,875 | 43,550 | 0.267 / 0.271 | 49.73 |
| 1 | f38207d5 | 44,087 | 43,630 | 0.271 / 0.275 | 50.29 |
| 16 | 36b63b3c | 554,180 | 675,687 | 0.335 / 0.287 | 8.54 |
| 16 | 91fd370f | 550,661 | 663,627 | 0.347 / 0.291 | 8.77 |
| 16 | f38207d5 | 560,541 | 674,779 | 0.343 / 0.291 | 8.48 |
| 64 | 36b63b3c | 1,510,689 | 1,607,892 | 0.459 / 0.479 | 8.54 |
| 64 | 91fd370f | 1,512,881 | 1,653,039 | 0.451 / 0.427 | 8.77 |
| 64 | f38207d5 | 1,503,859 | 1,602,678 | 0.463 / 0.459 | 8.50 |

[P1 samples](results/ryzen-7945hx/revisions-f38207d5-p1.json) · [P16 samples](results/ryzen-7945hx/revisions-f38207d5-p16.json) · [P64 samples](results/ryzen-7945hx/revisions-f38207d5-p64.json)

## Independent random key and value suffixes

The stock Redis Benchmark custom SET command randomized the key and the final 12 ASCII digits of its payload independently. The ordinary GET command used the same key template. Values kept their canonical total lengths. Before timing, the driver saved eight random key/value reads. After timing, it re-read those keys, checked the expected data format and counted the keys with new values. The two rounds used exact opposite participant orders and included all three default peer servers.

Throughput and p99 are medians. The client always used eight live connections.

| Depth | Revision or peer | SET/s | GET/s | p99 SET/GET (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|
| 1 | 36b63b3c | 43,554 | 43,441 | 0.275 / 0.267 | 49.70 |
| 1 | 91fd370f | 44,140 | 44,042 | 0.271 / 0.271 | 49.82 |
| 1 | f38207d5 | 42,956 | 43,491 | 0.279 / 0.271 | 49.71 |
| 1 | Redis | 34,683 | 36,180 | 0.399 / 0.379 | 38.27 |
| 1 | Valkey | 36,880 | 34,452 | 0.387 / 0.403 | 31.66 |
| 1 | Dragonfly | 36,079 | 37,238 | 0.383 / 0.367 | 45.74 |
| 16 | 36b63b3c | 531,763 | 686,049 | 0.351 / 0.283 | 8.81 |
| 16 | 91fd370f | 529,932 | 658,528 | 0.371 / 0.303 | 9.01 |
| 16 | f38207d5 | 553,714 | 656,356 | 0.339 / 0.291 | 8.82 |
| 16 | Redis | 487,980 | 522,999 | 0.443 / 0.471 | 13.84 |
| 16 | Valkey | 470,760 | 494,324 | 0.475 / 0.491 | 7.94 |
| 16 | Dragonfly | 351,695 | 352,823 | 0.791 / 0.739 | 27.58 |
| 64 | 36b63b3c | 1,489,673 | 1,628,202 | 0.451 / 0.439 | 8.89 |
| 64 | 91fd370f | 1,417,214 | 1,622,499 | 0.515 / 0.471 | 9.04 |
| 64 | f38207d5 | 1,464,488 | 1,570,368 | 0.491 / 0.467 | 8.85 |
| 64 | Redis | 1,233,593 | 1,331,803 | 0.771 / 0.695 | 13.89 |
| 64 | Valkey | 1,172,636 | 1,281,321 | 0.851 / 0.739 | 7.93 |
| 64 | Dragonfly | 693,789 | 857,655 | 1.431 / 1.151 | 27.66 |

The randomly selected keys changed payload in 273 of 287 before/after checks. Duplicate keys in one random sample were counted once.

[P1 samples](results/ryzen-7945hx/changing-f38207d5-p1.json) · [P16 samples](results/ryzen-7945hx/changing-f38207d5-p16.json) · [P64 samples](results/ryzen-7945hx/changing-f38207d5-p64.json)

## Direct epoll for complete TCP sessions

Six rounds compared acf417a3 using either the default socket path or RIVET_EXPERIMENTAL_EPOLL=1 with the preceding fbf3d884. Every arm used the Tokio backend and a 300 µs polling interval. Each of the six possible run orders occurred once per depth. The stock client used eight live connections and the canonical key and payload sizes.

| Depth | Profile | SET/s | GET/s | p99 SET/GET (ms) | Server CPU SET/GET |
|---:|---|---:|---:|---:|---:|
| 1 | Default | 43,568 | 43,644 | 0.275 / 0.275 | 100% / 100% |
| 1 | Epoll | 43,802 | 43,749 | 0.271 / 0.271 | 100% / 100% |
| 1 | Predecessor | 43,544 | 42,396 | 0.271 / 0.283 | 100% / 100% |
| 16 | Default | 556,638 | 658,113 | 0.335 / 0.299 | 99% / 100% |
| 16 | Epoll | 551,572 | 671,594 | 0.347 / 0.291 | 99% / 99% |
| 16 | Predecessor | 545,256 | 670,483 | 0.351 / 0.279 | 100% / 100% |
| 64 | Default | 1,490,945 | 1,712,619 | 0.487 / 0.455 | 98% / 97% |
| 64 | Epoll | 1,490,397 | 1,597,563 | 0.467 / 0.451 | 97% / 101% |
| 64 | Predecessor | 1,485,973 | 1,607,777 | 0.463 / 0.459 | 98% / 100% |

The direct backend changed SET/GET throughput relative to the same executable with the setting absent by P1 +0.5%/+0.2%, P16 -0.9%/+2.0%, P64 -0.0%/-6.7%.

After each timed sample the driver held eight additional sockets open, sent PING on each, matched the fds to established TCP connections and counted registrations in the server’s epoll fdinfo tables. Duplicated epoll descriptors appear separately.

| Profile | Held sockets per epoll fd | Registrations targeting another epoll fd | Samples |
|---|---|---:|---:|
| Default | 8, 8 | 0 | 18 |
| Epoll | 0, 0, 8 | 2 | 18 |
| Predecessor | 8, 8 | 0 | 18 |

[P1 samples](results/ryzen-7945hx/epoll-acf417a3-p1.json) · [P16 samples](results/ryzen-7945hx/epoll-acf417a3-p16.json) · [P64 samples](results/ryzen-7945hx/epoll-acf417a3-p64.json)

## Additional builds from the RC3 source

RC3 was compared with 2d7f6d61 (cache write eligibility within the current locked batch), 7098e96e (reuse matching field boundaries in a pipeline) and a linker-ordered build. Every participant ran on a dedicated single worker with 300 µs bounded polling. The four balanced rounds at each depth put each build in every position once. Each GET and SET used the same number of requests, sizes and connection count as the corresponding main release workload.

| Depth | Build | SET/s | GET/s | p99 SET/GET (ms) | SET/GET change from RC3 |
|---:|---|---:|---:|---:|---:|
| 1 | RC3 | 43,113 | 43,392 | 0.275 / 0.275 | reference |
| 1 | Batch write eligibility | 43,816 | 43,466 | 0.271 / 0.271 | +1.6%/+0.2% |
| 1 | Validated field boundaries | 42,257 | 41,797 | 0.279 / 0.283 | -2.0%/-3.7% |
| 1 | Linker ordering | 42,951 | 42,868 | 0.279 / 0.279 | -0.4%/-1.2% |
| 16 | RC3 | 556,773 | 668,227 | 0.335 / 0.283 | reference |
| 16 | Batch write eligibility | 535,621 | 649,550 | 0.355 / 0.287 | -3.8%/-2.8% |
| 16 | Validated field boundaries | 539,976 | 649,592 | 0.351 / 0.291 | -3.0%/-2.8% |
| 16 | Linker ordering | 540,819 | 668,896 | 0.327 / 0.279 | -2.9%/+0.1% |
| 64 | RC3 | 1,479,983 | 1,557,772 | 0.487 / 0.471 | reference |
| 64 | Batch write eligibility | 1,543,299 | 1,605,205 | 0.439 / 0.463 | +4.3%/+3.0% |
| 64 | Validated field boundaries | 1,541,022 | 1,565,016 | 0.447 / 0.479 | +4.1%/+0.5% |
| 64 | Linker ordering | 1,513,542 | 1,536,284 | 0.443 / 0.511 | +2.3%/-1.4% |

Reusing write eligibility increased both P64 medians and reduced both P16 medians in this comparison. Results for the other two builds also depended on workload depth.

[P1 samples](results/ryzen-7945hx/applications-rc3-p1.json) · [P16 samples](results/ryzen-7945hx/applications-rc3-p16.json) · [P64 samples](results/ryzen-7945hx/applications-rc3-p64.json)
