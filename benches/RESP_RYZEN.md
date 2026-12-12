# Ryzen 9 7945HX standalone RESP benchmarks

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
