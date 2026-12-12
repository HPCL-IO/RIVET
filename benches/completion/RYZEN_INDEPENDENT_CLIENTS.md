# Four independent stock clients on Ryzen 9 7945HX

Four single-thread Redis Benchmark 8.10.5 processes used two connections each. The server retained one CPU (4) and a total of eight live load connections. The four clients ran on guest CPUs 6, 8, 10 and 12, corresponding to distinct physical core IDs. They drew independent random key sequences from four recorded seeds. A shared start barrier released all four processes. Throughput uses the total verified command count divided by wall time from release to the last client exit. Each client reported its own p99, CPU times, context switches and local duration. Raw sample rows preserve each observation.

Each operation ran in six balanced rounds against RC3, the minimal C ABI server, Redis, Valkey, Dragonfly and the strongest extra peer configuration from the original selection. After every timed interval the harness read all values in the keyspace. SET changed previously seeded marker bytes to the independently verified stock payload. The reported latency interval gives the medians of the lowest and highest client p99 in each round. CPU percentages use one logical core as 100%. [Scheduling, core and network controls](../RYZEN_LOOPBACK.md)

Run `python tools/check_independent_clients.py` from the repository root to recompute all six comparisons. The checker uses the total number of commands and the last process exit for each interval. It verifies the four recorded CPU assignments, seeds, client counts, p99 ranges, keyspace readback, release digest and round order. The minimal server is a diagnostic and is excluded from the peer ranking. [Checker](../../tools/check_independent_clients.py)

## P1 on private loopback

Each operation ran 400,000 requests over 65,536 preloaded keys. [Full samples and all four client rows](../results/ryzen-7945hx/independent-clients/four-process-private-p1.json)

| Server | Operation | Median requests/s [min–max] | Client p99 range (ms) | Server user/system CPU | Four clients user/system CPU |
|---|---|---:|---:|---:|---:|
| RC3 | SET | 96,953 [96,385–99,078] | 0.107–0.111 | 17% / 83% | 18% / 110% |
| RC3 | GET | 100,455 [99,397–100,578] | 0.111–0.111 | 16% / 84% | 18% / 112% |
| Minimal epoll/C ABI | SET | 116,557 [115,780–117,100] | 0.127–0.135 | 9% / 91% | 20% / 129% |
| Minimal epoll/C ABI | GET | 118,875 [117,859–119,655] | 0.127–0.127 | 7% / 93% | 23% / 129% |
| Redis | SET | 101,890 [100,791–102,476] | 0.111–0.111 | 12% / 87% | 19% / 117% |
| Redis | GET | 103,312 [102,606–104,382] | 0.111–0.111 | 12% / 88% | 21% / 117% |
| Valkey | SET | 100,813 [99,030–102,397] | 0.111–0.115 | 14% / 86% | 19% / 116% |
| Valkey | GET | 102,052 [100,777–103,447] | 0.111–0.111 | 12% / 88% | 21% / 117% |
| Dragonfly | SET | 84,962 [84,129–85,223] | 0.127–0.127 | 18% / 82% | 16% / 98% |
| Dragonfly | GET | 87,384 [87,065–88,272] | 0.119–0.119 | 16% / 83% | 17% / 101% |
| Dragonfly epoll 300 µs | SET | 85,500 [84,818–85,702] | 0.127–0.127 | 18% / 82% | 16% / 99% |
| Dragonfly epoll 300 µs | GET | 87,140 [86,048–87,545] | 0.123–0.127 | 16% / 84% | 18% / 100% |

RC3 processed 96,953 SET/s, -4.8% relative to Redis at 101,890/s. The minimal epoll server reached 116,557/s.

RC3 processed 100,455 GET/s, -2.8% relative to Redis at 103,312/s. The minimal epoll server reached 118,875/s.

## P16 on private loopback

Each operation ran 4,000,000 requests over 1,024 preloaded keys. [Full samples and all four client rows](../results/ryzen-7945hx/independent-clients/four-process-private-deep.json)

| Server | Operation | Median requests/s [min–max] | Client p99 range (ms) | Server user/system CPU | Four clients user/system CPU |
|---|---|---:|---:|---:|---:|
| RC3 | SET | 1,286,768 [1,276,970–1,294,034] | 0.127–0.127 | 28% / 71% | 23% / 96% |
| RC3 | GET | 1,427,962 [1,419,648–1,435,428] | 0.119–0.119 | 23% / 77% | 26% / 103% |
| Minimal epoll/C ABI | SET | 1,586,752 [1,579,243–1,592,310] | 0.151–0.151 | 19% / 81% | 27% / 114% |
| Minimal epoll/C ABI | GET | 1,706,074 [1,690,057–1,732,835] | 0.143–0.143 | 14% / 86% | 28% / 121% |
| Redis | SET | 1,162,042 [1,128,131–1,168,661] | 0.155–0.159 | 37% / 63% | 23% / 86% |
| Redis | GET | 1,252,713 [1,214,850–1,266,000] | 0.143–0.143 | 30% / 70% | 24% / 94% |
| Valkey | SET | 1,077,122 [1,062,365–1,085,606] | 0.167–0.167 | 40% / 60% | 21% / 83% |
| Valkey | GET | 1,166,540 [1,136,150–1,173,541] | 0.155–0.159 | 36% / 64% | 23% / 88% |
| Dragonfly | SET | 680,414 [672,460–684,642] | 0.263–0.263 | 62% / 38% | 13% / 53% |
| Dragonfly | GET | 715,620 [711,440–718,985] | 0.255–0.255 | 55% / 45% | 14% / 54% |
| Redis 100 Hz | SET | 1,161,243 [1,147,508–1,164,646] | 0.159–0.159 | 38% / 62% | 23% / 88% |
| Redis 100 Hz | GET | 1,256,554 [1,244,511–1,266,319] | 0.143–0.143 | 32% / 67% | 26% / 92% |

RC3 processed 1,286,768 SET/s, +10.7% relative to Redis at 1,162,042/s. The minimal epoll server reached 1,586,752/s.

RC3 processed 1,427,962 GET/s, +13.6% relative to Redis 100 Hz at 1,256,554/s. The minimal epoll server reached 1,706,074/s.

## P64 on private loopback

Each operation ran 4,000,000 requests over 1,024 preloaded keys. [Full samples and all four client rows](../results/ryzen-7945hx/independent-clients/four-process-private-deep.json)

| Server | Operation | Median requests/s [min–max] | Client p99 range (ms) | Server user/system CPU | Four clients user/system CPU |
|---|---|---:|---:|---:|---:|
| RC3 | SET | 3,142,100 [3,128,303–3,167,170] | 0.195–0.199 | 51% / 49% | 25% / 65% |
| RC3 | GET | 3,891,816 [3,762,838–3,906,117] | 0.159–0.159 | 43% / 56% | 36% / 77% |
| Minimal epoll/C ABI | SET | 4,019,489 [3,975,960–4,053,387] | 0.231–0.235 | 41% / 59% | 35% / 78% |
| Minimal epoll/C ABI | GET | 4,745,036 [4,666,696–4,793,287] | 0.191–0.191 | 31% / 68% | 39% / 94% |
| Redis | SET | 2,291,627 [2,266,585–2,306,591] | 0.311–0.311 | 66% / 33% | 21% / 51% |
| Redis | GET | 2,701,146 [2,642,901–2,714,847] | 0.263–0.267 | 59% / 40% | 26% / 58% |
| Valkey | SET | 2,021,629 [1,932,723–2,048,782] | 0.355–0.355 | 71% / 29% | 19% / 45% |
| Valkey | GET | 2,384,945 [2,299,869–2,396,377] | 0.299–0.299 | 63% / 36% | 23% / 52% |
| Dragonfly | SET | 1,034,054 [1,032,433–1,040,878] | 0.711–0.711 | 84% / 16% | 10% / 24% |
| Dragonfly | GET | 1,049,480 [1,034,327–1,055,571] | 0.735–0.743 | 70% / 29% | 11% / 28% |
| Redis 100 Hz | SET | 2,292,614 [2,285,647–2,311,822] | 0.311–0.311 | 65% / 35% | 23% / 50% |
| Redis 100 Hz | GET | 2,708,808 [2,686,194–2,733,032] | 0.263–0.263 | 58% / 41% | 28% / 56% |

RC3 processed 3,142,100 SET/s, +37.1% relative to Redis 100 Hz at 2,292,614/s. The minimal epoll server reached 4,019,489/s.

RC3 processed 3,891,816 GET/s, +43.7% relative to Redis 100 Hz at 2,708,808/s. The minimal epoll server reached 4,745,036/s.

## RC4 and two server schedulers in the private network

Four balanced rounds compared RC4 (9f918891), the yield after socket write build (2bcc8a11), the experimental shared epoll loop (acf417a3) and Redis 8.10.5. The client processes used the same four cores and eight sockets, with a total of 200,000 commands per operation. Each RIVET server used one worker and a 300 µs maximum polling interval. An untimed check observed all eight established sockets on the shared epoll descriptor and a nested epoll registration. Distinct source revisions include additional differences between the three executables.

| Server | Command | Median requests/s [min–max] | Versus Redis | Pairs above Redis | Client p99 range (ms) | Server/client CPU |
|---|---|---:|---:|---:|---:|---:|
| RC4 | SET | 92,399 [91,328–94,276] | -6.0% | 0 | 0.119–0.119 | 100% / 126% |
| RC4 | GET | 97,332 [95,640–97,402] | -2.7% | 1 | 0.111–0.111 | 100% / 133% |
| Yield after socket write | SET | 94,932 [93,227–97,125] | -3.5% | 0 | 0.143–0.147 | 100% / 131% |
| Yield after socket write | GET | 98,092 [92,803–99,315] | -1.9% | 1 | 0.139–0.139 | 100% / 136% |
| Shared epoll | SET | 86,585 [85,289–87,060] | -12.0% | 0 | 0.123–0.127 | 100% / 120% |
| Shared epoll | GET | 89,189 [87,108–90,632] | -10.8% | 0 | 0.115–0.119 | 100% / 125% |
| Redis 8.10.5 | SET | 98,337 [97,127–100,438] | +0.0% | — | 0.115–0.119 | 99% / 137% |
| Redis 8.10.5 | GET | 100,032 [95,627–101,677] | +0.0% | — | 0.115–0.119 | 99% / 141% |

[All verified intervals and individual client timings](../results/ryzen-7945hx/independent-clients/private-scheduling.json) · [Harness](scheduling.py)
