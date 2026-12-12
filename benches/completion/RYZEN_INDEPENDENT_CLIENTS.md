# Four independent stock clients on Ryzen 9 7945HX

Four single-thread Redis Benchmark 8.10.5 processes used two connections each. The server retained one CPU (4) and a total of eight live load connections. The four clients ran on guest CPUs 6, 8, 10 and 12, corresponding to distinct physical core IDs. They drew independent random key sequences from four recorded seeds. A shared start barrier released all four processes. Throughput uses the total verified command count divided by wall time from release to the last client exit. Each client reported its own p99, CPU times, context switches and local duration. Raw sample rows preserve each observation.

Each operation ran in six balanced rounds against RC3, the minimal C ABI server, Redis, Valkey, Dragonfly and the strongest extra peer configuration from the original selection. After every timed interval the harness read all values in the keyspace. SET changed previously seeded marker bytes to the independently verified stock payload. The reported latency interval gives the medians of the lowest and highest client p99 in each round. CPU percentages use one logical core as 100%. [Scheduling, core and network controls](../RYZEN_LOOPBACK.md)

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
