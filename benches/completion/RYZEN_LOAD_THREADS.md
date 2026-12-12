# Four-thread stock client on Ryzen 9 7945HX

The server used CPU 4. Four stock Redis Benchmark threads shared guest CPUs 6, 8, 10 and 12, each representing a different physical core ID in the guest. Each case used eight or 128 connections and a 300 µs bounded poll budget for both RC3 and the minimal epoll server. Six fresh server processes per participant covered all six positions per depth. Every tested key was read and checked in full after each SET and GET interval. SET and GET order alternated by round. The raw files contain separate user time, system time, voluntary context switches and involuntary context switches for server and client. Percentages refer to one logical CPU and may exceed 100% for the client.

Redis Benchmark 8.10.5 allows a multithreaded event loop to exit from its 250 ms throughput callback after the request target has been reached. This affects the elapsed time in CSV throughput even when output is quiet. For the 144 short P16 and P64 intervals below, the elapsed duration inferred from the client's request count and rate was within 4.0 ms of a multiple of 250 ms. Short runs therefore lack the resolution to rank servers whose elapsed times fall on the same tick. The latency histograms and measured user/system CPU remain separate observations. [Redis Benchmark source](https://github.com/redis/redis/blob/8.10.5/src/redis-benchmark.c#L1592-L1606)

## P16, 8 connections, 1,000,000 requests per command

Each load thread served 2 connections. Throughput and p99 are medians across six rounds. [Complete raw sample](../results/ryzen-7945hx/threaded-c8-deep.json)

| Server | SET/s [min–max] | SET p99 (ms) | GET/s [min–max] | GET p99 (ms) |
|---|---:|---:|---:|---:|
| RC3 | 570,776 [499,500–571,102] | 0.343 | 666,222 [665,779–666,222] | 0.275 |
| Minimal epoll/C ABI | 570,776 [499,500–571,102] | 0.331 | 666,222 [665,779–666,222] | 0.255 |
| Redis | 444,050 [443,853–499,500] | 0.435 | 535,263 [499,500–570,776] | 0.375 |
| Valkey | 444,050 [443,853–444,050] | 0.463 | 499,500 [499,500–570,776] | 0.395 |
| Dragonfly | 363,306 [363,240–363,372] | 0.727 | 399,521 [399,361–443,853] | 0.639 |
| Redis 100 Hz | 444,148 [444,050–499,500] | 0.443 | 570,776 [499,500–571,102] | 0.387 |

| Server | Operation | Server user/system CPU | Client user/system CPU | Server voluntary/involuntary switches per 1k | Client voluntary/involuntary switches per 1k |
|---|---|---:|---:|---:|---:|
| RC3 | SET | 52%/44% | 20%/79% | 0.01/0.01 | 55.11/0.00 |
| RC3 | GET | 53%/40% | 22%/87% | 0.01/0.01 | 45.67/0.00 |
| Minimal epoll/C ABI | SET | 31%/65% | 21%/82% | 0.01/0.01 | 54.27/0.00 |
| Minimal epoll/C ABI | GET | 27%/63% | 26%/92% | 0.01/0.00 | 45.72/0.00 |
| Redis | SET | 31%/34% | 19%/74% | 14.13/0.00 | 51.79/0.01 |
| Redis | GET | 27%/27% | 21%/70% | 14.72/0.00 | 45.78/0.00 |
| Valkey | SET | 35%/32% | 19%/72% | 12.83/0.00 | 50.36/0.00 |
| Valkey | GET | 29%/26% | 20%/76% | 13.51/0.00 | 45.29/0.00 |
| Dragonfly | SET | 58%/24% | 14%/54% | 6.99/0.00 | 49.16/0.00 |
| Dragonfly | GET | 54%/24% | 16%/52% | 7.58/0.00 | 48.06/0.00 |
| Redis 100 Hz | SET | 32%/34% | 19%/70% | 13.45/0.00 | 50.89/0.00 |
| Redis 100 Hz | GET | 29%/29% | 18%/62% | 14.46/0.00 | 46.00/0.00 |

RC3 processed 570,776 SET/s. Its margin against Redis 100 Hz, the fastest peer at 444,148/s, was +28.5%. The minimal epoll loop differed from RC3 by +0.0%.

RC3 processed 666,222 GET/s. Its margin against Redis 100 Hz, the fastest peer at 570,776/s, was +16.7%. The minimal epoll loop differed from RC3 by +0.0%.

## P64, 8 connections, 500,000 requests per command

Each load thread served 2 connections. Throughput and p99 are medians across six rounds. [Complete raw sample](../results/ryzen-7945hx/threaded-c8-deep.json)

| Server | SET/s [min–max] | SET p99 (ms) | GET/s [min–max] | GET p99 (ms) |
|---|---:|---:|---:|---:|
| RC3 | 998,068 [996,080–998,068] | 0.443 | 998,068 [996,080–1,000,064] | 0.479 |
| Minimal epoll/C ABI | 998,068 [998,020–998,068] | 0.451 | 998,068 [996,080–998,068] | 0.495 |
| Redis | 998,068 [998,068–998,068] | 0.735 | 997,074 [996,080–998,068] | 0.683 |
| Valkey | 998,068 [996,080–998,068] | 0.815 | 998,068 [998,062–998,068] | 0.715 |
| Dragonfly | 664,936 [498,536–665,822] | 1.467 | 665,818 [664,936–665,822] | 1.047 |
| Redis 100 Hz | 997,074 [996,080–998,068] | 0.755 | 998,068 [996,080–998,068] | 0.671 |

| Server | Operation | Server user/system CPU | Client user/system CPU | Server voluntary/involuntary switches per 1k | Client voluntary/involuntary switches per 1k |
|---|---|---:|---:|---:|---:|
| RC3 | SET | 37%/27% | 42%/130% | 0.01/0.00 | 18.56/0.01 |
| RC3 | GET | 35%/23% | 34%/130% | 0.02/0.00 | 19.07/0.00 |
| Minimal epoll/C ABI | SET | 22%/41% | 40%/119% | 0.01/0.00 | 18.41/0.01 |
| Minimal epoll/C ABI | GET | 19%/38% | 38%/143% | 0.01/0.00 | 19.25/0.00 |
| Redis | SET | 49%/17% | 31%/84% | 1.93/0.00 | 14.32/0.00 |
| Redis | GET | 37%/22% | 29%/108% | 2.73/0.00 | 18.34/0.00 |
| Valkey | SET | 52%/19% | 26%/78% | 1.61/0.00 | 14.09/0.00 |
| Valkey | GET | 47%/14% | 34%/92% | 2.34/0.00 | 17.69/0.00 |
| Dragonfly | SET | 71%/11% | 16%/44% | 0.95/0.00 | 11.76/0.00 |
| Dragonfly | GET | 56%/15% | 23%/78% | 0.30/0.00 | 25.16/0.01 |
| Redis 100 Hz | SET | 48%/21% | 25%/88% | 1.86/0.00 | 14.33/0.01 |
| Redis 100 Hz | GET | 39%/20% | 30%/101% | 2.73/0.00 | 17.82/0.00 |

RC3 processed 998,068 SET/s. Its margin against Redis, the fastest peer at 998,068/s, was +0.0%. The minimal epoll loop differed from RC3 by +0.0%.

RC3 processed 998,068 GET/s. Its margin against Valkey, the fastest peer at 998,068/s, was +0.0%. The minimal epoll loop differed from RC3 by +0.0%.

## P1, 8 connections, 200,000 requests per command

Each load thread served 2 connections. Throughput and p99 are medians across six rounds. [Complete raw sample](../results/ryzen-7945hx/threaded-c8-p1.json)

| Server | SET/s [min–max] | SET p99 (ms) | GET/s [min–max] | GET p99 (ms) |
|---|---:|---:|---:|---:|
| RC3 | 44,425 [42,079–47,037] | 0.259 | 44,425 [44,425–47,037] | 0.255 |
| Minimal epoll/C ABI | 44,425 [44,425–47,037] | 0.259 | 44,425 [44,415–47,037] | 0.255 |
| Redis | 38,077 [38,073–39,984] | 0.323 | 38,073 [36,344–39,976] | 0.319 |
| Valkey | 38,081 [38,073–38,081] | 0.327 | 38,081 [38,073–39,976] | 0.319 |
| Dragonfly | 38,077 [38,073–39,976] | 0.319 | 38,073 [38,073–39,984] | 0.315 |
| Dragonfly epoll 300 µs | 38,073 [36,344–39,976] | 0.323 | 38,081 [38,073–39,984] | 0.319 |

| Server | Operation | Server user/system CPU | Client user/system CPU | Server voluntary/involuntary switches per 1k | Client voluntary/involuntary switches per 1k |
|---|---|---:|---:|---:|---:|
| RC3 | SET | 53%/44% | 15%/81% | 0.04/0.16 | 726.81/0.04 |
| RC3 | GET | 52%/43% | 17%/83% | 0.04/0.15 | 737.70/0.03 |
| Minimal epoll/C ABI | SET | 28%/69% | 16%/83% | 0.03/0.14 | 738.40/0.02 |
| Minimal epoll/C ABI | GET | 27%/69% | 18%/84% | 0.03/0.15 | 728.71/0.02 |
| Redis | SET | 16%/32% | 12%/67% | 286.45/0.04 | 725.86/0.02 |
| Redis | GET | 15%/33% | 15%/68% | 290.54/0.04 | 730.90/0.02 |
| Valkey | SET | 15%/32% | 12%/67% | 286.00/0.03 | 715.33/0.02 |
| Valkey | GET | 14%/32% | 14%/66% | 281.97/0.02 | 734.03/0.01 |
| Dragonfly | SET | 21%/35% | 14%/69% | 246.72/0.06 | 744.60/0.02 |
| Dragonfly | GET | 19%/36% | 15%/72% | 252.98/0.05 | 749.32/0.02 |
| Dragonfly epoll 300 µs | SET | 21%/35% | 14%/68% | 249.90/0.07 | 740.15/0.02 |
| Dragonfly epoll 300 µs | GET | 20%/36% | 13%/66% | 252.63/0.05 | 742.13/0.01 |

RC3 processed 44,425 SET/s. Its margin against Valkey, the fastest peer at 38,081/s, was +16.7%. The minimal epoll loop differed from RC3 by +0.0%.

RC3 processed 44,425 GET/s. Its margin against Valkey, the fastest peer at 38,081/s, was +16.7%. The minimal epoll loop differed from RC3 by +0.0%.

## P1, 128 connections, 200,000 requests per command

Each load thread served 32 connections. Throughput and p99 are medians across six rounds. [Complete raw sample](../results/ryzen-7945hx/threaded-c128-p1.json)

| Server | SET/s [min–max] | SET p99 (ms) | GET/s [min–max] | GET p99 (ms) |
|---|---:|---:|---:|---:|
| RC3 | 114,220 [114,220–114,286] | 1.319 | 133,244 [114,220–133,244] | 1.255 |
| Minimal epoll/C ABI | 133,244 [133,156–133,244] | 1.443 | 133,244 [133,156–159,872] | 1.375 |
| Redis | 133,244 [114,220–133,333] | 1.431 | 133,244 [133,156–133,333] | 1.407 |
| Valkey | 133,244 [133,156–133,333] | 1.407 | 133,244 [133,244–133,333] | 1.379 |
| Dragonfly | 99,950 [99,900–99,950] | 1.407 | 99,950 [99,900–114,220] | 1.391 |
| Dragonfly epoll 300 µs | 99,950 [99,900–99,950] | 1.403 | 99,950 [99,900–114,220] | 1.399 |

| Server | Operation | Server user/system CPU | Client user/system CPU | Server voluntary/involuntary switches per 1k | Client voluntary/involuntary switches per 1k |
|---|---|---:|---:|---:|---:|
| RC3 | SET | 24%/62% | 28%/200% | 0.07/0.05 | 216.99/0.26 |
| RC3 | GET | 22%/70% | 35%/202% | 0.06/0.05 | 192.89/0.26 |
| Minimal epoll/C ABI | SET | 14%/71% | 36%/216% | 0.08/0.05 | 158.58/0.34 |
| Minimal epoll/C ABI | GET | 12%/70% | 38%/224% | 0.10/0.05 | 137.46/0.35 |
| Redis | SET | 21%/71% | 30%/187% | 0.10/0.04 | 139.98/0.27 |
| Redis | GET | 19%/74% | 32%/190% | 0.11/0.04 | 142.04/0.25 |
| Valkey | SET | 21%/74% | 30%/186% | 0.09/0.04 | 137.48/0.24 |
| Valkey | GET | 18%/74% | 31%/192% | 0.08/0.05 | 138.75/0.24 |
| Dragonfly | SET | 25%/63% | 27%/178% | 0.18/0.07 | 276.24/0.14 |
| Dragonfly | GET | 25%/65% | 32%/180% | 0.18/0.06 | 262.52/0.16 |
| Dragonfly epoll 300 µs | SET | 26%/61% | 28%/182% | 0.18/0.05 | 269.84/0.17 |
| Dragonfly epoll 300 µs | GET | 24%/64% | 32%/177% | 0.18/0.06 | 266.66/0.19 |

RC3 processed 114,220 SET/s. Its margin against Redis, the fastest peer at 133,244/s, was -14.3%. The minimal epoll loop differed from RC3 by +16.7%.

RC3 processed 133,244 GET/s. Its margin against Redis, the fastest peer at 133,244/s, was +0.0%. The minimal epoll loop differed from RC3 by +0.0%.
