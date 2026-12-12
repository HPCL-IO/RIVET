# Eight-socket stock client timeline on Ryzen 9 7945HX

Two rounds paired an uninstrumented stock Redis Benchmark process with a measurement of that process’s send, receive and epoll calls. The client used guest CPU 6 and the server used CPU 4. Each run issued 32,768 commands with eight established sockets, pipeline depth one, 65,536 preloaded keys and 256-byte values. All 65,536 values were read and checked after every interval. The client used the original Redis 8.10.5 executable with SHA-256 cd39e34d2a2536cb936ae238bad64bec63de99644ce44290b41ebf273abc083d, executed through its companion dynamic loader. The raw client checksum identifies the loader wrapper. The receiver and the observer required ordinary process permissions.

The timestamps describe the client’s view. A request counts as outstanding from the start of its first send to the return of its last receive. A socket may already have unread reply bytes during that interval. Each trace retained the intersection where all eight sockets carried complete, verified-length round trips. The server order reversed between rounds. For RC3 tracing followed the stock run in both rounds. The minimal epoll server used the reverse order in both rounds, so its measured observer effect also includes the order effect. [Raw measurements](../results/ryzen-7945hx/timeline-rc3-eight.json)

| Server | Command | Stock/s without tracing | Stock/s with tracing | Change | Median untraced p99 (ms) | Traced time with zero pending | Traced time with eight pending |
|---|---|---:|---:|---:|---:|---:|---:|
| RC3 | SET | 44,107 | 42,866 | -2.8% | 0.271 | 0.0% | 59.3% |
| RC3 | GET | 42,249 | 42,276 | +0.1% | 0.291 | 0.0% | 58.6% |
| Minimal epoll/C ABI | SET | 43,318 | 43,897 | +1.3% | 0.283 | 0.0% | 57.7% |
| Minimal epoll/C ABI | GET | 43,749 | 42,867 | -2.0% | 0.279 | 0.1% | 57.7% |

An inter-event gap is elapsed time between adjacent logged socket calls. The final three columns split time in gaps of at least 100 µs by the outstanding count at the start of the gap. Percentages pool both rounds by elapsed time.

| Server | Command | Gaps ≥100 µs | Gap time / trace | Zero pending / gap time | One to seven / gap time | Eight / gap time |
|---|---|---:|---:|---:|---:|---:|
| RC3 | SET | 1,211 | 10.6% | 0.0% | 0.1% | 99.9% |
| RC3 | GET | 1,510 | 12.9% | 0.0% | 0.2% | 99.8% |
| Minimal epoll/C ABI | SET | 1,190 | 10.7% | 0.0% | 0.3% | 99.7% |
| Minimal epoll/C ABI | GET | 1,527 | 13.2% | 0.0% | 0.3% | 99.7% |

The client wait totals below cover the interval common to all sockets. Off-CPU time is elapsed epoll time minus the client thread’s CPU time inside that call. Socket calls measure the read of the reply and do not timestamp server-side completion.

| Server | Command | In epoll / trace | Off-CPU in epoll / trace | Off-CPU in epoll calls ≥100 µs / trace |
|---|---|---:|---:|---:|
| RC3 | SET | 46.3% | 36.9% | 7.2% |
| RC3 | GET | 46.4% | 37.0% | 8.9% |
| Minimal epoll/C ABI | SET | 45.1% | 35.7% | 7.4% |
| Minimal epoll/C ABI | GET | 46.0% | 36.9% | 8.8% |
