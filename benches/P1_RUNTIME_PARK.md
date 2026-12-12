# Bounded polling before parking the runtime

A single-threaded Linux prototype attached a Tokio `on_thread_park` hook to an additional epoll queue observing TCP read readiness. Two nearby socket reads armed a 300 µs polling window. The runtime remained the sole owner of socket reads, writes, timers and shutdown. Idle traffic left the hook inactive.

The prototype used RIVET aa2058c as its base. The same candidate executable ran both the existing polling task and the park hook. A third configuration used the archived production executable with its existing polling task. Each server used guest CPU 4 and each client used guest CPU 6 on the i9-10900KF WSL2 loopback bench. Each command and configuration had four interleaved runs. The diagnostic client checked each returned value across 1,024 distinct keys at one outstanding request per connection and polled for at most 75 µs. The stock control used redis-benchmark 8.10.5 with a single outstanding request. [Raw samples, CPU availability, checksums and test outcomes](results/p1-runtime-park-aa2058c.json).

| Client | Polling method | SET/s | SET p99 µs | GET/s | GET p99 µs |
|---|---|---:|---:|---:|---:|
| Dedicated | Existing task | 93,033 | 39.0 | 89,736 | 39.6 |
| Dedicated | Runtime park hook | 80,415 | 48.5 | 91,434 | 40.5 |
| Stock | Existing task | 16,150 | 367 | 18,350 | 151 |
| Stock | Runtime park hook | 15,308 | 291 | 18,786 | 159 |

The additional readiness queue consumed one epoll registration per connection. Its watch count rose from zero to 48 and returned to zero after disconnect. The candidate used zero observed CPU ticks during consecutive 1.2-second idle intervals before and after a burst, and one tick during 72 sparse requests. Observed SIGTERM completion was 7.5 ms. The authenticated client, tracking, TLS, administrative controls and replication fixtures passed. Independent 40 ms CPU availability checks reached 90% before and after 21 of 24 diagnostic samples and 18 of 24 stock samples.

RIVET retained the existing polling task. The park variant reduced median SET throughput by 13.6% on the dedicated client and 5.2% on the stock client. Its respective GET gains were 1.9% and 2.4%. These are local WSL2 diagnostics.
