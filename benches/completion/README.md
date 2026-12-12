# Linux TCP completion experiment

A single-threaded server compares epoll with three io_uring implementations over loopback TCP. Every implementation uses the same RESP parser, encoder, connection admission, signal handling and RIVET C library. SET calls `rivet_put` and GET calls `rivet_get`. The embedded store retains 4,096 revisions. This probe accepts UTF-8 keys and arbitrary byte values. The production server has a larger command surface, ACLs, TLS, quotas, persistence and administrative accounting. The measurements below apply to the probe.

| Backend | Kernel work |
|---|---|
| epoll | Wait for a readable socket, receive requests, execute them and send replies. Watch for writable readiness when a send is incomplete. |
| ring | Schedule a receive or send per socket, collect completions and submit the next operations across all ready clients. |
| multi | Maintain a multishot receive per client using 256 registered 16 KiB buffers. Recycle buffers after consuming their contents. Send from a separate stable reply buffer. |
| defer | Use the same multishot code with `SINGLE_ISSUER`, `DEFER_TASKRUN` and `TASKRUN_FLAG`. |

All backends have one application thread, TCP_NODELAY, a 256-connection limit and a bounded optional polling window. Zero means sleep when idle. A positive server budget requires two close arrivals before spinning. All ring modes use real accept, receive and send completions without SQPOLL. The harness checks the kernel driver through the process descriptors. The full matrix observed one application thread on every launch and up to eight network operations grouped into one submission.

## Changing binary values

The load generator precomputes different 64-byte SET values and the exact expected GET for each key. Connections use disjoint partitions of 1,024 keys. Each client compares every complete RESP batch byte for byte, checks all 1,024 final values after timing and compares the total command count against the server. Latency covers the complete batch on one socket. At P1 it is one network round trip. The setup also checks fragmented writes, backpressure with a second live client, half-close with queued replies, and controlled shutdown with 32 connected clients.

The single-shot study executed 128 samples and 10,223,616 timed commands. The follow-up executed 192 samples and 42,074,112 timed commands, rotating epoll, multi and defer across four rounds. All samples are retained, including rounds with host contention. The independent CPU canaries spent at least 90% of wall time on CPU on both pinned cores before and after 98/128 and 190/192 samples respectively. They sample available CPU time outside each measurement. They cannot exclude changes in host scheduling during a run. [Single-shot raw data](../results/completion-wsl-single.json.gz) · [Multishot and deferred raw data](../results/completion-wsl-multishot.json.gz)

The table gives median throughput in thousands of commands per second, median p99 in microseconds, and the number of rounds where defer exceeded epoll throughput. Dedicated polling uses a 300 µs server budget and a 75 µs client budget.

| Connections / depth | Policy | Operation | epoll k/s | defer k/s | epoll p99 | defer p99 | defer wins / 4 |
|---|---|---|---:|---:|---:|---:|---:|
| 1 / P1 | sleep | SET | 12.8 | 12.7 | 197.6 | 172.2 | 2 |
| 1 / P1 | sleep | GET | 13.2 | 12.5 | 166.9 | 216.2 | 0 |
| 1 / P1 | dedicated | SET | 154.3 | 132.3 | 22.4 | 29.3 | 0 |
| 1 / P1 | dedicated | GET | 158.0 | 120.8 | 20.0 | 30.0 | 1 |
| 8 / P1 | sleep | SET | 185.6 | 198.9 | 186.8 | 130.8 | 2 |
| 8 / P1 | sleep | GET | 240.2 | 229.2 | 111.8 | 121.0 | 1 |
| 8 / P1 | dedicated | SET | 243.6 | 253.8 | 92.2 | 83.8 | 2 |
| 8 / P1 | dedicated | GET | 228.9 | 237.1 | 103.2 | 94.3 | 2 |
| 8 / P16 | dedicated | SET | 2,322.7 | 1,978.9 | 157.7 | 178.4 | 0 |
| 8 / P16 | dedicated | GET | 2,883.2 | 2,968.8 | 117.6 | 104.4 | 3 |
| 8 / P64 | dedicated | SET | 3,942.6 | 4,025.7 | 342.9 | 297.4 | 2 |
| 8 / P64 | dedicated | GET | 5,421.3 | 6,150.6 | 250.8 | 188.2 | 1 |

Single-shot io_uring also split the dedicated 8-socket P1 result, at +13% throughput for SET and −12% for GET. Deferred multishot improved both medians in that case, with two wins out of four for each command. The one-connection result and the P16 SET regressions favor retaining the existing production transport.

## Reproduction

The development run used GCC and G++ 14.2.0, liburing 2.9, an Intel Core i9-10900KF, a WSL2 Linux 6.18.58.1 guest, CPU 4 for the server and CPU 6 for the client. The kernel must allow io_uring, multishot receives and registered buffer rings. The probe binds only to loopback. Build the C library from the desired revision, or use the library from an existing release. The run used the release from `2d200d0df980135115d359fa52bd1428d17e40a6` with SHA-256 `7e61f628af8565f945e20c3eec9c7a3f47115f7e67ab9dfa48916a935fccccb8`.

```sh
cargo build --locked --release -p rivet-c
c++ -std=c++20 -O3 -Wall -Wextra -Werror -Ibindings/c \
  benches/completion/server.cc target/release/librivet_c.a -luring -pthread -ldl -o /tmp/completion-server
cc -std=c11 -O3 -Wall -Wextra -Werror benches/completion/client.c -o /tmp/completion-client
python3 benches/completion/matrix.py --server /tmp/completion-server --client /tmp/completion-client \
  --library target/release/librivet_c.a --server-cpu 4 --client-cpu 6 --output completion.json
```

Select a fresh output path and two CPUs assigned to different physical cores. Python 3.11 or later is required. Add `--backends epoll ring` to run just the single-shot comparison. Each raw document stores binary SHA-256 values, order, user and kernel CPU time, wall time, latency, host canaries, CPU pressure and kernel event counts. Use `gzip -dc` to read the archived JSON. The advanced probe rebuilt from the files here had the same ELF SHA-256 as the measured binary, `cf03be3c22e62ae2ff64c5eb17755dbb1563a95190e9cc206501c978555bf63e`, when linked with static liburing. The packaged benchmark client shares its request and validation routines with the scalar P1 client. Its executable differs from the original tested client, which also included the unused scalar entry point. Both implementations passed the complete reply checks.

The [stock-client comparison](STOCK.md) uses an unmodified redis-benchmark with the standalone server, both direct loops and three peers.

The [full-server scheduling comparison](GROUP.md) uses both socket schedulers in one RIVET executable.
