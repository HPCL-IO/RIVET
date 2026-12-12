# Single-connection RESP client diagnostics

This Linux diagnostic measures one completed request at a time over one TCP connection. A blocking client and a client that polls for a bounded interval send the same deterministic sequence. The client blocks after its polling window and consumes CPU only while a request is outstanding. Each mode has a five-second socket timeout. The shipping client and the stock load-generator comparison use their existing I/O policies.

## Workload and host

One server and one client ran on separate guest cores of an Intel Core i9-10900KF Windows/WSL2 host with Linux 6.18.58.1-microsoft-standard-WSL2. The loopback interfaces stayed inside a private container network namespace. Guest CPU 4 ran the server and CPU 6 ran the client. Their thread-sibling sets were 4â€“5 and 6â€“7. Every process inherited its CPU affinity, including helper threads. RIVET used one Tokio thread. Dragonfly used one proactor thread. Redis and Valkey disabled persistence. The table records aggregate process CPU as a percentage of one core. Short intervals and kernel tick rounding can produce values slightly above 100%.

Every sample prepared all 1,024 keys, warmed up for 3,000 commands and timed 40,000 commands. The client precomputed binary 64-byte values. Every SET changed its value, including repeated writes to the same key. Every GET compared all returned bytes. Each sample subsequently read and checked all 1,024 final values. Connection setup, preparation, warmup and final verification happened outside the timed interval. The client kept one request in flight and measured p99 from the send through the checked reply. The standard responses use three runs. The interleaved dedicated-core comparison uses five. Server order rotated and client mode order alternated between rounds.

The RIVET executable came from 63d5a4631b90a43a388c21e17656e834970683eb with SHA-256 `08bb8f787c0227f565bfe18c4a0b8d37afee54cc77bf54533cd159b278e9680f`. Reference binaries were Redis 8.10.5, Valkey 9.0.1 and Dragonfly 1.34.1. The raw samples contain all four executable hashes and the diagnostic client hash. These measurements cover a single WSL2 host. [Standard runs](../results/p1-client-wsl-63d5a46.json) and [dedicated-core runs](../results/p1-client-wsl-dedicated-63d5a46.json).

## Standard servers

The first four rows use each server's default polling window, with Dragonfly explicitly on epoll. The RIVET/poll row enabled a 300 Âµs post-I/O server polling window. Rates are replies per second. CPU pairs list the server followed by the client.

| Server | Command | Blocking rate | p99 Âµs | CPU % | 75 Âµs client poll rate | p99 Âµs | CPU % |
|---|---|---:|---:|---:|---:|---:|---:|
| RIVET | SET | 13,581 | 130.4 | 53/44 | 36,917 | 70.2 | 57/98 |
| RIVET | GET | 13,717 | 144.3 | 53/44 | 32,554 | 75.9 | 53/92 |
| Redis | SET | 12,556 | 175.1 | 54/41 | 25,885 | 113.3 | 55/95 |
| Redis | GET | 12,100 | 205.1 | 55/42 | 29,197 | 78.9 | 55/98 |
| Valkey | SET | 13,026 | 136.9 | 54/42 | 27,984 | 77.0 | 55/99 |
| Valkey | GET | 12,364 | 169.0 | 53/41 | 27,462 | 103.2 | 54/94 |
| Dragonfly | SET | 12,676 | 148.2 | 59/42 | 78,460 | 54.5 | 86/99 |
| Dragonfly | GET | 12,988 | 139.0 | 58/42 | 92,175 | 46.5 | 85/99 |
| RIVET/poll | SET | 24,923 | 78.5 | 100/35 | 106,214 | 33.8 | 97/97 |
| RIVET/poll | GET | 24,696 | 68.1 | 99/37 | 142,406 | 20.3 | 102/99 |

## Dedicated-core control

Every row used the same client with a 75 Âµs polling limit. RIVET/poll enabled `RIVET_NETWORK_POLL_US=300`. The Dragonfly polling rows passed `--shard_thread_busy_polling_usec=300`. The harness checked the live process for an epoll or io_uring descriptor. Both mechanisms were available with the same container security configuration across all servers. The five-round repeat isolated one command per server visit and timed 20,000 commands per sample. Before and after each sample, an independent process on each selected CPU measured CPU time divided by wall time over 40 ms of computation. All 50 samples are included. In 48, all four availability measurements reached at least 90%. Rates, CPU and p99 are independent sample medians. [Interleaved samples, CPU availability and observed I/O drivers](../results/p1-client-wsl-paired-63d5a46.json).

| Server and event loop | Server poll Âµs | SET/s | p99 Âµs | CPU % | GET/s | p99 Âµs | CPU % |
|---|---:|---:|---:|---:|---:|---:|---:|
| RIVET | 300 | 134,099 | 23.1 | 97/99 | 125,827 | 24.3 | 96/99 |
| Dragonfly epoll | 0 | 77,591 | 58.2 | 85/99 | 72,176 | 61.9 | 81/99 |
| Dragonfly epoll | 300 | 84,903 | 49.8 | 87/99 | 78,595 | 58.5 | 84/99 |
| Dragonfly uring | 0 | 65,681 | 67.5 | 81/98 | 62,300 | 65.2 | 78/98 |
| Dragonfly uring | 300 | 97,300 | 38.2 | 95/98 | 106,560 | 34.0 | 98/99 |

Dragonfly's fastest tested configuration used io_uring and a 300 µs polling window for both commands. RIVET's median throughput was 37.8% higher on SET and 18.1% higher on GET in this five-round comparison.

An earlier three-round fully dedicated run had much larger scheduling variation. RIVET SET ranged from 13,364 to 100,762/s and GET from 14,278 to 107,561/s. Its median SET/GET rates were 14,623/15,064, compared with 45,707/40,409 for Dragonfly's strongest median for each command. Both servers had samples with millisecond-scale tail latency and low scheduled CPU time. Shortly after that session the Windows host reported 100% CPU use and the guest reported a one-minute load above 20. That run did not log the independent CPU availability measurement. [All 60 samples from the earlier dedicated run](../results/p1-client-wsl-dedicated-63d5a46.json).

## Readiness and load-generator control

A separate `redis-benchmark 8.10.5` run used PING and ECHO with one independent client. RIVET's median client/server CPU percentages were about 42/43 on PING and 41/41 on ECHO. At eight independent connections, each with one outstanding request, the median RIVET PING rate rose from 7,347 to 97,455/s. One blocking client spent a substantial part of the round waiting for its peer.

In a separate `strace -f -c` run of 2,000 GETs, RIVET issued 2,003 receives, 2,001 sends and 2,013 epoll waits. Redis issued 2,027 reads, 2,001 writes and 2,009 epoll waits. At eight connections the respective epoll wait counts fell to 277 and 283. The syscall totals include benchmark connection setup. All rates in this report came from runs without ptrace. [Raw syscall counts, untraced rates and CPU samples](../results/p1-socket-wsl-63d5a46.json).

## Reproduction

Build the client with a Linux C compiler. Run the matrix with Python 3.11 or later, taskset and the four native server binaries. Select two guest CPUs on different cores with their sibling CPUs idle. The diagnostic client was built with GCC 14.2.0 on Debian 13 using the flags below.

```sh
cc -std=c11 -O3 -Wall -Wextra -Werror benches/p1-client/client.c -o /tmp/rivet-p1-client
python3 benches/p1-client/run.py \
  --rivet /opt/rivet/rivet-server --redis /opt/redis/redis-server \
  --valkey /opt/valkey/valkey-server --dragonfly /opt/dragonfly/dragonfly \
  --client /tmp/rivet-p1-client --server-cpu 4 --client-cpu 6 \
  --rivet-revision "$(git rev-parse HEAD)" --output standard.json
```

Run the same command with `--matrix dedicated --output dedicated.json` in place of the standard output option for the competing polling settings. The standard matrix produces 60 samples with the defaults. The dedicated matrix records which io_uring variants the live kernel accepted. For the interleaved control, add `--matrix dedicated --paired-polling --rounds 5 --requests 20000 --output paired.json` in place of the standard output option. All runs require a fresh output filename.
