# Single-client RC4 comparison on Ryzen AI Max+ 395

RIVET RC4 (`9f918891`) exceeded the fastest peer median in all six SET and GET workloads. It reached the 20% target in four. The release Linux executable ran alongside the archived RC2 server, Redis 8.10.5, Valkey 9.0.1 and Dragonfly 1.34.1. Executable hashes for all peers, RC2 and the Redis load generator match the Ryzen 9 7945HX reference. Each workload selected its strongest competitor independently.

| Depth | Command | RC4 req/s | Fastest peer | Peer req/s | Median lead | Paired range | Rounds ≥20% | RC4 p99 ms |
| ---: | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | SET | 114,221 | Dragonfly with 300 µs polling | 102,907 | +11.0% | +7.2% to +12.5% | 0/6 | 0.087 |
| 1 | GET | 117,754 | Dragonfly with 300 µs polling | 101,245 | +16.3% | +10.9% to +16.9% | 0/6 | 0.083 |
| 16 | SET | 1,705,180 | Redis at 100 Hz | 1,224,744 | +39.2% | +27.7% to +47.7% | 6/6 | 0.095 |
| 16 | GET | 1,719,722 | Redis | 1,428,644 | +20.4% | +14.1% to +24.0% | 3/6 | 0.095 |
| 64 | SET | 3,278,934 | Redis | 2,159,976 | +51.8% | +49.0% to +54.3% | 6/6 | 0.239 |
| 64 | GET | 5,236,081 | Redis at 100 Hz | 2,469,309 | +112.0% | +97.1% to +114.9% | 6/6 | 0.143 |

The headline divides the median of six RC4 runs by the highest peer median. The paired range compares RC4 with the fastest peer in each individual round. The p99 column is the median of the six p99 latency values reported by the stock client for that workload.

## Process medians

| Depth | Server | SET req/s | SET server / client CPU | GET req/s | GET server / client CPU | Peak RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | RIVET RC2 | 99,030 | 91% / 96% | 97,638 | 90% / 97% | 208.1 |
| 1 | RIVET RC4 | 114,221 | 99% / 100% | 117,754 | 100% / 100% | 53.8 |
| 1 | Redis | 90,131 | 86% / 95% | 91,328 | 86% / 95% | 38.3 |
| 1 | Valkey | 92,958 | 86% / 96% | 90,360 | 86% / 96% | 31.6 |
| 1 | Dragonfly | 102,250 | 92% / 96% | 99,198 | 92% / 95% | 45.7 |
| 1 | Dragonfly with 300 µs polling | 102,907 | 92% / 96% | 101,245 | 92% / 96% | 45.8 |
| 16 | RIVET RC2 | 1,085,195 | 96% / 88% | 1,419,607 | 97% / 96% | 12.4 |
| 16 | RIVET RC4 | 1,705,180 | 99% / 99% | 1,719,722 | 100% / 99% | 12.4 |
| 16 | Redis | 1,200,542 | 93% / 88% | 1,428,644 | 94% / 94% | 13.8 |
| 16 | Valkey | 1,024,600 | 93% / 83% | 1,370,467 | 94% / 93% | 7.8 |
| 16 | Dragonfly | 604,969 | 99% / 61% | 657,053 | 99% / 65% | 28.2 |
| 16 | Redis at 100 Hz | 1,224,744 | 94% / 88% | 1,428,618 | 94% / 94% | 13.7 |
| 64 | RIVET RC2 | 1,173,810 | 98% / 65% | 1,615,617 | 98% / 73% | 12.1 |
| 64 | RIVET RC4 | 3,278,934 | 101% / 84% | 5,236,081 | 94% / 98% | 12.4 |
| 64 | Redis | 2,159,976 | 95% / 65% | 2,451,137 | 95% / 71% | 13.8 |
| 64 | Valkey | 1,869,337 | 100% / 57% | 2,208,174 | 95% / 67% | 7.9 |
| 64 | Dragonfly | 1,023,617 | 98% / 33% | 1,078,819 | 98% / 38% | 27.5 |
| 64 | Redis at 100 Hz | 2,150,685 | 98% / 65% | 2,469,309 | 96% / 72% | 13.9 |

## Workloads and host

The 108 server processes completed 122,400,000 timed commands from 2026-12-12T11:51:30+00:00 to 2026-12-12T11:56:44+00:00 UTC, excluding warm-up. Each round started six fresh server processes. Six balanced rounds per depth put each participant in every position once and each distinct pair in successive positions once. Depth 1 used 200,000 requests per command, 65,536 keys and 256-byte values. Depth 16 used 1,000,000 requests, and depth 64 used 500,000. Both used 1,024 keys and 64-byte values. The client used one thread and eight connections. The driver checked the full key count after warm-up and the value length for eight random reads after each timed pair. Values used the stock client's standard payload.

The server used guest CPU 4 and the client used CPU 6. Their Linux thread-sibling sets were 4–5 and 6–7. Every observed server thread stayed on CPU 4. The runner imposed an 8 GiB address-space limit on each server process. RC4 used one Tokio worker and a 300 µs network poll budget. RC2 used its defaults. Redis and Valkey disabled snapshots and append-only persistence. Dragonfly used one proactor, epoll and a 256 MB data limit. The fourth peer at depth 1 was Dragonfly with a 300 µs polling interval. At depths 16 and 64 it was Redis with its maintenance frequency set to 100 Hz.

The second physical computer reported an AMD Ryzen AI Max+ 395 processor, 16 cores and 32 logical CPUs. Windows 11 build 26300 reported 16,802,189,312 physical memory bytes. Rootless Podman 6.0.2 ran the processes in a private network namespace on WSL2 kernel 6.18.33.2. Container loopback MTU was 65,536 bytes, and a local TCP connection reported MSS values of 32,741 and 32,768 bytes on its two sockets. The guest saw 7,941,856 KiB total memory. Its container cgroup reported unbounded CPU and memory quotas. Hyper-V and the Windows host retain scheduling control. Clock frequency, temperature and unrelated host work were not measured. The 7945HX reference used a different kernel and network route. Absolute rates on the two hosts include these environment differences.

Redis, Dragonfly and the stock load generator used the paired package loaders and libraries. Valkey linked to Debian 13 glibc 2.41 and libm. The guest loader reported both RIVET executables as statically linked. The benchmark captured warm and post-command process memory and both server and client CPU time. Peak RSS is the highest sampled Linux VmHWM for that profile. The shortest 500,000-request GET phases lasted about a tenth of a second. Linux process CPU accounting is quantized in ticks, so some single-core percentages round slightly above 100%. [Host observations](results/ryzen-395/rc4-9f918891-environment.json) · [Depth 1](results/ryzen-395/rc4-9f918891-p1.json) · [Depth 16](results/ryzen-395/rc4-9f918891-p16.json) · [Depth 64](results/ryzen-395/rc4-9f918891-p64.json)

The release checksum and all workload comparisons can be checked from the repository root. [Release verification](../tests/results/release-9f918891.json) · [Standalone measurement driver](../tools/compare_linux_processes.py)

```sh
python tools/check_ryzen_matrix.py --prefix benches/results/ryzen-395/rc4-9f918891 --release tests/results/release-9f918891.json
```
