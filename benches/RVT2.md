# Comparing the RIVET protocols

This benchmark measures one client connection on Linux loopback. Each timed exchange writes one buffer and reads the entire response. Depth 1 measures an individual GET or SET round trip. At depth 64, RESP2 and RVT/1 send a pipeline of 64 independent commands. RVT/2 sends one atomic batch of 64 operations and returns a revision for each result. The same keys and values cross each connection.

| Arm | Process | Client traffic | RESP listener |
| --- | --- | --- | --- |
| `full-resp` | `rivet-server` | RESP2 | Enabled |
| `full-rvt1` | `rivet-server` | RVT/1 | Enabled |
| `full-rvt2` | `rivet-server` | RVT/2 | Enabled |
| `full-rvt2-resp-off` | `rivet-server` | RVT/2 | Disabled |
| `native-rvt2` | `rivet-native` | RVT/2 | Absent |

The first three arms compare protocol paths within one full server executable. The fourth changes only `RIVET_RESP=off` and checks that the RESP address refuses connections. Its paired result measures the cost of keeping an idle RESP listener enabled while serving RVT/2. The final arm changes the entire deployment, including storage and scheduling. Its paired result describes that combined change. A live Redis subscriber, cache invalidation client or competing RESP traffic would introduce additional work beyond these measurements.

## 0.4.0-rc.3 results

Ten rounds on Linux loopback covered 27,852,800 timed operations in 200 samples. The server ran on CPU 4 and the client on CPU 6. Each configuration used 1,024 keys with 64-byte values and no persistence. The client checked every response and the final state. Cells show median operations per second and median p99 batch latency in microseconds.

| Process and transport | GET depth 1 | SET depth 1 | GET depth 64 | SET depth 64 |
|---|---:|---:|---:|---:|
| Full RESP2 | 12,480 / 126 | 12,486 / 128 | 695,943 / 147 | 676,514 / 150 |
| Full RVT/1 | 12,522 / 125 | 12,606 / 123 | 695,802 / 144 | 681,284 / 151 |
| Full RVT/2 | 12,253 / 127 | 12,511 / 125 | 709,578 / 149 | 663,735 / 157 |
| Full RVT/2, RESP disabled | 12,440 / 127 | 12,446 / 128 | 724,471 / 145 | 677,655 / 153 |
| Standalone RVT/2 | 12,131 / 129 | 12,097 / 130 | 712,145 / 142 | 671,880 / 153 |

Disabling an idle RESP listener changed paired RVT/2 throughput by −0.62%, −0.62%, −0.20% and +0.46% in column order. The median of paired ratios can differ from a ratio of medians. These small changes do not establish a throughput advantage in either direction. Concurrent RESP traffic was outside this measurement.

Reproduce with `--server-cpu 4 --client-cpu 6 --rounds 10 --warmup-ops 4096 --single-ops 16384 --batch-ops 262144` in the [benchmark command](#reproduce). [Samples, settings and hashes](results/protocols-5d789a06.json) · [Separate comparison with Redis](REDIS.md)

## 0.4.0-rc.2 results

The measured product is `fcd86b83`. One connection ran on Linux loopback on a Ryzen AI Max+ 395 with server CPU 4 and client CPU 6. Ten rounds covered 200 samples. Every timed reply and the final 1,024 keys per sample were verified, for a total of 27,852,800 timed operations. Cells give median **operations per second / p99 batch latency in microseconds**. The standalone service ran in volatile mode.

| Arm | GET 1 | SET 1 | GET 64 | SET 64 |
|---|---:|---:|---:|---:|
| `full-resp` | 12,557 / 117.7 | 12,529 / 119.6 | 709,932 / 134.5 | 679,104 / 139.9 |
| `full-rvt1` | 12,622 / 117.9 | 12,437 / 118.8 | 719,742 / 133.3 | 686,048 / 137.7 |
| `full-rvt2` | 12,446 / 120.7 | 12,380 / 119.4 | 716,835 / 135.3 | 675,103 / 142.5 |
| `full-rvt2-resp-off` | 12,442 / 119.6 | 12,414 / 120.4 | 714,775 / 131.9 | 668,508 / 143.1 |
| `native-rvt2` | 12,209 / 122.6 | 12,163 / 120.8 | 715,839 / 132.0 | 670,777 / 143.8 |

| Median within-round throughput change | GET 1 | SET 1 | GET 64 | SET 64 |
|---|---:|---:|---:|---:|
| Full RVT/2 with RESP off vs on | -0.04% | +0.16% | +0.27% | -0.61% |
| Full RVT/2 vs full RESP2 | -0.84% | -1.09% | +1.20% | -0.70% |
| Standalone RVT/2 vs full RVT/2 with RESP off | -2.15% | -1.75% | +0.10% | +0.57% |

Disabling the idle RESP listener changed paired throughput by **-0.61% to +0.27%** on these workloads. The full server used a profile-guided static build and Tokio networking. The standalone server and client used static release builds without profile feedback. The binaries were 20,760,864 and 2,095,712 bytes for the full and standalone servers respectively. To reproduce the run, use `--server-cpu 4 --client-cpu 6 --rounds 10 --warmup-ops 4096 --single-ops 16384 --batch-ops 262144` in the [benchmark command](#reproduce). [Raw samples, order, digests and paired comparisons](results/protocols-fcd86b83.json)

### Two-key reads across local shards

The [cluster benchmark](../tests/compare_cluster_reads.py) alternates the order of RC1 and RC2 in six paired rounds on the same Linux host. Each run starts two fresh shards in a single process with journal synchronization set to always. The client reads one existing key per shard. Each sample warms up with eight requests, then checks all 128 timed responses. Values in the three timing columns are median microseconds per request, including the socket exchange and response check. The last column is the median of the six within-round RC1/RC2 RESP ratios. RVT/2 uses CLUSTER_BATCH on RC2 only.

| Other keys | RC1 MGET | RC2 MGET | RC2 RVT/2 | RESP speedup |
|---:|---:|---:|---:|---:|
| 0 | 121.97 | 121.36 | 87.95 | 0.99× |
| 16,384 | 3,943.86 | 113.46 | 83.81 | 35.52× |

The previous coordinator copied every key into a temporary database for a two-key MGET. The new coordinator loads only keys named by the request when their positions are known. The benefit grows with the unrelated data in this test. The case with no unrelated keys shows the fixed coordination cost. Scripts and pattern-based commands still need a full view. The typed path reads from the owning tables, and small resident reads can execute on the connection task. Every participant is still locked. Multi-client contention, persistent writes and remote clusters require separate measurements. [Timing samples and server digests](results/cluster-reads-fcd86b83.json)

```sh
python3 tests/compare_cluster_reads.py --before ./rc1/rivet-server --after ./rc2/rivet-server \
  --server-cpu 4 --client-cpu 6 --rounds 6 --operations 128 --output cluster-reads.json
```

## 0.4.0-rc.1 results

Product `2fd7e595` was measured on a Ryzen AI Max+ 395 under Linux 6.18.33.2 in WSL2 with Rust 1.96.1, one connection, one server CPU and a separate client core. Ten rounds verified 27,852,800 timed operations and checked the final 1,024 keys after every sample. Each cell below gives **operations per second / p99 batch latency in microseconds**. Both figures are medians over ten rounds.

| Arm | GET 1 | SET 1 | GET 64 | SET 64 |
|---|---:|---:|---:|---:|
| `full-resp` | 11,937 / 137.6 | 11,662 / 143.3 | 641,109 / 163.5 | 613,189 / 167.4 |
| `full-rvt1` | 11,761 / 139.9 | 11,623 / 141.2 | 668,808 / 154.5 | 621,669 / 168.5 |
| `full-rvt2` | 11,505 / 145.4 | 11,741 / 143.3 | 664,170 / 156.2 | 607,715 / 170.5 |
| `full-rvt2-resp-off` | 11,641 / 140.3 | 11,779 / 140.7 | 655,556 / 157.7 | 606,228 / 170.1 |
| `native-rvt2` | 11,782 / 140.7 | 11,017 / 149.0 | 669,981 / 157.0 | 618,487 / 166.5 |

The next table pairs samples from the same round before taking the median. This accounts for changes in host speed during a run. A positive percentage means the first variant processed more operations per second.

| Throughput comparison | GET 1 | SET 1 | GET 64 | SET 64 |
|---|---:|---:|---:|---:|
| Full RVT/2 with RESP off vs on | +0.37% | +0.23% | +0.36% | -0.21% |
| Full RVT/2 vs full RESP2 | -1.48% | -1.54% | +1.20% | -0.21% |
| Standalone RVT/2 vs full RVT/2 with RESP off | -0.77% | -1.97% | +0.44% | +0.67% |

Turning off the idle RESP listener changed paired median throughput by less than 0.4% in each workload. This test gives little reason to turn it off for speed alone. It says nothing about an active Redis workload competing for the database lock. The standalone static executable was 1,967,072 bytes and the full server was 20,498,752 bytes. These are file sizes. The test did not compare resident memory.

The measured full server used [profile-guided compilation](../tools/pgo/README.md) with static linking and the io_uring feature available. The timed network backend was Tokio. The dedicated binary and client used static release builds without profile feedback. To repeat this run, use the measured binaries and set `--server-cpu 4 --client-cpu 6 --rounds 10 --warmup-ops 4096 --single-ops 16384 --batch-ops 262144` in the command below. The longer defaults are useful for separate follow-up runs. [All 200 samples, p99 values, settings, source digests and executable hashes](results/protocols-2fd7e595.json)

## Reproduce

Build all three artifacts from one clean revision with the same toolchain, target and release profile. These commands use the host target.

```sh
cargo build --locked --release --no-default-features --features server --bin rivet-server
cargo build --locked --release --no-default-features --features native-server --bin rivet-native
cargo build --locked --release --no-default-features --features rvt2 --example protocol_compare
python3 tests/compare_protocols.py \
  --full target/release/rivet-server --native target/release/rivet-native \
  --client target/release/examples/protocol_compare --revision "$(git rev-parse HEAD)" \
  --server-cpu 2 --client-cpu 4 --output /tmp/rivet-protocols.json
```

Choose two available logical CPUs on different physical cores. The runner verifies their topology, starts every server thread on the server CPU and places the client on the other core. The full server uses Tokio with one worker and its default zero polling budget. The native server uses one worker with automatic placement inside the inherited affinity mask. All listeners are bound to loopback. Each arm starts from a new process and a private working directory. Snapshotting, journaling, authentication and TLS are absent from this loopback workload.

Use `--rounds 1 --warmup-ops 1024 --single-ops 1024 --batch-ops 1024` for a functional check. The measurement defaults use ten rounds, 1,024 keys, 64-byte binary values and 8,192 warmup operations for each sample. The timed counts are 65,536 operations at depth 1 and 524,288 at depth 64. The five arms occupy each position twice over ten rounds. The second five rounds reverse the sequence to balance ordered transitions. The runner rotates the four operation/depth scenarios on each round.

## What the numbers cover

The client pre-encodes all request buffers. SET changes every value on each complete pass through the keyspace. GET returns a key-specific binary payload. The timer starts after populating the store, warming the connection and allocating the response capture. Each round-trip latency runs from the start of the write to receipt of the final byte for that batch. Throughput divides completed operations by elapsed wall time. p99 uses the nearest-rank percentile of whole-batch round trips. At depth 64 it measures how long the client waited for all 64 replies.

After the timer, the client verifies every reply in order and reads back the entire keyspace. It checks the exact RESP2 and RVT/1 frames. For RVT/2 it decodes the correlated request ID, stable epoch, operation count, outcome types, payload bytes and per-key revisions. Each write must advance its key's revision and each read must return the most recent revision. An incomplete read or validation failure aborts the measurement. A partial JSON report retains previously verified samples and has `completed: false`.

The report includes the raw execution order, sample timestamps, request and response bytes, elapsed time, client and server CPU ticks, OS and physical topology, executable and measurement-source SHA-256 digests, and throughput and p99 for each sample. The summary reports their medians and ranges. Paired comparisons divide observations from the same workload in the same round and report the median of those ratios. A higher throughput ratio and a lower latency ratio favor the numerator.

## Vector computation

The computation test calls the production dispatch function and the portable reduction on the same warmed binary32 operands. Four binary64 accumulators preserve the operation order. A missing AVX2 capability or a vector shorter than eight elements selects the portable loop. The test alternates order for eight pairs at each dimension, checks the 64 result bits on every iteration and records individual elapsed times. The two inputs start one and three bytes past their respective allocation bases.

### RC2 kernel measurements

| Elements | Linux selected ns | Linux portable ns | Speedup | Windows selected ns | Windows portable ns | Speedup |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 7.75 | 7.75 | 1.00× | 8.57 | 8.12 | 0.95× |
| 8 | 2.93 | 9.32 | 3.18× | 3.84 | 9.93 | 2.59× |
| 31 | 9.97 | 16.39 | 1.64× | 10.59 | 18.89 | 1.79× |
| 128 | 11.38 | 68.14 | 5.99× | 16.81 | 73.59 | 4.40× |
| 384 | 34.93 | 220.92 | 6.33× | 52.41 | 227.59 | 4.32× |
| 768 | 74.39 | 450.54 | 6.06× | 110.58 | 455.45 | 4.15× |
| 1,536 | 168.94 | 913.17 | 5.39× | 222.51 | 914.42 | 4.11× |
| 16,384 | 1,982.72 | 9,933.67 | 5.01× | 2,414.01 | 9,796.00 | 4.07× |

Each platform validated 112,659,344 calls. The [Linux report](results/dot-linux-fcd86b83.json) and [Windows report](results/dot-windows-fcd86b83.json) include individual samples and disassembled instruction counts. Linux used Rust 1.96.1 on a Ryzen AI Max+ 395. Windows used Rust 1.97.1 on a Ryzen 9 7945HX. Both builds contained packed conversion, multiplication and addition instructions. The four-element control highlights fixed dispatch overhead. These ratios compare the paired implementations within one system, with warm inputs. A causal comparison of CPU generations would also need a common OS, compiler and power configuration.

### RC1 kernel measurements

| Elements | Linux selected ns | Linux portable ns | Speedup | Windows selected ns | Windows portable ns | Speedup |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 7.91 | 7.91 | 1.00× | 8.46 | 8.08 | 0.96× |
| 8 | 3.02 | 9.53 | 3.16× | 4.48 | 9.87 | 2.19× |
| 31 | 9.92 | 16.65 | 1.68× | 10.19 | 18.59 | 1.82× |
| 128 | 11.60 | 69.94 | 6.02× | 16.70 | 73.37 | 4.42× |
| 384 | 35.81 | 226.28 | 6.32× | 52.39 | 225.39 | 4.29× |
| 768 | 76.16 | 461.52 | 6.07× | 108.38 | 453.33 | 4.19× |
| 1,536 | 173.05 | 936.65 | 5.42× | 220.25 | 910.44 | 4.14× |
| 16,384 | 2,030.18 | 10,106.23 | 4.97× | 2,398.10 | 9,755.03 | 4.07× |

Each host checked 112,659,344 calls. Times are medians per implementation. Speedup is the median of the eight paired portable/selected ratios. The four-element control exercises portable code through both entry points and exposes dispatch overhead. The selected eight-element and larger cases used the AVX2 implementation. Disassembly of the measured binaries confirmed packed conversion, multiplication and addition on YMM registers. The compiler also vectorized parts of the portable path. The measurements exclude networking, table access and persistence.

Linux ran with Rust 1.96.1 on a Ryzen AI Max+ 395. Windows ran with Rust 1.97.1 on a Ryzen 9 7945HX. Different operating systems, compilers and processors prevent a causal comparison of processor generations. See the [Linux observations and instruction counts](results/dot-linux-2fd7e595.json) and [Windows observations and instruction counts](results/dot-windows-2fd7e595.json).

```sh
taskset -c 4 cargo test --locked --release --no-default-features --lib \
  kernel::vector::tests::paired_dot_measurement -- --exact --ignored --nocapture --test-threads=1
```

On Windows, set the test process affinity to one permitted CPU and omit `taskset`. The two reports include toolchain versions, CPU placement and binary digests.
