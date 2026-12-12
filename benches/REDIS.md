# Redis profile and sorted-set measurements

The Linux binaries are from 0.4.0-rc.3 (`5d789a06`) and 0.4.0-rc.2 (`fcd86b83`). The Redis reference is the 8.0.4 core server. All three ran as individual processes with persistence disabled on the same x86-64 Linux virtual machine. The CPU model reported by the guest was AMD Ryzen AI Max+ 395. These results describe this host and workload. They cannot predict how the gap changes across processor generations.

## One client over RESP2

One client repeatedly reads or replaces 64-byte values at 1,024 keys over loopback. The server was pinned to logical CPU 4 and the client to 6, with distinct core IDs in the guest. The client validated every reply and the final value of every key. Eight rounds rotated the four servers and reversed the order in the second half. The 128 timed samples covered 17,825,792 checked operations. Each server started fresh with 4,096 warm-up operations. Other tests ran on the host during part of the measurement window.

| Operation | Depth | Redis ops/s | RC3 profile ops/s | RC3 default ops/s | RC2 default ops/s | Profile vs Redis | Profile p99 / Redis p99, µs per batch |
|---|---:|---:|---:|---:|---:|---:|---:|
| GET | 1 | 10,671 | 11,561 | 11,609 | 11,122 | +6.0% | 145 / 150 |
| SET | 1 | 11,227 | 11,628 | 11,810 | 11,682 | +3.8% | 139 / 146 |
| GET | 64 | 617,829 | 658,304 | 655,101 | 666,368 | +5.6% | 155 / 165 |
| SET | 64 | 584,174 | 618,463 | 629,881 | 624,741 | +8.2% | 165 / 180 |

Rates and p99s are medians across runs. Percentages are medians of within-round ratios, which can differ from a ratio of medians. The profile changed paired throughput by −2.1% to −0.5% compared with RC3 defaults. [Individual samples, affinity, p99, paired ratios and SHA-256 hashes](results/resp-5d789a06.json)

```sh
cargo build --locked --release --features rvt2 --example protocol_compare
python3 tests/compare_protocols.py --full "$RC3/rivet-server" \
  --redis "$(command -v redis-server)" --previous "$RC2/rivet-server" \
  --client target/release/examples/protocol_compare --revision 5d789a06 \
  --server-cpu 4 --client-cpu 6 --rounds 8 --warmup-ops 4096 \
  --single-ops 16384 --batch-ops 262144 --output /tmp/resp.json
```

## Sorted-set updates

LLVM instrumentation of the 172,800-operation training run showed frequent vector splits, rebalancing and row copies. Short reads now use a borrowed range. A nearby score update shifts the affected rows in the persistent vector. A dense multi-member update can rebuild the order in one sort.

The [comparison](../tests/bench_sorted_updates.py) starts with 2,048 members, uses a pipeline depth of 32 and checks every response and the complete ordered result against an independent Python model. Requests are prepared before timing. Each row below reports the median wall time of six samples per release from three RC2, RC3, RC3, RC2 sequences. Server and client share a two-CPU affinity mask. The comparison includes allocator and build changes between releases.

| Workload | Commands per sample | RC2 seconds | RC3 seconds | Change |
|---|---:|---:|---:|---|
| ZRANGE with up to four scored members | 20,480 | 0.887 | 0.173 | 5.12× throughput |
| ZADD within the same rank | 20,480 | 1.089 | 0.207 | 5.26× throughput |
| ZADD with a random score | 20,480 | 1.319 | 1.384 | 4.9% more time |
| ZADD with 512 pairs per command | 256 | 2.430 | 0.179 | 13.57× throughput |

Random long-distance moves still use removal and insertion in the persistent vector. They were slower in all three comparisons. [CPU time, elapsed time and result checksums](results/sorted-updates-5d789a06.json)

```sh
taskset -c 10,12 python3 tests/bench_sorted_updates.py \
  --before "$RC2/rivet-server" --after "$RC3/rivet-server" --output /tmp/sorted.json
```

## Receive buffers and replication history

After a fragmented frame, retaining an eight-byte member could keep a separate receive allocation alive for each request. The connection now consumes the unused part of the buffer. A regression test exercises both private and reusable buffers with retained fields.

Profiling the upstream set unit also exposed a full serialization size walk on every insertion after a legacy SYNC reader disconnected. The Redis byte backlog and native change history now activate independently. Indexed sets account for their serialized size from the cached byte count and member count. A unit test checks the calculated charge against the actual fixed-width encoding, with and without expiry. The external set unit reached the same missing-child-PID boundary as the Redis reference after 107 successful cases.
