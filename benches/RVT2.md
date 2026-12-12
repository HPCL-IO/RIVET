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
