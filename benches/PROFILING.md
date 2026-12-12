# Standalone RESP performance

Measure baseline, candidate and reference servers on the same Linux kernel with the same client image. The server and client communicate over loopback in a private network namespace. Choose logical CPUs from different entries of `/sys/devices/system/cpu/cpu*/topology/thread_siblings_list`. On the tested WSL2 host, CPUs 0 and 1 are siblings and CPU 2 belongs to another core. Keep concurrent builds and other benchmarks away from the two assigned cores during timed runs.

## Throughput and latency

The RIVET images need `taskset`, `sh`, `sha256sum` and the production `rivet-server` executable on PATH. Copy each static binary into the same Debian image. Mount the same data filesystem type for each server and use the default standalone, memory-only mode.

```sh
python tools/compare_servers.py \
  --baseline-rivet-image "$BASELINE_IMAGE" --rivet-image "$CANDIDATE_IMAGE" \
  --redis-image "$REDIS_IMAGE" --valkey-image "$VALKEY_IMAGE" --dragonfly-image "$DRAGONFLY_IMAGE" \
  --requests 1000000 --warmup 100000 --connections 8 --pipeline 16 --keys 1024 --bytes 64 \
  --server-cpus 0 --client-cpus 2 --runs 5 --out primary.json
```

Each round runs every server once, rotating the first position so all five occupy every position across five rounds. Each sample starts a fresh server, warms the keyspace with SET, checks DBSIZE, then measures SET and GET separately. The JSON records image IDs, RIVET binary hashes, CPU topology, run order, raw requests per second and per-run latency percentiles. The combined SET/GET interval also records the server's user and kernel CPU seconds, the host's one-minute load average and busy percentages on the pinned logical CPUs. Each summary reports the minimum, median and maximum over measured runs. The p99 summary takes the median of the individual runs' p99 response latencies. Use `--rivet-only` for a shorter paired iteration.

## Instruction profile

The Linux static release is stripped. Build a second copy of the same revision with its function symbols. Use the production toolchain, feature set, target and environment from [RELEASING.md](../RELEASING.md). The following wrapper changes the final server link and reuses the same optimized dependency objects.

```sh
cat > /tmp/rivet-symbols.sh <<'EOF'
#!/bin/sh
case " $* " in
  *" --crate-name rivet_server "*) exec "$@" -Cstrip=none ;;
  *) exec "$@" ;;
esac
EOF
chmod +x /tmp/rivet-symbols.sh
RUSTC_WRAPPER=/tmp/rivet-symbols.sh cargo rustc --locked --release \
  --target x86_64-unknown-linux-gnu --features server,client,uring,uring-network \
  --bin rivet-server -- --cfg symbol_profile_build
cp "${CARGO_TARGET_DIR:-target}/x86_64-unknown-linux-gnu/release/rivet-server" ./rivet-server-symbols
objcopy --dump-section .text=/tmp/symbols.text ./rivet-server-symbols /tmp/symbols.elf
objcopy --dump-section .text=/tmp/production.text "$PRODUCTION_SERVER" /tmp/production.elf
cmp /tmp/symbols.text /tmp/production.text
```

Run Callgrind on the symbolized server. Use a separate CPU for the benchmark client. The measurement intervals exclude the warm-up and include client connection setup and teardown. Collect the server's userspace instructions. The throughput under instrumentation has no bearing on the throughput tables.

```sh
taskset -c 0 valgrind --tool=callgrind --instr-atstart=no \
  --callgrind-out-file=profile.%p ./rivet-server-symbols &
server_pid=$!
taskset -c 2 redis-benchmark -c 8 -P 16 -r 1024 -d 64 -t set -n 25000 > /dev/null
vgdb --pid="$server_pid" instrumentation on
for op in set get; do
  vgdb --pid="$server_pid" zero
  taskset -c 2 redis-benchmark -c 8 -P 16 -r 1024 -d 64 -t "$op" -n 20000
  vgdb --pid="$server_pid" dump "$op"
done
vgdb --pid="$server_pid" instrumentation off
kill -TERM "$server_pid"
wait "$server_pid"
```

Wait for the server to accept connections before starting the warm-up. When running the monitor via a separate container exec, pass the same HOSTNAME environment as the server. Unpack archived profiles with `gzip -dc FILE.gz > FILE`. Use `callgrind_annotate --auto=no --inclusive=no FILE` for a function's own instructions and `--inclusive=yes` to include its callees. Inclusive percentages overlap along each call chain.

At `9b640a6`, the production and symbolized text sections shared SHA-256 `dbe10f2d2e6d4da0f841873eb7085e97617b95a6b864e149a6eda70431aea573`. Callgrind 3.24.0 counted 267,489,872 instructions for 20,000 SET requests and 154,006,926 for 20,000 GET requests. For SET, `Db::store_elements` accounted for 31.77% inclusive, `Db::expire_key` for 16.97% and `Db::record_access` for 16.56%. The SipHash write routine accounted for 16.21% of SET instructions directly. For GET, RESP request parsing accounted for 16.06% inclusive, expiry checks for 14.99% and journal commit handling for 11.32%. Replication recording consumed 6.48% of GET instructions directly. [SET profile](results/profile-9b640a6/set.callgrind.gz) · [GET profile](results/profile-9b640a6/get.callgrind.gz)

At `9429519`, both text sections shared SHA-256 `2c728895268917ed95667f901e2c11c4138d3db43690be4910d238167aba2fd1`. The same workload required 108,299,770 instructions for SET and 78,079,737 for GET, a 59.51% and 49.30% reduction respectively. SET spent 39.98% of its remaining instructions in `Db::store_elements` inclusive. GET spent 13.37% in RESP request parsing, 9.89% checking expiration and 8.92% in administrator command accounting, including callees. [SET profile](results/profile-9429519/set.callgrind.gz) · [GET profile](results/profile-9429519/get.callgrind.gz)
