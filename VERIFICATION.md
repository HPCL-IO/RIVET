# Compatibility and verification

## Official Redis functional tests

The Redis 8.0.4 Tcl test runner recorded **235 matching passes out of 2,038 reference passes (11.53%)** on RIVET revision `15eb35e`. This measures 34 selected functional units in the upstream runner's external-server mode. The reference and candidate each started with a fresh data directory for every unit. Each numerator entry matched a passing test name in the same upstream unit on both servers. Assertions left unexecuted on RIVET after a fixture error contributed zero.

The external harness skipped environment-specific cases. Its reference HyperLogLog run reached the wall-clock limit, and the set suite referenced a child process ID unavailable in external mode. The denominator includes only observed reference passes. Tests that depend on managed Redis child processes, the module suite and cluster integration need separate fixtures. The snapshot of results predates the ACL, replication and JSON merges.

The per-unit report includes exit codes, case counts and harness exceptions. [Measured results](tests/results/redis-8.0.4-15eb35e.json)

Install the upstream Redis binaries and Tcl, check out Redis revision `0ebb3381cd146c45f4ea14d5999d257a1649221d` and create a Python environment with `redis`. Run the following on Linux, using a disposable local checkout for upstream temporary files.

```sh
python tests/upstream_matrix.py --server /path/to/rivet-server \
  --redis-source /path/to/redis-8.0.4 --redis-server /path/to/redis-server \
  --rivet-revision "$(git rev-parse HEAD)" --logs /tmp/rivet-tcl-logs \
  --report /tmp/rivet-tcl-results.json --timeout 65
```

## Workload comparisons

The four-server RESP benchmark used eight clients, a pipeline depth of 16, 1,024 warm keys and 64-byte values. Each run measured 100,000 requests. The three-run medians correspond to the recorded server versions, CPU allocation and local WSL2 environment. [Raw runs and environment](benches/results/resp-9da1aa1.json) · [Benchmark driver](tools/compare_servers.py)
