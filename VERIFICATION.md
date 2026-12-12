# Compatibility and verification

## Official Redis functional tests

The Redis 8.0.4 Tcl runner recorded **288 matching passes out of 2,288 reference passes (12.59%)** on RIVET revision `ced36dd`. The run included 93 of the 96 units in the upstream default suite. Each unit ran against a fresh stock Redis process and a fresh RIVET process. The comparison counted passing assertions with the same test name in the same unit on both servers. An early fixture failure on RIVET contributed zero for subsequent reference passes. [Per-unit results](tests/results/redis-8.0.4-ced36dd.json)

The upstream runner's external-server mode executed reference assertions in 39 units. The other 54 produced no reference passes, including all 13 cluster units. One reference fixture in `unit/type/set` required a managed child PID after 107 passing assertions. The three omitted units were `unit/violations`, `integration/corrupt-dump` and `integration/corrupt-dump-fuzzer`. Upstream maintains its module API and Sentinel test runners separately. The percentage describes the observed reference assertions in this run. The cluster-client, Sentinel, replication and module comparisons in this repository exercise separate fixtures.

An earlier run on revision `15eb35e` recorded 235/2,038 (11.53%) in 34 selected units. Its smaller selection and shorter time limit give it a different denominator. [Earlier measurements](tests/results/redis-8.0.4-15eb35e.json)

Install the upstream Redis binaries and Tcl, check out Redis revision `0ebb3381cd146c45f4ea14d5999d257a1649221d` and create a Python environment with `redis`. Run the following on Linux, using a disposable local checkout for upstream temporary files.

```sh
python tests/upstream_matrix.py --server /path/to/rivet-server \
  --redis-source /path/to/redis-8.0.4 --redis-server /path/to/redis-server \
  --rivet-revision "$(git rev-parse HEAD)" --logs /tmp/rivet-tcl-logs \
  --report /tmp/rivet-tcl-results.json --scope functional --timeout 120
```

## Workload comparisons

The four-server RESP benchmark used eight clients, a pipeline depth of 16, 1,024 warm keys and 64-byte values. Each run measured 100,000 requests. The three-run medians correspond to the recorded server versions, CPU allocation and local WSL2 environment. [Raw runs and environment](benches/results/resp-9da1aa1.json) · [Benchmark driver](tools/compare_servers.py)
