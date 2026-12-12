# Windows MSVC profile-guided build

The 0.3.0-rc.2 Windows release retains the ordinary MSVC build. The selection rule set before measurement required higher throughput and lower p99 batch latency for RVT/1 GET at pipeline depth 64 in both paired comparisons, a positive geometric mean of throughput changes across all eight cases and no material depth-one regression.

At depth 64, the native GET result changed direction between pairs. RESP2 GET lost throughput and took longer at p99 in both pairs. The table compares the profile-guided build with the ordinary build of the same revision. [Raw measurements for all eight cases](results/windows-wire-pgo-2d200d0.json)

| GET protocol | Pair order | Ordinary requests/s | PGO requests/s | Throughput change | Ordinary p99 batch, µs | PGO p99 batch, µs | p99 change |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| RVT/1 | Ordinary, PGO | 435,156 | 373,702 | −14.12% | 407.3 | 718.1 | +76.31% |
| RVT/1 | PGO, ordinary | 230,797 | 278,917 | +20.85% | 2,446.4 | 1,729.1 | −29.32% |
| RESP2 | Ordinary, PGO | 414,519 | 371,437 | −10.39% | 396.8 | 698.9 | +76.13% |
| RESP2 | PGO, ordinary | 249,098 | 228,633 | −8.22% | 951.0 | 2,925.0 | +207.57% |

Across the eight combinations of operation, protocol and depth, the unweighted geometric mean of PGO-to-ordinary throughput ratios increased by 63.78% in the first pair and 12.57% in the second. Across all sixteen paired ratios the gain was 35.78%. At depth one the paired geometric means improved by 85.55% and 12.51%. These measurements come from four process runs on one host.

## Build and workload

Both builds used application revision `2d200d0df980135115d359fa52bd1428d17e40a6`, Rust 1.96.1, the x86-64 MSVC target, a static CRT and the release path mappings. The PGO build instrumented the server and its workspace library. It used the same seeded 129,600-command RESP2, RESP3 and RVT training workload as the Linux build. After graceful console shutdown, LLVM 22.1.2 merged 17,691 function records and 169,633 counter blocks. Both executables retained the same seven Windows DLL imports. [Training workload](../tools/pgo/train.py)

The release comparison ran the ordinary, PGO, PGO and ordinary servers in that order. Each process used one Tokio worker on logical CPU 0. The same response-validating client ran on CPU 2 with one connection, 1,024 keys and 64-byte values. Each reported throughput and p99 batch latency is the median across five passes. The raw result records SHA-256 digests for both executables and the client. [Comparison driver](../tools/compare_windows_wire.py)
