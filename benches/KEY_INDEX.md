# Database key index

The database probe compares successful GET and SET calls at the database boundary, including revision history, frequency and idle-time tracking. The baseline is `e650b17`. The candidate is `5bb1cd2`, which places keys, values and access statistics in the same copy-on-write hash page. Both builds use the same keyed standard-library hasher. Sharing list and module representations reduces the size of a database `Object` from 72 to 48 bytes on x86-64 MSVC.

## Timings and memory

Medians of four samples per revision on Windows 10 x64, Core i9-10900KF, logical processor 6, Rust 1.96.1, release with static CRT. Each cell lists the baseline followed by the candidate. Raw samples include working-set deltas from the Windows process API. Net heap reflects live allocations during database population and excludes the prebuilt input.

| Keys | GET ns | SET ns | Net heap after fill, MiB | First write with snapshot, allocated KiB | Subsequent writes with snapshot, allocated MiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 83 / 80 | 197 / 161 | 0.004 / 0.001 | 3.78 / 0.60 | 0.00 / 0.00 |
| 1,024 | 116 / 111 | 277 / 246 | 0.894 / 0.412 | 8.52 / 2.73 | 0.63 / 0.31 |
| 65,536 | 918 / 554 | 1,167 / 960 | 50.170 / 21.541 | 13.25 / 5.84 | 9.97 / 8.51 |
| 262,144 | 863 / 733 | 1,570 / 1,219 | 128.879 / 85.535 | 14.19 / 5.84 | 14.87 / 10.45 |

The last column covers up to 4,096 scattered writes. At 65,536 keys the candidate requested 5,976 to 8,168 bytes on the first write with a retained snapshot. At 262,144 it requested 5,976 bytes in all four samples. Snapshot capture and the allocation sample of 4,096 ordinary hits or overwrites each allocated zero bytes in both versions at every size.

A second four-pair run rebuilt both Git revisions using the included runner. Its median GET times fell at every size. SET medians fell at 1, 1,024 and 262,144 keys. At 65,536 keys SET rose from 1,733 to 2,122 ns, while the first run fell from 1,167 to 960 ns. The runs therefore disagree on the 65,536-key SET timing. Both runs recorded smaller live heaps and fewer requested copy-on-write bytes at 1,024, 65,536 and 262,144 keys. Local compilation was allowed during these CPU measurements. [Reproduction samples](results/key-index-5bb1cd2-repeat.json)

## Method

Each sample starts a fresh process with a 4,096-event ring and freshly seeded key hashes. A deterministic permutation generates distinct 16-byte binary keys. All entries begin with the same 64-byte string. The set and get loops visit keys in a permuted order. Each operation warms up for `min(keys, 131072)` commands, followed by 131,072 measured GETs and 131,072 measured SETs. Allocation counters are disabled during those timings. Separate samples count allocations, requested bytes and net retained bytes, including reallocations. A retained snapshot is followed by one write and then `min(keys, 4096)` writes with the counters enabled. The probe verifies both versions of the value after the writes. For keyspaces larger than 131,072 a timed loop covers the first 131,072 positions of the permutation.

The run order is baseline, candidate, candidate, baseline, candidate, baseline, baseline, candidate. The operating system schedules other processes normally. Values are shared and prebuilt, so the heap result measures the index, history and bookkeeping for this workload. These timings exclude command decoding, network I/O and durability. The small-keyspace time differences are sensitive to system load. The raw record retains every sample. [Measurements](results/key-index-5bb1cd2.json)

## Reproduction

From a local Git checkout with Python 3.9 or newer and a native Rust toolchain, select an available logical CPU. The runner builds both revisions in a temporary local clone, injects the same private test module into each release build, pins the measurement process and writes the JSON output. On Windows MSVC it defaults to the static CRT. `CARGO_TARGET_DIR` can point to an existing dependency cache.

```sh
python benches/storage/compare.py --baseline e650b17 --candidate 5bb1cd2 --cpu 6 --output key-index.json
```

## Ownership of received SET arguments

Revision `6b687e0` transfers the received key and value to the revision ring on ordinary string writes, eliminating two `Bytes` clones. Existing indexed values still share the received value. A new indexed row also retains its key. The comparison uses baseline `ef2121f`, release x86-64 MSVC with static CRT, and the same Core i9-10900KF host as the key-index measurements.

| Local TCP SET | Baseline requests/s | Candidate requests/s | Change |
| --- | ---: | ---: | ---: |
| RESP2, pipeline 1 | 21,846 | 24,033 | +10.0% |
| RVT/1, pipeline 1 | 20,897 | 24,485 | +17.2% |
| RESP2, pipeline 64 | 577,314 | 641,225 | +11.1% |
| RVT/1, pipeline 64 | 608,630 | 698,733 | +14.8% |

The existing `tools/compare_windows_wire.py` runner used one client and one server worker, pinned to logical processors 10 and 6. Four fresh servers ran in baseline/candidate/candidate/baseline order. Values were 64 bytes and the workload overwrote 1,024 keys. Each table entry is the median of two process medians, each based on five passes. GET controls at pipeline 64 varied by 39–45% between builds, which limits attribution of the TCP results to SET argument ownership.

A separate in-process test decoded 16 SET frames at a time, executed the database change and encoded the reply. It compared overwrites of 1,024 prefilled keys with distinct insertions using values of 0, 32, 4,096 and 65,536 bytes. Four observations per build and case were taken in each of two orderings on logical processor 6. The adjacent-pair run found RESP2 4,096-byte overwrite and insertion times fell 16.3% and 12.1%. At 32 bytes, RESP2 overwrites rose 53.6% and RVT/1 overwrites fell 24.9%. Several comparisons changed direction across the two runs. Unit tests covered binary and empty SLOWLOG arguments, incomplete input and restricted sessions in both protocols. Live-server suites covered tracking, eviction, transactions and SSD recovery. [Raw TCP and buffered samples, binary hashes and verification](results/owned-set-6b687e0.json)

## Page directory experiments

The key index at `37095e3` uses a persistent vector of reference-counted hash pages. The first Windows profile at 1,024 keys (128 pages) measured 7.0–8.1 ns to locate a page by an already computed index, compared with 0.95–1.09 ns through a temporary flat array referencing the same pages. Computing the page index from a hash took 1.4–1.6 ns. Those isolated operations include loop, input and measurement overhead.

Three prototypes kept the keyed hash, linear page splitting and row layout. One held chunks of 32 page handles in the vector. Two others gave databases with up to 256 pages a dedicated directory before promoting to the original vector. One shared a 16-by-16 directory. The other held up to eight 32-page leaf handles inline.

| 1,024 keys, median ns | Windows baseline / inline handles | Linux baseline / inline handles |
| --- | ---: | ---: |
| Read page by index | 10 / 4 | 20 / 8 |
| Read existing row by precomputed hash | 44 / 42 | 45 / 29 |
| Update existing string, including hashing and access accounting | 74 / 65 | 89 / 62 |
| Clone and drop a snapshot | 42 / 43 | 158 / 176 |
| First update after a fresh snapshot | 1,767 / 1,697 | 5,029 / 3,946 |
| Scattered updates with a snapshot retained | 421 / 434 | 476 / 437 |
| Full traversal, per row | 4 / 4 | 5 / 3 |

The original production directory was retained. The chunked variant increased the Linux 65,536-key string update median from 931 to 1,370 ns. At 262,144 keys the inline-handle variant increased the Windows median cost of scattered snapshot writes from 6,213 to 7,672 ns and of traversal from 67 to 78 ns per row. Linux existing-row lookup rose from 1,262 to 1,604 ns at that size. The two bounded prototypes had already promoted to the original vector there. Differences in large-keyspace timing therefore include machine load and code or data placement. The measurements establish a small-keyspace directory cost, with mixed changes across the complete workloads.

Each candidate was compared with a newly run baseline on Windows MSVC and Linux GNU under WSL2 on the same i9-10900KF. Each comparison used four separate processes per build and key count, logical processor 6, in ABBA/BAAB order. Each process seeded its keyed hash independently and exercised 1, 1,024, 65,536 or 262,144 keys. The probe measured lookup, updates, clone/drop, 512 first writes after a fresh snapshot, up to 4,096 writes under one retained snapshot, and complete table iteration. It verified different revisions in the current table and snapshot. These local index operations exclude the network and the revision ring. The single-write timing includes reading the clock. Host activity was not isolated. [Raw samples and binary hashes](results/page-directory-37095e3.json) · [Exact test sources and reproduction instructions](results/page-directory-37095e3-source.tar.gz)

## Hash-table inlining

A separate build of the original `37095e3` directory enabled the `inline-more` feature on hashbrown 0.17.2. Dependency versions, key hashing and page layout were identical. This Cargo feature also reaches the transitive use of hashbrown by indexmap.

| Local Linux Callgrind | Baseline | Inline feature | Change |
| --- | ---: | ---: | ---: |
| 1,024-key index probe, instructions including callees in string writes | 65.33 M | 62.25 M | −4.7% |
| 1,024-key index probe, instructions including callees in lookup | 21.24 M | 21.19 M | −0.2% |
| Complete server, instructions per SET | 2,546.8 | 2,525.9 | −0.82% |
| Complete server, instructions per GET | 1,382.4 | 1,384.1 | +0.12% |

Two independent index processes per build ran under Callgrind. The complete-server experiment alternated four fresh servers in ABBA order in isolated local Linux network namespaces. Stock redis-benchmark used eight connections, pipeline depth 16, 1,024 possible keys, 64-byte values and 25,000 warm-up SETs. A separate instruction counter covered each batch of 20,000 SETs or GETs. The server ran on logical CPU 0 and the client on CPU 2. The table uses the mean of the two counts for each build.

In the separate four-pair elapsed-time comparison at 1,024 keys, median SET times rose from 69 to 74 ns on Windows and from 85 to 88 ns on Linux. The 42 existing library tests passed on both platforms. The experiment retains the existing feature selection for the release comparison. The small instruction reduction in the full server did not produce a repeatable elapsed-time improvement in the index measurements. [Raw samples and executable hashes](results/hashbrown-inline-37095e3.json) · [Original Callgrind profiles](results/hashbrown-inline-37095e3-profiles.tar.gz)
