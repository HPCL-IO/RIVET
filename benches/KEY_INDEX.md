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

## Buffered SET and revision keys

The baseline at `a2605d8` splits the received SET frame into key and value before looking up the database row. In `f2f2555`, the lookup receives the original key slice. An overwrite uses the canonical indexed key for the revision and retains only the value slice of the received frame. The server stores keys of up to 23 bytes inside the 32-byte history key on x86-64. Larger keys remain shared. Every accepted write updates the revision, access counters, history and observers. The additional candidate `184dec5` inlines the two storage calls across the index boundary.

| Linux Callgrind, complete buffered transport | Baseline instructions / bus events | Deferred pair and shared key | Inline history key | Inline history key and storage calls |
| --- | ---: | ---: | ---: | ---: |
| 1,024 keys, changing 32 bytes | 131,971,184 / 529,800 | 137,344,427 / 529,937 | 116,097,036 / 402,905 | 109,299,983 / 402,701 |
| 1,024 keys, changing 256 bytes | 132,791,329 / 530,069 | 138,231,469 / 530,533 | 117,036,905 / 403,717 | 110,022,535 / 402,781 |
| 65,536 keys, changing 256 bytes | 492,708,105 / 2,216,462 | 513,067,931 / 2,222,686 | 450,133,299 / 1,959,445 | 430,699,212 / 1,958,311 |

The counter covers frame parsing, database execution and reply encoding in `drain_buffered`, including initial inserts through that function. At 1,024 keys the workload then performs 65,536 overwrites. At 65,536 keys it performs 131,072. Callgrind's Ge event counts simulated global bus events. The separate elapsed-time probe compares both RESP2 and RVT/1 with prebuilt batches of 16. It verifies the exact contents of every final key, every retained event and every reply. Changing values are generated independently for each key and pass. A separate control repeats each key's original value.

Across four paired Windows and Linux samples per case, the deferred shared-key build generally slowed updates in the larger keyspace. With inline keys and inlined storage calls, changing 32-byte RESP2 updates at 1,024 keys took 296/253 ns on Windows and 240/215 ns on Linux (baseline/candidate). Results at 65,536 keys varied by protocol, value size and operating system.

A separate local Linux TCP comparison used the real ordinary GNU servers at `a2605d8` and `f2f2555`, one pinned client (CPU 2) and one server worker (CPU 0). Eight fresh servers ran in ABBA/BAAB order, recording 128 samples at depths 16 and 64. The client validated every SET acknowledgement and read back every final key. With changing values, median throughput rose 6.2% at 1,024 keys, 256 bytes, depth 64. In the other seven changing-value cases it fell 2.2–13.1%, including 9.8% at 65,536 keys, 256 bytes, depth 64. The server comparisons used a local i9-10900KF under WSL2 without profile feedback. Instruction reductions alone do not establish end-to-end throughput.

The Windows candidate passed 12 live suites including CDC failover, WATCH and rollback, SLOWLOG, ACL, triggers, expiry and recovery. Regression coverage at `828cec5` exercises empty, one-byte, boundary and 257-byte keys in both protocols across two successive overwrites and a retained snapshot. [Raw observations, checks and binary hashes](results/buffered-set-a2605d8.json) · [Exact sources and runner](results/buffered-set-a2605d8-source.tar.gz) · [Callgrind profiles](results/buffered-set-a2605d8-profiles.tar.gz)

## Revision value ownership

Three alternatives at `184dec5` embedded up to 39 or 64 string bytes in each revision. The 64-byte version also tried reusing the previous row buffer when the row held its only reference. This variant rewrote the bytes on every overwrite. A held read reply or snapshot retained its original bytes. All three variants preserved the revision sequence and payload. The 39-byte form kept an 88-byte event. The 64-byte forms used 112 bytes per event, adding 96 KiB when 4,096 events were retained.

On local Linux TCP, four independently started servers per build processed actual changing and repeated payloads at depths 16 and 64. At 65,536 keys with changing 64-byte values, median per-run throughput fell 17.6% and 12.0% for the 39-byte form, 18.4% and 23.0% for the 64-byte form and 15.7% and 13.8% with exclusive-buffer reuse. At 1,024 keys that last form gained 4.5% and 1.9% on the same changing values. When a 1,024-key test changed 32-byte values, the reuse variant reduced simulated global bus events from 402,701 to 141,593 while increasing instructions from 109.86 to 119.24 million. The larger working set determined the decision to keep shared immutable revision values.

The 768 buffered samples covered Windows and Linux with and without a held snapshot, 32/64/256-byte values and separate repeated-value controls. Each sample checked all live and retained snapshot keys where applicable and all 4,096 revision payloads. Another 256 full-server samples checked every acknowledgement and each final value. Results use a local i9-10900KF and ordinary GNU/MSVC release builds without profile feedback. [Measurements and binary hashes](results/history-value-184dec5.json) · [Source patches and runners](results/history-value-184dec5-source.tar.gz) · [Callgrind traces](results/history-value-184dec5-profiles.tar.gz)

## Direct addressing and snapshot writes

A direct directory stores the live hash pages in a contiguous vector. Capturing a snapshot shares the vector. A writer copies only the pages it touches into a persistent map. Three builds compared foreground reconciliation of up to four pages per write, reconciliation of the addressed page plus 16 pages per maintenance tick, and the same deferred approach with 32-page blocks in the sparse map. Page splitting, keyed hashing and row contents stayed the same.

The second trial rotated the baseline, deferred and segmented servers across 12 fresh Linux processes. One client sent changing binary payloads and compared every returned byte. Across the eight combinations of 1,024/65,536 keys, 32/256-byte values and depths 16/64, the segmented build's median SET throughput gains ranged from 7.1% to 41.1%. At 65,536 keys and 32-byte values they were 21.1% and 36.6%. This was a local WSL2 client/server comparison without profile feedback. The first trial had large process-to-process variation, including a 36.4% loss at depth 64 in an earlier version. Cross-host performance needs separate measurement.

The index probe measured 512 successive snapshot captures with one intervening write, up to 4,096 scattered writes under one snapshot, a scan and two passes over the same keys after release. At 1,024 keys the segmented build's first write after capture took 1.15× the baseline time on Windows and 4.60× on Linux. At 65,536 keys the first write pass after release took 2.47× and 3.07×. Foreground writes still reclaim previously changed pages as they reach them. The probe revisited every dirty page, leaving one cleanup tick at the end of each 65,536-key sample. Its timing excludes the cost of draining a large, entirely idle dirty set. Linux median peak process RSS for baseline/segmented was 5.75/5.83 MiB at 1,024 keys, 42.01/42.82 MiB at 65,536 and 129.84/129.51 MiB at 262,144.

The optional `throughput-pages` Cargo feature at `c3ae3ac` selects the segmented implementation at build time. The default build keeps the persistent vector. WATCH and ordinary transaction undo record individual keys. Background snapshot persistence and certain replication and cluster paths share the entire index. All three prototype builds passed the 43 library tests on Windows and Linux, including growth and shrinkage across nested snapshots. [Raw index and TCP samples, test outcomes and executable hashes](results/direct-pages-a2605d8.json) · [Three exact patches and benchmark sources](results/direct-pages-a2605d8-source.tar.gz)

A Windows compatibility run of the opt-in build passed rollback, WATCH, concurrent CAS, client tracking, OOM and frequency accounting, SSD placement, full and incremental replication, and bidirectional RDB with Redis 8.0.4. The two builds read each other's native snapshots on two round trips, verifying 8,192 distinct binary keys, hashes, sorted sets and a live TTL at each transition. The default and feature builds passed all 51 and 52 tests across all Cargo targets at `d04c4d1`. A further test at `64f02af` verified that a live snapshot retains all 65 dirty pages and an idle directory reconciles exactly 16 per call. Both build selections passed Clippy with warnings denied. One journal run failed its immediate post-EXEC revision assertion. Both fresh builds passed the complete restart suite under all three fsync policies. With the same 200 ms TTL, the controlled follow-up captured revisions 1 before EXEC, 2 immediately after, and 3 after expiration in both builds. The failing run did not record enough information to confirm the cause. [Compatibility checks and executable hashes](results/direct-pages-compatibility.json)

## Inline indexed keys

At `a6fc270`, a separate trial embedded up to 23 key bytes inside each indexed row. The stored-key object stayed 32 bytes on x86-64. Longer keys kept the existing byte-buffer representation. The experiment preserved the keyed hash, snapshot isolation, revision data and all 43 Windows library tests.

With 65,536 16-byte keys, median measured allocation requests during the fill fell from 216,762 to 151,260 and net allocated bytes fell by 1,025,012. Median database GET and SET times changed from 3,086/4,657 ns to 3,101/4,704 ns. At 1,024 keys, collecting every owned key required 1 allocation with shared keys and 1,025 with inline keys. The 1,024-key short-key Callgrind comparison recorded 247.28/247.53 million instructions and 2.46/2.23 million simulated L1 data-read misses.

The actual GNU servers processed 128 local TCP samples with byte-checked changing payloads. At 65,536 short keys and 256-byte payloads, the prototype's median SET rates fell 14.8% at depth 16 and 62.1% at depth 64. The corresponding long-key control fell 23.9% and 61.4%, indicating substantial variability on this shared host. The 80 in-process samples included 8/16/23/24/64-byte keys, reads and writes under a retained snapshot, key enumeration and allocation counts. The memory benefit and additional cost of producing owned short keys are reproducible characteristics of this representation. The performance evidence did not justify changing production key storage. [All observations and hashes](results/inline-indexed-key-a6fc270.json) · [Patch and runners](results/inline-indexed-key-a6fc270-source.tar.gz) · [Callgrind outputs](results/inline-indexed-key-a6fc270-profiles.tar.gz)

## Page writes and keyed hashing on Windows

The baseline was `4a48b85`. Four MSVC release servers ran on a single logical CPU, with a loopback RESP client on a separate logical CPU. Each of four rounds started fresh server processes with independent hash seeds. Variant order rotated within each round and workload order reversed between rounds. The complete matrix checked 4,259,840 initial SET replies, 12,582,912 changing SET replies and 12,582,912 GET responses byte for byte. The pipeline depths were 16 and 64. Each key contained 16 binary bytes. The Intel Core i9-10900KF host was shared with other processes. These binaries used the ordinary vector directory and had no profile-guided optimization.

The write prototype looked up the row before calling the insertion API. With hashbrown 0.17.2, requesting a general entry reserves space before checking whether an existing row matches. An update can consequently enlarge a full page. The prototype kept the same keyed hash, compared the complete key, and used the insertion API only after a miss. A miss can visit the probe group twice. The following numbers are differences between median per-run TCP throughputs. Each cell used four separately seeded processes per build.

| Keys | Value bytes | P16 SET | P64 SET | P16 GET | P64 GET |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,024 | 32 | -2.7% | -5.2% | -10.5% | -9.4% |
| 1,024 | 256 | -1.7% | +2.7% | +8.2% | +7.7% |
| 65,536 | 32 | +23.5% | +22.7% | +11.0% | +17.9% |
| 65,536 | 256 | +8.3% | +3.2% | +0.4% | +0.9% |

At 65,536 keys, 13 of 16 paired SET runs and 11 of 16 paired GET runs favored this change. At 1,024 keys, five SET runs and eight GET runs favored it. The separate route experiment cached the page mask and last page. Its SET differences ranged from -16.4% to +14.1%. The combined experiment ranged from -21.7% to +22.8%. An earlier 16-observation check of the combined change also reversed direction for a repeated large-keyspace case. The data support a controlled follow-up for the write change. Production retained the existing implementation.

An isolated hash test rotated six methods in each of six rounds across 16 fixed lengths and one mixed-length distribution. Each timing covered 131,072 accesses. The baseline median was 15.86 ns for a 16-byte key and 23.75 ns for the mixed distribution. A separately keyed SipHash-1-3 measured 15.23 ns and 22.81 ns. The optimized AES-128-CMAC probe measured 15.35 ns and 51.15 ns. Its complete tag agreed with the RustCrypto CMAC implementation for every length from zero through 4,096 bytes. The standard and length-specialized standard hash implementations also agreed for every tested length. The project retained the standard randomized hasher. [AES-CMAC specification](https://www.rfc-editor.org/rfc/rfc4493)

The 32 in-process samples compared the baseline with the combined experiment across one through 262,144 keys. All cloned indexes shared the original directory without allocating. With 65,536 keys, median allocation requests for the first write after cloning were 6,400 and 7,616 bytes. During the following 4,096 writes, median times were 4,611 and 3,945 ns per write. With 262,144 keys, those times were 3,703 and 4,330 ns. The harness also checked separation of old and current values. Its resident-set samples were process working-set differences on Windows. These COW results apply to the combined prototype. The adaptive full-page patch and long-key hashing programs in the reproduction archive are unmeasured follow-up experiments. [All samples and binary hashes](results/key-routing-4a48b85.json) · [Patches and runners](results/key-routing-4a48b85-source.tar.gz)

## Independent page-write control with PGO

The baseline `a31d052` and write candidate `e7308c3` each had a fresh Linux PGO build. On a second physical computer, an AMD Ryzen AI Max+ 395, the same two binaries ran through four ABBA/BAAB blocks. Each of the 16 server processes used an independent hash seed. The server ran on Linux CPU 2 and the client on CPU 4, on distinct physical cores as reported by the guest. Every server thread's affinity was checked after each case. The network-isolated WSL2 container had a two-CPU quota and 1 GiB memory limit. It recorded zero throttled periods. Each server completed a full 1,024-key warm-up before its eight measured cases.

| Keys | Value bytes | Depth | Initial SET rate | Overwrite rate | GET rate | Overwrite CPU/command | GET CPU/command |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,024 | 32 | 16 | -3.2% | +0.1% | +0.5% | +0.6% | -0.1% |
| 1,024 | 32 | 64 | -0.2% | -0.2% | +0.4% | +0.8% | +0.2% |
| 1,024 | 256 | 16 | -4.3% | -0.4% | +0.8% | +0.9% | -0.3% |
| 1,024 | 256 | 64 | -0.3% | -2.1% | -0.2% | +1.5% | -1.1% |
| 65,536 | 32 | 16 | -1.5% | -0.1% | +0.5% | +0.3% | -0.0% |
| 65,536 | 32 | 64 | -0.5% | +1.3% | +0.2% | -1.5% | +0.1% |
| 65,536 | 256 | 16 | +2.7% | +1.5% | +1.0% | -0.9% | -0.7% |
| 65,536 | 256 | 64 | +0.6% | +2.5% | +2.9% | -2.8% | -3.0% |


The entries are percentage differences between the two median rates or process CPU times across eight server runs per build. The client checked 4,259,840 initial SET replies, 12,582,912 changing SET replies and 12,582,912 GET payloads in the measured cases. Sixteen further warm-ups were excluded. One client drove one connection at a time. The POSIX process CPU clock accounted for every server thread separately from the client's wall clock. Both builds used independently trained profiles, so the comparison includes any effect of their code layout.

At 65,536 keys and 256-byte values with depth 64, six of eight adjacent pairs favored the candidate for SET throughput. Under that workload, median SET CPU fell 2.8% and median GET CPU fell 3.0%. The 1,024-key SET rates were within +0.1% to -2.1%. The control did not reproduce the large Windows wins across the matrix. The project retained the original page-write path. [Raw results and binary hashes](results/page-write-control-a31d052.json) · [Client and runner](results/page-write-control-a31d052-source.tar.gz)
