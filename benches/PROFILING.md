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

Redis Benchmark 8.10.5 times a pipeline from writing the batch until the first readable response. It records that measurement for the replies in the batch. A depth-one run measures single outstanding requests on each connection. [Redis Benchmark source](https://github.com/redis/redis/blob/8.10.5/src/redis-benchmark.c)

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

## Profile-guided optimization trial

An exploratory comparison at `9429519` used one ordinary release and one profile-guided Linux release built from the same tree. Both images ran under the same server and client CPU affinities. The profile-guided executable won three of four P16 pairs for both SET and GET. The median P16 SET p99 increased from 2.067 to 2.271 ms. The median GET p99 decreased from 0.999 to 0.771 ms. The ranges and host load for each run are in the raw data.

| Workload | Runs | Ordinary SET/s | Profile-guided SET/s | Ordinary GET/s | Profile-guided GET/s |
|---|---:|---:|---:|---:|---:|
| 1,024 keys, 64 bytes, P16, 500,000 per command | 4 | 231,610 | 303,469 | 325,136 | 471,524 |
| 16,384 keys, 256 bytes, P1, 150,000 per command | 2 | 43,148 | 61,685 | 57,585 | 63,726 |

The two JSON files identify the ordinary image as `RIVET baseline` and the profile-guided image as `RIVET`. [P16 trial](results/pgo-9429519-p16.json) · [P1 trial](results/pgo-9429519-p1.json)

At `5c5d4c0`, the same compilation trial yielded these medians. PGO won all four paired P16 SET samples and three of four GET samples. P16 median p99 fell from 4.391 to 1.071 ms for SET and rose from 0.663 to 1.287 ms for GET. The P1 trial had one win and one loss per command. Its PGO SET p99 ranged from 0.391 to 6.279 ms. [P16 samples](results/pgo-5c5d4c0-p16.json) · [P1 samples](results/pgo-5c5d4c0-p1.json)

| Workload | Runs | Ordinary SET/s | Profile-guided SET/s | Ordinary GET/s | Profile-guided GET/s |
|---|---:|---:|---:|---:|---:|
| 1,024 keys, 64 bytes, P16, 500,000 per command | 4 | 210,927 | 365,512 | 428,272 | 500,107 |
| 16,384 keys, 256 bytes, P1, 150,000 per command | 2 | 54,124 | 47,184 | 69,229 | 74,194 |

Callgrind counted 106,276,583 ordinary and 77,696,226 PGO instructions for 20,000 SET requests. It counted 76,231,989 ordinary and 54,665,146 PGO instructions for the same number of GETs. The ordinary and PGO text sections matched their symbolized copies, with SHA-256 `9a111ac863986f136621be1e508886f4e497e4d7eb4ca87294b52fe808833479` and `e77f7f3b83ba9f2318a81fa0acd533aa044fbec340431e1608d5205d9c6666e6` respectively. [Ordinary SET](results/profile-5c5d4c0/ordinary-set.callgrind.gz) · [Ordinary GET](results/profile-5c5d4c0/ordinary-get.callgrind.gz) · [PGO SET](results/profile-5c5d4c0/pgo-set.callgrind.gz) · [PGO GET](results/profile-5c5d4c0/pgo-get.callgrind.gz)

## Release instruction counts

The Linux RC2 release uses the profile-guided server from `2d200d0`, SHA-256 `8cf78ee1a9be8ea66930c1bf2a257a39c864c54b00008e4fb8467f71ee6dd03b`. Its text section matched its symbolized copy at `3ec318be010ad7aacf712bfd64ec35a6e1a763af9ae801e01c72ccb0c61efc11`. The ordinary build matched its own symbolized copy at `4770c2ae01e1343b3d16d4d7a4fea941416c73952d802c23296aad7781a3dfc0`. All three profiles below use 20,000 requests per command with P16, eight clients, 1,024 warm keys and 64-byte values.

| Linux server | SET instructions | SET per requested operation | GET instructions | GET per requested operation |
|---|---:|---:|---:|---:|
| RC1 production | 267,489,872 | 13,374 | 154,006,926 | 7,700 |
| RC2 ordinary | 106,056,250 | 5,303 | 76,028,718 | 3,801 |
| RC2 production, PGO | 78,144,715 | 3,907 | 54,751,405 | 2,738 |

RC2 production executed 70.79% fewer SET instructions and 64.45% fewer GET instructions than RC1 for this workload. PGO accounted for a further 26.32% reduction for SET and 27.99% for GET relative to the ordinary RC2 build. Compiler inlining changes the attribution of individual functions, so compare total instructions across toolchain variants. [Ordinary SET](results/profile-2d200d0/ordinary-set.callgrind.gz) · [Ordinary GET](results/profile-2d200d0/ordinary-get.callgrind.gz) · [Production SET](results/profile-2d200d0/pgo-set.callgrind.gz) · [Production GET](results/profile-2d200d0/pgo-get.callgrind.gz)

## Borrowed string requests

The static Linux server at 0c7ae643760eefd05c7e166ce516e2f813d3a26e and its symbolized companion had the same machine code. Their `.text` section SHA-256 was 4f17b873d70eecb2c9a3b407f539e98ac83cdb35e258e5be96fde98198642008. The shipping-style stripped binary SHA-256 was cbf963699137b5025a4f0e5f821a1d90816f9d97a2edc3487b7329213a2f7cc0. The run used the single-threaded reactor, the same client workload and the same 20,000 requests per operation as the preceding instruction profiles.

| Command | Total instructions | Instructions/request | RC2 instructions/request | Difference |
|---|---:|---:|---:|---:|
| SET | 59,384,955 | 2,969 | 3,907 | −24.0% |
| GET | 31,863,112 | 1,593 | 2,738 | −41.8% |

The database storage function accounted for 50.4% of SET instructions including callees and 37.9% inside the function. The guarded lookup, command timing and tracking of reads accounted together for 64.0% of GET instructions inside the string command handler and its callees. [SET profile](results/profile-0c7ae64/set.callgrind.gz) · [GET profile](results/profile-0c7ae64/get.callgrind.gz)

## Paged storage and received arguments

The profile-guided executable at aa2058c1 had SHA-256 `306b0f33ce9d6d8ede5cd4442839a95b6893c74f455483300e241f8d73bc0483`. Its stripped and symbolized executable text sections both had SHA-256 `c35ce7e79300aa9a0e6a2fccaab5fcc835abb6a42652a6314f02d7e32b8c8401`. With eight connections, depth 16, 1,024 keys, 64-byte values and bounded polling disabled, Callgrind 3.24 recorded 37,625,316 instructions for 20,000 SETs and 21,589,801 for 20,000 GETs. That gives 1,881 and 1,079 instructions per request, down from 3,907 and 2,738 in RC2. On SET, database dispatch and the page update accounted for 21.2% and 18.3% of the total inside their own functions. The buffered command loop accounted for 15.7%. On GET, the loop and the database lookup accounted for 33.0% and 28.1%. [SET](results/profile-aa2058c1/set.callgrind.gz) · [GET](results/profile-aa2058c1/get.callgrind.gz)

## Socket read sizes

An isolated Linux process recorded the byte counts of successful `recvfrom` calls under `strace -f -s 0`. Each run used the same redis-benchmark installation, eight connections, 1,024 keys and 12,288 SETs. The figures include connection setup. The candidate reserves space for the previous read when the parsed input is empty. This allows a new network read to span a full pipeline even when the previous requests still own part of the old buffer.

| Depth | Value size | Bytes received per run | Reads at aa2058c1 | Reads at 60b9a2b4 |
|---:|---:|---:|---:|---:|
| 1 | 256 B | 3,686,478 | 12,738 | 12,290 |
| 16 | 64 B | 1,314,894 | 930 | 770 |
| 64 | 64 B | 1,314,894 | 354 | 194 |
| 64 | 256 B | 3,686,478 | 642 | 578 |

At 64-byte values the new build read all 768 depth-16 pipelines and all 192 depth-64 pipelines in one read each. At depth 1 it read each of the 12,288 ordinary 300-byte request frames in one call. The CPU-affinity throughput comparisons run separately without tracing. The JSON files include the client version, executable digest and full requested-capacity and returned-length histograms. [Original buffer](results/profile-aa2058c1/aa2058c1-reads.json) · [Reserved buffer](results/profile-aa2058c1/60b9a2b4-reads.json)

## Memory after verified binary rewrites

On the local i9-10900KF Linux guest, four fresh processes ran in A–B–B–A order. Each process wrote a deterministic permutation of 65,536 keys at four successive value sizes. Each value contained both its key index and the phase number. The client required a successful SET for every key, checked every byte read by GET, and checked DBSIZE after each phase. This produced 1,048,576 checked writes and the same number of checked reads. The values changed on every rewrite. RSS was sampled after verification, in MiB.

| String storage | 256 B fill | 256 B rewrite | 32 B rewrite | 256 B rewrite |
|---|---:|---:|---:|---:|
| Compact keys, first process | 51.65 | 69.64 | 67.91 | 67.91 |
| Compact keys and values, first process | 50.10 | 51.81 | 51.81 | 51.81 |
| Compact keys and values, second process | 49.95 | 51.55 | 51.55 | 51.55 |
| Compact keys, second process | 51.29 | 69.33 | 64.63 | 64.63 |

The four-process stock-client comparison on Ryzen recorded peak RSS throughout each complete run. The changes reduced the large-keyspace peak from 108.20 to 51.72 MiB, and raised the small-keyspace peak by 2.13–2.16 MiB. Those are separate machines, clients and sampling methods. [Reproduction driver](../tools/compare_value_residency.py) · [All per-phase Linux counters and executable hashes](results/profile-aa2058c1/verified-string-residency.json) · [Ryzen stock-client comparison](RESP_RYZEN.md#reusing-short-value-buffers)

## RC3 instruction counts

The packaged Linux server at product revision `deee0a3e` has SHA-256 `bd5f8f18a7006bc0029dce3494394c5d169df9ac3d3475dcc004d4949d0cebb1`. Its stripped release code and the symbolized profile companion have identical `.text` sections, SHA-256 `05566170094a3fc4c57bd474728429cf2bb138793bf37006612e895a53b865af`. Callgrind counted the server's instructions over 20,000 timed requests per command, after 25,000 SETs. The client used eight connections, pipeline depth 16, 1,024 random keys and 64-byte values. Bounded socket polling was disabled for instruction accounting. [SET profile](results/profile-deee0a3e/set.callgrind.gz) · [GET profile](results/profile-deee0a3e/get.callgrind.gz)

| Command | RC3 total instructions | RC3 per request | RC2 per request |
|---|---:|---:|---:|
| SET | 35,128,097 | 1,756 | 3,907 |
| GET | 21,688,759 | 1,084 | 2,738 |

A separate loopback packet count used revision `36b63b3c`, the fully checked changing-value client and 75,776 commands per process. At P1 Linux recorded 151,622 and 151,632 outgoing segments in two runs, including connection setup and teardown. Both runs recorded zero retransmissions, zero auto-corking events, 24 pure ACK events and fewer than ten delayed ACKs. At P16 the corresponding segment counts were 13,384 and 13,386. These observations place the P1 data exchange close to one request segment and one reply segment per command on this host. [Linux TCP counters and client samples](results/profile-deee0a3e/tcp-segments-36b63b3c.json)

## RC4 instruction counts

The release server at `9f918891` and the independently linked symbolized executable have the same SHA-256 for their `.text` sections, `c705cc9a0459cc90af9487c86e340bf73fa2a0fc2a64f0cbb5c796671449c1ac`. The RC3 workload was repeated with polling disabled and the same eight connections, depth 16, 1,024 keys and 64-byte values. A 25,000-command warm-up preceded separate measurements of 20,000 commands each.

| Command | RC4 instructions | RC4 per request | RC3 per request | RC2 per request |
|---|---:|---:|---:|---:|
| [SET](results/profile-9f918891/set.callgrind.gz) | 35,418,763 | 1,771 | 1,756 | 3,907 |
| [GET](results/profile-9f918891/get.callgrind.gz) | 21,733,305 | 1,087 | 1,084 | 2,738 |

Whole-server counts rose by 0.83% for SET and 0.21% for GET from RC3. These counts include socket handling and encoding. In the write sample the database and page update functions accounted for 22.30% and 19.23% of instructions in their own bodies. On reads, buffered dispatch and database lookup accounted for 32.59% and 27.66%. [Frozen compiler profile](../tools/pgo/README.md#frozen-rc4-profile)

## Short RESP headers

A Windows x64 measurement compared the complete wire modules from `deee0a3e` and `a31d052` in one optimized process. The parser recognized already buffered requests and returned the exact byte ranges of keys and values. Each side computed the sum of the start and end offsets of every field and checked it against the offsets recorded while generating the workload. Each timed interval parsed 2,097,152 frames in groups of 128. The first pair was a warmup. The next 16 pairs alternated which implementation ran first in groups of four. The executable ran on CPU 4 of the i9-10900KF host. Across five cases the 160 measured intervals covered 335,544,320 frames.

| Protocol and workload | Baseline ns/frame | Candidate ns/frame | Change in median time | Pairs faster |
|---|---:|---:|---:|---:|
| RESP GET | 8.51 | 4.30 | −49.4% | 16/16 |
| RESP SET, 64 bytes | 12.62 | 7.28 | −42.3% | 16/16 |
| RESP SET, 256 bytes | 13.30 | 8.60 | −35.4% | 16/16 |
| RESP mixed | 12.51 | 7.35 | −41.2% | 15/16 |
| RVT/1 mixed | 3.53 | 3.56 | +0.8% | 4/16 |

The mixed inputs include zero lengths, different key sizes and binary payloads through the four-digit length range. RVT uses binary lengths. The candidate folds the ASCII case bits of the three command letters and compares two overlapping eight-byte words. Both loads stay inside a checked 13-byte header. In the MSVC x64 assembly emitted by Rust 1.96.1, the baseline frame loop contained three call sites for the field decoder. In the candidate, the short decimal and field readers were inlined. Two calls to the general decimal reader remain for long or incomplete inputs. This experiment measures frame recognition in memory. It excludes storage, reply encoding and TCP.

From the Git checkout, run `python benches/measure_headers.py --cpu 4 --assembly headers.s --output headers.json` with the locked bytes, itoa and smallvec packages cached locally. [Driver](measure_headers.py) · [Rust workload](wire/headers.rs) · [All intervals](results/header-decoding-a31d052.json)

## Short TCP reads with four independent clients

On a Ryzen AI MAX+ 395 under WSL2, four single-thread Redis Benchmark processes used two connections each. A single worker on CPU 4 served clients on CPUs 6, 8, 10 and 12, with a 300 µs poll budget. The client processes shared a release barrier and the timer stopped on the last exit. Four pairs alternated order. In all, the 48 timed intervals covered 51,200,000 operations and 1,081,344 separate key checks. P1 used 65,536 keys of 256 bytes and 200,000 requests per interval. P16 and P64 used 1,024 keys of 64 bytes and respectively one and two million requests per interval. [All samples](results/short-read-9f918891.json.gz)

The Linux prototype `df52b5f3` cleared read readiness after a short socket read to avoid an immediate empty read. Median throughput changes relative to RC4 were between −0.86% and +1.07%. At depth one the prototype reduced userspace time but spent more time in the kernel. RC4 keeps the standard socket implementation. The times below are medians of process CPU seconds in each mode divided by the count of timed commands, converted to microseconds.

| Depth | Operation | RC4/s | Prototype/s | RC4 user / kernel µs | Prototype user / kernel µs |
|---:|---|---:|---:|---:|---:|
| 1 | SET | 36,331 | 36,020 | 4.150 / 23.450 | 3.800 / 23.800 |
| 1 | GET | 36,573 | 36,325 | 3.925 / 23.500 | 3.500 / 23.950 |
| 16 | SET | 531,048 | 536,736 | 0.330 / 1.525 | 0.350 / 1.505 |
| 16 | GET | 559,550 | 557,174 | 0.315 / 1.465 | 0.285 / 1.495 |
| 64 | SET | 1,664,298 | 1,664,821 | 0.215 / 0.375 | 0.195 / 0.402 |
| 64 | GET | 1,799,566 | 1,816,676 | 0.150 / 0.405 | 0.158 / 0.383 |

## Exact command timing within standalone string batches

The prototype at `2fd22954` measured the start and finish of every GET and SET and evaluated ACLs, SLOWLOG and latency events for each command. Under the existing Engine lock it accumulated calls, elapsed microseconds and failures separately for reads and writes. A change to the histogram bucket or release of the batch guard published the accumulated totals. Saturating integer addition preserves the original counter limits. In an independent RC3 run, 99,835 of 100,000 SETs and 99,975 of 100,000 GETs fell into the first microsecond histogram bucket.

Four alternating pairs ran on Linux loopback on the i9-10900KF with one server CPU, one stock client CPU, eight connections, 1,024 keys, 64-byte values and depth 16. Bounded polling was disabled. The 16 samples contained 4,194,304 timed commands and 16,384 separately verified keys. Both measured cores achieved at least 90% availability immediately before and after every sample. The RC3 rebuild from the unchanged server sources in `53345fb6` matched the release ELF byte for byte. The candidate used the same compiler flags and a fresh PGO profile from 129,600 verified training replies. [All timings, CPU counters, instruction totals, histograms and hashes](results/standalone-timing-runs.json.gz)

| Command | RC3/s | Candidate/s | Median paired throughput change | Paired wins | Median paired userspace instructions | Median paired userspace cycles | RC3 / candidate p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| SET | 1,328,001 | 1,593,949 | +14.0% | 3/4 | −0.46% | −12.45% | 0.251 / 0.227 |
| GET | 1,446,842 | 1,653,743 | +9.1% | 4/4 | −0.50% | −7.81% | 0.203 / 0.191 |

Under Callgrind, two RC3 samples averaged 1,777.3 instructions per SET and 1,076.7 per GET. Two candidate samples averaged 1,768.6 and 1,082.6 respectively. An earlier variant put two counters directly in Admin and generated 1,812.7 and 1,100.0 instructions per command using the frozen RC3 profile. SET throughput in the live experiment varied from −15.7% to +61.7% across pairs. The limited round count, spread and small instruction changes warrant independent testing on the release platform before selecting this prototype.

A separate live check compared exact accounting across alternating commands, transactions, errors, toggled latency tracking and a statistics reset. Both executables reported 1,155 GETs with one failure, 1,153 SETs without failures and histogram counts of 771 and 769. The final Linux prototype passed the administration, ACL, transaction, observability and tracking fixtures. The latter fixtures covered SLOWLOG and monitor delivery, runtime ACL revocation, WATCH and rollback.

~~~sh
python3 benches/completion/compare_servers.py --base /path/to/rc3 --candidate /path/to/candidate \
  --server-cpu 4 --client-cpu 6 --output timing-runs.json
~~~
