<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/assets/rivet-logo-dark.svg">
  <img alt="RIVET" src=".github/assets/rivet-logo-light.svg" width="380">
</picture>

### Ring-backed In-memory Versioned Event Table

**A key-value and event store in Rust.**<br>
Embed a table, serve Redis clients and native workers together, or deploy a dedicated RVT/2 server.

[![CI](https://img.shields.io/github/actions/workflow/status/HPCL-IO/RIVET/ci.yml?branch=main&style=flat-square&logo=github&label=CI)](https://github.com/HPCL-IO/RIVET/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/HPCL-IO/RIVET?include_prereleases&style=flat-square&color=E8590C&label=release)](https://github.com/HPCL-IO/RIVET/releases)
[![License](https://img.shields.io/github/license/HPCL-IO/RIVET?style=flat-square&color=2F81F7)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-2024_edition-B7410E?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org)
<br>
[![Redis protocol](https://img.shields.io/badge/Redis-RESP2%20%7C%20RESP3-DC382D?style=flat-square&logo=redis&logoColor=white)](SERVER.md#redis-compatibility)
[![Platforms](https://img.shields.io/badge/platforms-Linux%20%7C%20Windows-555555?style=flat-square)](https://github.com/HPCL-IO/RIVET/releases)
[![Podman](https://img.shields.io/badge/Podman-rootless%20OCI-892CA0?style=flat-square&logo=podman&logoColor=white)](SERVER.md#podman-quadlet)
[![io_uring](https://img.shields.io/badge/Linux-io__uring-FCC624?style=flat-square&logo=linux&logoColor=black)](LIBRARY.md#linux-worker-notifications)

[Quick start](#quick-start) · [Server guide](SERVER.md) · [Library guide](LIBRARY.md) · [Performance](#performance) · [Verification](VERIFICATION.md) · [Releases](https://github.com/HPCL-IO/RIVET/releases)

</div>

---

Every RIVET table keeps its keys together with an ordered ring of recent changes. Subscribers follow mutations with independent cursors. In the full server, Redis clients and native workers read and write the same databases.

## Highlights

<table>
<tr>
<td width="50%" valign="top">

**🔌 Works with Redis clients**<br>
RESP2 and RESP3 on port 6379 serve strings, lists, sets, hashes with field TTLs, sorted sets, streams, JSON, time series and probabilistic data structures.

</td>
<td width="50%" valign="top">

**⚡ Native transactions**<br>
RVT/2 on port 6380 provides atomic binary batches, revision guards, counters and vector dot products. Existing RVT/1 clients keep their command set.

</td>
</tr>
<tr>
<td valign="top">

**🔁 Change feed built in**<br>
Every mutation gets a revision. `RVSNAPSHOT` and `RVCHANGES` hand out a consistent snapshot and the exact ordered stream of changes after it.

</td>
<td valign="top">

**🎯 Exact ownership checks**<br>
`remove_if_revision` removes a key only while it still holds the generation you wrote, so stale sessions never close fresh ones.

</td>
</tr>
<tr>
<td valign="top">

**💾 Crash-safe snapshots**<br>
Periodic, manual and shutdown snapshots are synced to disk, atomically swapped in and guarded by an exclusive lock. Absolute TTLs survive restarts.

</td>
<td valign="top">

**🛡️ Secure defaults**<br>
Loopback listeners, ACLs, TLS and mutual TLS, isolated tenant databases, connection and memory quotas, and an administrator audit log.

</td>
</tr>
<tr>
<td valign="top">

**📦 Ships anywhere**<br>
Static binaries for Linux and Windows, a rootless read-only OCI image with all capabilities dropped, and Podman Quadlet units.

</td>
<td valign="top">

**🚀 Linux `io_uring` wakeups**<br>
Optional `IORING_OP_MSG_RING` notifications hand revisions straight to a worker's completion queue.

</td>
</tr>
<tr>
<td valign="top">

**🧳 Painless migration**<br>
A resumable tool copies from Redis with exact expiration times, verifies both directions and supports rollback.

</td>
<td valign="top">

**🌐 HTTP adapter**<br>
An optional server gateway provides OpenAPI, WebSocket changes, gRPC and a web console. Memcached clients can use classic text, meta text and binary requests.

</td>
</tr>
</table>

## Architecture

```mermaid
flowchart LR
    subgraph full["rivet-server"]
        redis["RESP2 / RESP3 · optional 6379"] --> commands["Command dispatcher<br/>MULTI · WATCH · scripting"]
        v1["RVT/1 · 6380"] --> commands
        v2["RVT/2 · 6380"] --> typed["Typed batch planner"]
        commands --> db[("Shared tables<br/>TTLs · revisions")]
        typed --> db
        db --> effects["Journal · replicas · invalidations"]
    end
    subgraph standalone["rivet-native"]
        direct["RVT/2 · 6380"] --> owners["Per-database owners<br/>Typed batch planner"]
        owners --> ram[("In-memory tables")]
        owners --> disk["Optional per-database journals and checkpoints"]
    end
```

The full server selects the native protocol by a four-byte preface. RVT/2 reaches the typed planner without creating a command name, a Redis argument list or a MULTI queue. The full server supports [separate native permission rules](ACCESS.md) and publishes a committed change to all readers. [Coordinated RVT/2 batches](RVT2.md#coordinated-batches) commit across local shards with one revision. Setting `RIVET_RESP=off` closes the RESP listener at startup while preserving RVT/1, RVT/2 and the shared storage services.

The dedicated executable builds with only the `native-server` feature. Each database belongs to one owner. On Linux the scheduler distributes owners across available NUMA nodes. The [embedded API](LIBRARY.md#typed-binary-tables) and both RVT/2 servers use the same batch planner. Each process owns its own data.

| Deployment | Choose it for | State |
|---|---|---|
| `rivet-server` | Mixed clients, transactions, replication, TLS or recovery | Shared databases 0–15 with optional snapshot and journal |
| `RIVET_RESP=off rivet-server` | The same services with a native-only listener | The same full databases and durability settings |
| [`rivet-native`](NATIVE.md) | Dedicated, partitioned RVT/2 workloads | Independent databases with optional durable journals and checkpoints |
| `kernel::Store` | In-process batches with binary keys | Caller-owned memory and synchronization |

## Performance

With 16,384 unrelated keys, two-key cross-shard MGET was **35.52× faster than RC1** in six paired rounds. With only the two requested keys present, the ratio was 0.99×. [Workload and raw results](benches/RVT2.md#two-key-reads-across-local-shards)

On the full 0.4.0-rc.3 server, switching off an idle RESP listener changed RVT/2 throughput by **−0.62% to +0.46%** across four loopback workloads. [Ten paired rounds on five configurations](benches/RVT2.md)

For 768-element vectors, runtime-selected AVX2 accelerated the dot product by **6.06× on Linux** and **4.15× on Windows** relative to the portable implementation on each test machine. These figures measure computation on warm data. [Vector measurements](benches/RVT2.md#vector-computation)

### Earlier comparisons with other servers

The same RC4 Linux executable led all 12 combinations of host, command and pipeline depth in two six-round comparisons. The tests used eight RESP connections, one CPU for the server and a separate CPU for a single stock Redis Benchmark process. Each lead compares the median with the fastest measured Redis 8.10.5, Valkey 9.0.1 or Dragonfly 1.34.1 configuration in that cell.

| CPU | Pipeline depth | SET/s | Lead | GET/s | Lead |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ryzen 9 7945HX | 1 | 43,145 | +18.7% | 42,938 | +19.4% |
| Ryzen 9 7945HX | 16 | 563,406 | +17.5% | 679,900 | +31.8% |
| Ryzen 9 7945HX | 64 | 1,531,508 | +26.2% | 1,595,327 | +20.5% |
| Ryzen AI Max+ 395 | 1 | 114,221 | +11.0% | 117,754 | +16.3% |
| Ryzen AI Max+ 395 | 16 | 1,705,180 | +39.2% | 1,719,722 | +20.4% |
| Ryzen AI Max+ 395 | 64 | 3,278,934 | +51.8% | 5,236,081 | +112.0% |

RC4 used one dedicated worker and a bounded 300 µs poll interval. Under load this can use a full core. Polling defaults to zero. Depth one used 65,536 keys and 256-byte values. Deeper pipelines used 1,024 keys and 64-byte values. The hosts used different WSL2 network routes. Compare servers within the same host and workload. [Ryzen 9 results](benches/RYZEN_RC4.md) · [Ryzen AI results](benches/RYZEN_395.md) · [Recalculate both](VERIFICATION.md#workload-comparisons)

The largest measured lead on the Ryzen AI Max+ 395 came from deep pipelines. Both depth-64 margins increased on this host, while both depth-one margins decreased. Three of the six margins grew overall. Differences in networking and kernels prevent attributing the change to the CPU generation alone. RC5 selects a vectorized dense HyperLogLog decoder at runtime on x86-64 CPUs with SSSE3. With eight dense keys per PFCOUNT, this path delivered 6.54× and 7.08× the throughput of the same binary with SIMD disabled on the two test hosts. [Paired measurements](VERIFICATION.md#dense-hyperloglog)

The 20% throughput target was reached in seven of the 12 cases. A separate test on the 7945HX used four independent load processes on private loopback. At depth one, RC4 trailed Redis by 6.0% for SET and 2.7% for GET. [Independent clients](benches/completion/RYZEN_INDEPENDENT_CLIENTS.md) · [CPU profiles](benches/PROFILING.md) · [Windows measurements](SERVER.md#benchmarks)

At 128 connections and depth 64, RC3 reached **2,985,292 SET/s and 3,460,802 GET/s**, 52.2% and 50.2% ahead of the strongest peer medians. At depth one the same client used 97% of its CPU across participants. RC3 led by 0.4% on SET and trailed by 2.3% on GET. [128-connection runs](benches/RYZEN_RC3.md#more-connections-at-the-same-request-counts) · [Depth-one data checks](benches/completion/RYZEN_CEILING_128.md)

## Redis compatibility

The 0.4.0-rc.3 standalone profile matched **2,288 of 2,288 observed Redis 8.0.4 passes** in the external test run. Only 39 of 93 units produced reference passes. One of those units ended early on both servers. Both the default and compatibility configurations passed 16 separate comparison suites against Redis 8.0.4 and 8.10.5. [Scope and exclusions](VERIFICATION.md) · [Command guide](SERVER.md#redis-compatibility)

Set `RIVET_REDIS_COMPAT=8.0` for the Redis admission policy, larger RESP requests and live administration. Use `rivet-server` when Redis and native clients share data. The separate [rivet-native executable](NATIVE.md) runs RVT/2 without a Redis parser or command dispatcher.

On a single Linux host, the profile's median paired GET and SET throughput exceeded Redis 8.0.4 by **3.8% to 8.2%** across four loopback cases. See the [workloads, latency and sorted-set regression](benches/REDIS.md).

## Server capabilities in this checkout

| Workload | Entry point |
| --- | --- |
| Redis clients, functions, field expiration, vector sets, indexed search and revision guards | [Server command guide](SERVER.md#redis-compatibility) |
| Journal, revision-based recovery, encrypted storage and incremental backups | [Persistence and server settings](SERVER.md) |
| Multi-core workers, cross-shard Lua, slot transfers and independent network shards | [Local workers](SERVER.md#local-worker-cluster) / [Network shards](ha/SHARDING.md) |
| Replication and Sentinel, majority-committed writes, or regional CRDT data | [Server replication](SERVER.md#asynchronous-replication) · [Quorum endpoint](ha/README.md) · [Regional replication](ha/REGIONS.md) |
| HTTP, WebSocket, gRPC, browser console and memcached | [Network gateways](gateway/README.md) |
| Python, Go, Node.js, Java and embedded C applications | [Client and C bindings](bindings/README.md) |
| Kubernetes reconciliation, Windows service lifecycle and Unix upgrades | [Kubernetes](SERVER.md#kubernetes-operator) · [Operation and upgrades](SERVER.md#unix-process-upgrades) |
| Compatibility results, workload comparisons and reproduction | [Verification](VERIFICATION.md) |

The services around the server are native Rust programs: `rivet-quorum`, `rivet-shards`, `rivet-regions`, `rivet-gateway`, `rivet-memcached`, `rivet-migrate`, `rivet-backup`, `rivet-cdc`, `rivet-upgrade` (Unix) and `rivet-operator`. Build them all with `cargo build --locked --release --workspace --bins`.

The 0.4.0-rc.4 downloads include these features. See the [release guide](RELEASING.md) to build, package and verify them from source.

## Quick start

### Cargo (0.4.0-rc.3)

Install the [rivet-store package](https://crates.io/crates/rivet-store/0.4.0-rc.3) with Rust and a native C/C++ toolchain. See the [build prerequisites](RELEASING.md) for platform details.

```sh
cargo install rivet-store --version 0.4.0-rc.3 --locked --features server,client --bin rivet-server --bin rivet-cli
rivet-server
```

Cargo installs the executables on your PATH. Use `rivet-cli` in place of `./rivet-cli` in the examples below. For the [standalone RVT/2 server](NATIVE.md), install only `rivet-native`.

```sh
cargo install rivet-store --version 0.4.0-rc.3 --locked --features native-server --bin rivet-native
```

### Linux (v0.4.0-rc.4)

```sh
curl -LO https://github.com/HPCL-IO/RIVET/releases/download/v0.4.0-rc.4/rivet-0.4.0-rc.4-linux-amd64.tar.gz
curl -LO https://github.com/HPCL-IO/RIVET/releases/download/v0.4.0-rc.4/rivet-0.4.0-rc.4-SHA256SUMS
sha256sum -c --ignore-missing rivet-0.4.0-rc.4-SHA256SUMS
mkdir rivet && tar -xzf rivet-0.4.0-rc.4-linux-amd64.tar.gz -C rivet && cd rivet
./rivet-server
```

### Windows (v0.4.0-rc.4)

```powershell
Invoke-WebRequest https://github.com/HPCL-IO/RIVET/releases/download/v0.4.0-rc.4/rivet-0.4.0-rc.4-windows-x64.zip -OutFile rivet.zip
Expand-Archive rivet.zip -DestinationPath rivet
.\rivet\rivet-server.exe
```

### Podman (v0.4.0-rc.4)

```sh
podman load -i rivet-0.4.0-rc.4-linux-amd64.oci.tar
podman run -d --name rivet --network host --read-only --cap-drop ALL \
  -v rivet-data:/data:U -e RIVET_SNAPSHOT=/data/state.rvt localhost/rivet:0.4.0-rc.4
```

For a systemd-managed service, use the Quadlet units in [`deploy/`](deploy) as described in the [server guide](SERVER.md#podman-quadlet).

### From source

```sh
git clone https://github.com/HPCL-IO/RIVET.git
cd RIVET
cargo build --locked --release --features server,client --bins
./target/release/rivet-server
```

## Usage

### Atomic native operations

Start `rivet-server` and use another shell for the client. The default CLI protocol remains RVT/1. The following commands use a new key in database zero.

```sh
./rivet-cli --rvt2 PUT visits 41
./rivet-cli --rvt2 ADD visits 1
redis-cli GET visits
epoch=$(./rivet-cli --rvt2 EPOCH)
rev=$(./rivet-cli --rvt2 REV visits)
./rivet-cli --rvt2 --epoch "$epoch" --if-rev "$rev" ADD visits 1
```

The Redis read returns `42`. The final write succeeds only if the epoch and revision still match. For multiple operations in one commit, see the [RVT/2 Rust client](RVT2.md). To deploy only the typed kernel, build `cargo build --locked --release --no-default-features --features native-server --bin rivet-native` and run that binary on its own address.

### Any Redis client

```sh
redis-cli SET device:42 session-a
redis-cli GET device:42
redis-cli EVAL "return redis.call('GET', KEYS[1])" 1 device:42
redis-cli RVSNAPSHOT
redis-cli RVCHANGES <epoch> <revision> 100
```

`RVSNAPSHOT` returns `[epoch, revision, values]`. `RVCHANGES` returns the ordered `[revision, key, value]` rows after a revision, with a null value for a deletion.

### Rust client

```toml
[dependencies]
rivet-store = { version = "=0.4.0-rc.3", features = ["client"] }
```

```rust
use rivet_kv::{client::NativeClient, protocol::{Op, Reply}};

fn main() -> std::io::Result<()> {
    let mut worker = NativeClient::connect("127.0.0.1:6380")?;
    let replies = worker.pipeline(&[
        (Op::Set, &[b"device:42", b"session-a"]),
        (Op::Get, &[b"device:42"]),
    ])?;
    assert_eq!(replies[1], Reply::Bulk("session-a".into()));
    Ok(())
}
```

### Embedded

```rust
use std::num::NonZeroUsize;
use rivet_kv::Rivet;

let table = Rivet::new(NonZeroUsize::new(1024).unwrap());
let mut worker = table.subscribe();
let revision = table.put("device/42", "session-a");
assert!(table.remove_if_revision("device/42", revision));

let mut batch = Vec::new();
assert_eq!(worker.drain_into(&mut batch, 32), Ok(2));
```

The [library guide](LIBRARY.md) covers concurrency, retention, `io_uring` wakeups and the HTTP adapter.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `RIVET_REDIS_BIND` | `127.0.0.1:6379` | RESP2/3 socket address |
| `RIVET_NATIVE_BIND` | `127.0.0.1:6380` | RVT/1 and RVT/2 socket address |
| `RIVET_RESP` | `on` | Set to `off` to omit the Redis listener in the full server |
| `RIVET_PASSWORD_FILE` | unset | Shared password file, preferred over `RIVET_PASSWORD` |
| `RIVET_PASSWORD` | unset | Shared default-user password |
| `RIVET_RING_CAPACITY` | `4096` | Retained mutations per logical database |
| `RIVET_MAX_CLIENTS` | `4096` | Concurrent connections across both ports |
| `RIVET_SNAPSHOT` | unset | Snapshot file for data, types and absolute TTLs |
| `RIVET_SNAPSHOT_SECONDS` | `60` | Snapshot interval |

## Documentation

| Guide | Contents |
|---|---|
| [Server guide](SERVER.md) | Configuration, Redis command coverage, RVT/1 and RVT/2, Rust client, Podman, migration from Redis, benchmarks |
| [Library guide](LIBRARY.md) | Embedded table, cargo features, concurrency and retention, `io_uring` wakeups, HTTP adapter |
| [Network gateways](gateway/README.md) | HTTP/OpenAPI, WebSocket, gRPC, memcached TCP, web console and telemetry |
| [Verification results](VERIFICATION.md) | Upstream Redis functional tests, reference versions and benchmark conditions |
| [Release candidate notes](RELEASE_NOTES.md) | Implementation decisions, deployment boundaries and external verification |
| [Releases](https://github.com/HPCL-IO/RIVET/releases) | Binaries for Linux and Windows, the OCI image and checksums |

## Development

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo test --locked --all-features
cargo bench --locked --bench local
```

Network compatibility and migration checks against redis-py, Redis and LiveKit are described in [Reproduce the checks](SERVER.md#reproduce-the-checks).

## License

Copyright 2026 RIVET team. Licensed under the [Apache License, Version 2.0](LICENSE).
