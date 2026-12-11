# RIVET

**Ring-backed In-memory Versioned Event Table** is a key-value and event store written in Rust. Every table keeps its keys together with an ordered ring of recent changes, so any number of subscribers can follow every mutation with their own cursor.

Embed it in a Rust process, or run it as a standalone server that speaks the Redis protocol and its own binary protocol, RVT/1. Redis clients and native workers share the same data.

## Highlights

- **Works with Redis clients.** RESP2 and RESP3 on port 6379: strings, hashes, sets, TTLs, `WATCH`/`MULTI`/`EXEC` transactions, Pub/Sub, Lua 5.1 scripts and 16 logical databases. Checked with redis-py 8.2.0 against Redis 7.2.11, and with two LiveKit 1.13.11 nodes sharing one RIVET instance.
- **Fast native protocol.** RVT/1 on port 6380 with pipelining and a lightweight Rust client: 1,396,497 GET/s and 995,367 SET/s on a single loopback connection ([measurements](SERVER.md#benchmarks)).
- **Change feed built in.** Every mutation gets a revision. `RVSNAPSHOT` and `RVCHANGES` return a consistent snapshot and the exact ordered stream of changes after it, over both protocols.
- **Exact ownership checks.** `remove_if_revision` removes a key only if it still holds the generation you wrote.
- **Consumers never hold up publishers.** Each subscriber has an independent cursor. A consumer that falls behind gets a precise `Lagged` signal with the oldest revision still available.
- **Linux `io_uring` wakeups.** Optional `IORING_OP_MSG_RING` notifications hand revisions straight to a worker's completion queue.
- **Crash-safe snapshots.** Periodic, manual and shutdown snapshots are written to a temporary file, synced and atomically swapped in. Values, types and absolute TTLs are restored on start.
- **Secure defaults.** Loopback listeners, password authentication from a file or the environment, a connection cap, and a heap and time budget for every Lua script.
- **Ready to deploy.** Static binaries for Windows x64 and Linux x86-64, a rootless read-only OCI image with all capabilities dropped, and Podman Quadlet units.
- **Painless migration.** A resumable tool copies from Redis with exact expiration times, verifies both directions and supports rollback.

## Quick start

```sh
git clone https://github.com/HPCL-IO/RIVET.git
cd RIVET
cargo build --locked --release --features server,client --bins
./target/release/rivet-server
./target/release/rivet-cli SET device:42 session-a
redis-cli -p 6379 GET device:42
```

The [server guide](SERVER.md) covers configuration, Redis compatibility, the RVT/1 wire format, the Rust client, Podman deployment, migration and benchmarks.

## Embedded library

```rust
use std::num::NonZeroUsize;
use rivet_kv::Rivet;

let table = Rivet::new(NonZeroUsize::new(1024).unwrap());
let mut worker = table.subscribe();
let first = table.put("device/42", "session-a");
let second = table.put("device/42", "session-b");
assert!(!table.remove_if_revision("device/42", first));
assert_eq!(table.get("device/42").unwrap().revision, second);

let mut batch = Vec::new();
assert_eq!(worker.drain_into(&mut batch, 32), Ok(2));
assert_eq!(batch[1].value.as_deref(), Some(&b"session-b"[..]));
```

A device connection index can keep the revision returned by `put` and use `remove_if_revision` to close exactly that generation.

### Concurrency and retention

Readers share a read lock. Writers take one write lock for the map update, the next revision and the ring slot, so each successful mutation produces exactly one ordered change. `create` returns the existing entry on conflict. `take` atomically removes and returns a value. A removal event carries `None`.

`subscribe()` starts at the current tail, and every subscriber has an independent cursor. `drain_into` appends a batch to the caller's reusable vector. Keys and binary values use shared ownership, so consumers can keep a batch after its ring slots have been reused. Publishers never wait for consumers. A cursor that falls behind receives `Lagged { missed, oldest_available }`, and `snapshot()` returns the current entries with a matching fresh cursor under one lock.

Ring capacity is counted in events. Each table provides one mutation order. Assign independent tables to individual workers to scale writes across cores, each with its own revision space. The embedded table lives in memory, which suits routing state, presence and local notifications. For persistence across restarts, run the server with snapshots.

### Linux worker notifications

```sh
cargo run --release --locked --features uring --example ring_wakeup
```

The example creates a subscriber before starting its producer. It writes 64 values, then sends one revision with `IORING_OP_MSG_RING` to wake the consumer. The worker receives the revision in its completion queue and reads the changes from shared memory. Each channel has one sender and one receiver with dedicated rings in the same process, so give every worker that needs explicit wakeups its own channel. The publisher owns batching and calls `notify` after publication.

The adapter probes kernel opcode support when it opens. `notify` waits for the source completion and reports kernel errors. Committed mutations stay readable through the cursor even if a wakeup fails, so a consumer can always catch up from the table. A successful wakeup confirms delivery to the destination ring, and the cursor tracks application-level consumption. The table and plain subscriptions work on every platform without a kernel ring.

## HTTP adapter

```sh
cargo run --release --locked --features http --bin rivet-http
cargo run --quiet --locked --features http --bin rivet-http -- --openapi
```

A small REST service over an embedded table, with an OpenAPI description printed by `--openapi`. It listens on `127.0.0.1:6543`; set `RIVET_BIND` to choose another address. Request bodies are text, while the embedded API accepts binary values directly.

| Method | Path | Result |
|---|---|---|
| POST | `/{key}` | Create, or 409 if present |
| POST | `/{key}/replace` | Insert or replace |
| GET | `/{key}` | Return stored bytes, or 404 |
| GET | `/{key}/once` | Atomically take the value, or 404 |
| DELETE | `/{key}` | Remove, or 404 |
| GET | `/list?prefix=text` | JSON object of entries whose key contains `text`, with values parsed as JSON (`null` for other values) |

## Verification

```sh
cargo test --locked --all-features
cargo bench --locked --bench local
```

The benchmark uses 1,024 warmed keys, 64-byte values and 1,048,576 operations per case. It measures embedded reads and replacement writes followed by two cursor reads in batches of 64, all on one thread, so it shows the cost of the engine itself. Network benchmarks are in the [server guide](SERVER.md#benchmarks).

## License

Copyright 2026 RIVET team.

Licensed under the [Apache License, Version 2.0](LICENSE).
