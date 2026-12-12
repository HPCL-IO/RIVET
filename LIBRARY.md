# RIVET embedded library

The `rivet-store` package exports the `rivet_kv` library. It gives a Rust process the same table the server uses, without a network hop: keys, values and a bounded ring of recent mutations behind one lock, with any number of independent cursors following the changes.

```toml
[dependencies]
rivet-store = "=0.4.0-rc.3"
```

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

| Feature | Enables |
|---|---|
| *(default)* | The embedded table, subscriptions and snapshots |
| `rvt2` | The RVT/2 wire codec |
| `client` | Rust clients and `rivet-cli` with RVT/1 and RVT/2 |
| `native-server` | Standalone `rivet-native` with RVT/2 only |
| `server` | `rivet-server` with RESP2/3, RVT/1, RVT/2, Lua, Pub/Sub and snapshots |
| `http` | The `rivet-http` REST adapter |
| `uring` | Linux `io_uring` worker wakeups |

## Typed binary tables

The 0.4 source tree exports `rivet_kv::kernel` with default features disabled. Use this API for binary keys and batches. The original cloneable `Rivet` API above accepts string keys. Each instance has its own entries and history.

```rust
use rivet_kv::{Bytes, kernel::{Item, Operation, Store, Value}};
use std::num::NonZeroUsize;

fn update(epoch: Bytes) -> Result<(), Box<dyn std::error::Error>> {
    let mut table = Store::new(NonZeroUsize::new(128).unwrap(), epoch.clone());
    let key = Bytes::from_static(b"user\0visits");
    let changes = [
        Item::new(key.clone(), Operation::Add(2)).at(0),
        Item::new(key.clone(), Operation::Get),
    ];
    let replies = table.execute(&epoch, &changes)?;
    assert_eq!(replies[1].value, Value::Bytes("2".into()));
    assert_eq!(table.get(&key).unwrap().revision, 1);
    assert_eq!(table.changes_since(0).unwrap().count(), 1);
    Ok(())
}
```

Supply a fresh, nonempty epoch of at most 128 bytes for every new history. The capacity limits the change ring. The live keyspace grows independently. `Store::get` borrows an entry, and typed GET outcomes share the value buffer. Use one owner per store or synchronize access externally. An empty request epoch skips the history check for unguarded items. Revision zero means the key must be absent. An item observes all preceding staged mutations. A conflict or arithmetic failure rejects the whole batch. A lagged cursor needs a fresh snapshot of the application data.

The [RVT/2 format](RVT2.md) specifies limits, operation results and errors. The optional `rvt2` feature adds the network codec and synchronous client. The `native-server` feature adds the standalone executable. Neither feature enables the command dispatcher.

## Concurrency and retention

Readers share a read lock. Writers take one write lock for the map update, the next revision and the ring slot, so each successful mutation produces exactly one ordered change. `create` returns the existing entry on conflict. `take` atomically removes and returns a value. A removal event carries `None`.

`subscribe()` starts at the current tail, and every subscriber has an independent cursor. `drain_into` appends a batch to the caller's reusable vector. Keys and binary values use shared ownership, so consumers can keep a batch after its ring slots have been reused. Publishers never wait for consumers. A cursor that falls behind receives `Lagged { missed, oldest_available }`, and `snapshot()` returns the current entries with a matching fresh cursor under one lock.

Ring capacity is counted in events. Each table provides one mutation order. Assign independent tables to individual workers to scale writes across cores, each with its own revision space. The embedded table lives in memory, which suits routing state, presence and local notifications. For persistence across restarts, run the [server](SERVER.md) with snapshots.

## Embedded C library

Build the shared and static libraries with `cargo build --release --locked -p rivet-c`. Include [rivet.h](bindings/c/rivet.h) and link against `rivet_c`. On MSVC the import library is `rivet_c.dll.lib` and the static library is `rivet_c.lib`.

The Windows x64 and Linux amd64 binary archives include the header, a static library under `lib/`, and a runnable C11 test. From an extracted Windows archive, use an x64 Visual Studio developer shell with the Windows SDK and the static multithreaded C runtime.

```bat
cl /nologo /std:c11 /MT /Ibindings/c tests/bindings/c_api.c /link lib/rivet_c.lib kernel32.lib ntdll.lib userenv.lib ws2_32.lib dbghelp.lib /OUT:c_api.exe
c_api.exe
```

On GNU/Linux amd64, use GCC and the development libraries for glibc and libgcc. Keep the native libraries in the reported linker order.

```sh
cc -std=c11 -Ibindings/c tests/bindings/c_api.c lib/librivet_c.a -lutil -lrt -lpthread -lm -ldl -lc -lgcc_eh -lgcc -lc -o c_api
./c_api
```

Use `rivet_open` with a positive ring capacity and release the handle with `rivet_close`. Keys are length-delimited UTF-8 and values are arbitrary bytes. A zero-length slice may carry a null pointer. `rivet_put` copies its arguments and returns the new revision, or zero for invalid input. Reads, takes and conditional removals return one on success, zero for an absent key or failed condition, and `RIVET_INVALID` for invalid arguments.

`rivet_snapshot` visits the current entries and returns a cursor at the matching revision. `rivet_subscribe` starts at the current tail. `rivet_drain` visits up to the requested number of changes and returns their count. The callback's `present` flag distinguishes a deletion from an empty value. On `RIVET_LAGGED` the output parameter receives the oldest retained change revision and callers can obtain a fresh snapshot. Release a cursor with `rivet_unsubscribe`.

The table supports concurrent calls. Serialize access to each cursor and keep handles alive until calls and callbacks using them have returned. A cursor retains its table. Callbacks run synchronously outside the table lock. Copy any slices needed after the callback returns.

## Linux worker notifications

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

## Embedded benchmark

```sh
cargo bench --locked --bench local
```

The benchmark uses 1,024 warmed keys, 64-byte values and 1,048,576 operations per case. It measures embedded reads and replacement writes followed by two cursor reads in batches of 64, all on one thread, so it shows the cost of the engine itself. Network benchmarks are in the [server guide](SERVER.md#benchmarks).
