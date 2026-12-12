# RIVET

RIVET is a versioned key-value store with a bounded change log. Embed the table in a Rust process, run the standalone RVT/2 server, or use the full server with Redis clients.

## Embed the table

The Cargo package is `rivet-store`. The library name in Rust is `rivet_kv`. The default build requires no network service.

```toml
[dependencies]
rivet-store = "=0.4.0-rc.3"
```

```rust
use rivet_kv::Rivet;
use std::num::NonZeroUsize;

let table = Rivet::new(NonZeroUsize::new(1024).unwrap());
let old = table.put("device/42", "session-a");
let current = table.put("device/42", "session-b");

// A delayed disconnect cannot remove the new session.
assert!(!table.remove_if_revision("device/42", old));
assert_eq!(table.get("device/42").unwrap().revision, current);
```

See the [library guide](https://github.com/HPCL-IO/RIVET/blob/main/LIBRARY.md) for subscriptions, snapshots and typed batches.

## Install a server

Use Rust with a native C/C++ toolchain and CMake. The [build guide](https://github.com/HPCL-IO/RIVET/blob/main/RELEASING.md) covers Linux and Windows.

For the [standalone RVT/2 server](https://github.com/HPCL-IO/RIVET/blob/main/NATIVE.md) with a single native listener, run

```sh
cargo install rivet-store --version 0.4.0-rc.3 --locked --features native-server --bin rivet-native
rivet-native
```

For the [full server](https://github.com/HPCL-IO/RIVET/blob/main/SERVER.md) with RESP2/3 and the native command-line client, run

```sh
cargo install rivet-store --version 0.4.0-rc.3 --locked --features server,client --bin rivet-server --bin rivet-cli
rivet-server
```

In another shell, use `rivet-cli --rvt2 PUT visits 41` and `redis-cli GET visits` to access the same value. See the [release notes](https://github.com/HPCL-IO/RIVET/blob/main/RELEASE_NOTES.md) for compatibility limits and opt-in settings.
