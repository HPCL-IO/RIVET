# Profile-guided Linux server build

Run from the repository root on x86-64 GNU/Linux with the release Rust toolchain, a C linker with static glibc, Python 3, GNU coreutils and `flock`. Install the toolchain's profile merger with `rustup component add llvm-tools-preview`. The release candidate used Rust 1.96.1. Use the same compiler, linker, path mappings, features and source revision throughout.

```sh
work=$(mktemp -d)
tools/pgo/build.sh generate "$work"
tools/pgo/build.sh train "$work"
tools/pgo/build.sh use "$work"
file "$work/rivet-server-use"
sha256sum "$work/training.profdata" "$work/rivet-server-use"
```

The wrapper instruments and optimizes the `rivet_kv` library and the `rivet_server` executable. Dependencies use the standard static release flags. The trainer starts a private server on two ephemeral loopback ports, validates 129,600 replies and requests a graceful shutdown so LLVM flushes its counters. RESP2, RESP3 and RVT each receive the same seeded mix of 15 commands across 2,357 possible key IDs, five value sizes and five pipeline depths. The trainer writes the exact command counts and raw profiles into a fresh `raw.*` directory. Keep throughput measurements separate from training.

Archive `training.profdata` together with the source revision, toolchain identity and build flags to reproduce the profile-use binary. Running the trainer again repeats the request sequence. Asynchronous runtime counters can vary between runs. Use stable checkout, wrapper, Cargo and target mount paths for byte-for-byte builds. Static release path mappings are also documented in [RELEASING.md](../../RELEASING.md).

An optional `symbols` stage creates a copy for sampling or instruction profiling. Verify its code bytes against the shipping executable before using it for measurements.

```sh
tools/pgo/build.sh symbols "$work"
objcopy --dump-section ".text=$work/shipping.text" "$work/rivet-server-use" /dev/null
objcopy --dump-section ".text=$work/symbols.text" "$work/rivet-server-symbols" /dev/null
cmp "$work/shipping.text" "$work/symbols.text"
```

Set `RIVET_PGO_CACHE` to choose the parent directory for the Cargo targets. The default is `$work/target`. Generate, use and symbols have independent target directories. The last two include the merged profile digest so replacing a profile rebuilds the application. A locked symlink gives Cargo and rustc the same logical target path in every stage.

For container builds, set `RIVET_PGO_TARGET_MOUNT` to a fixed absolute path on a fresh disposable target volume for each stage. A private copy or overlay of the standard static build cache at that path reuses dependencies. `CARGO_NET_OFFLINE=true` works with a populated registry. `LLVM_PROFDATA` selects a matching merger installed outside rustup. A fixed `RUSTC_WORKSPACE_WRAPPER` path may point to a copy of the supplied `rustc.sh` in an isolated release builder.
