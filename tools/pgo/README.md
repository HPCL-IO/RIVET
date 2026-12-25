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

The wrapper instruments and optimizes the `rivet_kv` library and the `rivet_server` executable. Dependencies use the standard static release flags. The trainer starts a private server on two ephemeral loopback ports, validates 172,800 operation results and requests a graceful shutdown so LLVM flushes its counters. RVT/2 uses alternating atomic PUT and GET batches on database 9, checking the epoch, request IDs, binary payloads and every revision. RESP2, RESP3 and RVT/1 each receive the same seeded mix of 15 commands across 2,357 possible key IDs, five value sizes and five pipeline depths. The trainer writes the exact command counts and raw profiles into a fresh `raw.*` directory. Keep throughput measurements separate from training.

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

## 0.4.0-rc.4 profile

Product `ec2017db` used Rust 1.96.1 on Linux x86-64 and the same four-protocol training workload. The trainer checked 172,800 operations and LLVM recorded 21,694 functions and 266,714 counter blocks. The [profile](profiles/ec2017db/training.profdata.xz) expands to `training.profdata` with SHA-256 `dded9197e59f725c11e66e5156c404c82dc9d1492910eb2816800b911e751fc8`. The resulting server has SHA-256 `c0874b6458dcda6eb344bc4449a222540d83c38552012adad517259bd755b256`. The [operation counts](profiles/ec2017db/training.json) cover RESP2, RESP3, RVT/1 and RVT/2.

## 0.4.0-rc.2 profile

Product `fcd86b83` used Rust 1.96.1 on Linux x86-64. The trainer checked 172,800 operations and LLVM recorded 20,887 functions and 244,772 counter blocks. The [profile](profiles/fcd86b83/training.profdata.xz) expands to `training.profdata` with SHA-256 `48625939d7d8f3c97c9d98a01754d9b5ce1aa5e93290a831e81ed242a16e0b0b`. Use the `use` stage above on the same source revision with this file. The [operation counts](profiles/fcd86b83/training.json) cover RESP2, RESP3, RVT/1 and RVT/2. The [runtime measurements](../../benches/RVT2.md) use independently generated requests.

## 0.4.0-rc.1 profile

Product `2fd7e595` uses Rust 1.96.1 and four protocols. The trainer validated 172,800 operations including 21,600 PUTs and 21,600 GETs in RVT/2 batches. The compiler reported 19,971 functions and 234,353 counter blocks. To use the measured profile, check out the product revision in a second directory, decompress the [compiler profile](profiles/2fd7e595/training.profdata.xz) into a fresh work directory as `training.profdata` and invoke the `use` stage there with the same build environment. The decompressed SHA-256 is `bd344b6d1bdf4ab89ddf7e88c2c21ec4df7292d80ea3fc869d101eea67f22671`. The matching [command counts](profiles/2fd7e595/training.json) describe training. [Runtime measurements](../../benches/RVT2.md) use a separate client and workload.

## Frozen RC4 profile

The Linux server at `9f918891` used the same Rust 1.96.1 training workload. The trainer checked 129,600 responses on three protocols. The merged profile contains 18,726 functions and 213,558 counter blocks. [Command counts](profiles/9f918891/training.json) · [Compiler profile](profiles/9f918891/training.profdata.xz)

```sh
work=$(mktemp -d)
xz -dc tools/pgo/profiles/9f918891/training.profdata.xz > "$work/training.profdata"
(cd "$work" && echo 'abd9ca8c4d3b3c7867d3e97a09660cdf0f303bf66ee072c84fab4f4fb16c5883  training.profdata' | sha256sum -c -)
```

Use this working directory in the container recipe below. Two profile-use builds on separate target overlays produced the identical server SHA-256 `05e7e573d0a1f917626800c13068445ff4534fa60e7d313de3f83bf4e2d08f70`. The release and the symbolized companion also matched in their executable code. [Instruction counts](../../benches/PROFILING.md#rc4-instruction-counts)

## Frozen RC3 profile

RC3 uses product revision `deee0a3e` and the same compiler and training corpus as RC2. The training run verified 129,600 responses over RESP2, RESP3 and RVT/1 and recorded 18,729 functions and 213,491 counter blocks. To reproduce the release binary, substitute this profile in the profile-use recipe below. [Command counts](profiles/deee0a3e/training.json) · [Compressed compiler profile](profiles/deee0a3e/training.profdata.xz)

```sh
work=$(mktemp -d)
xz -dc tools/pgo/profiles/deee0a3e/training.profdata.xz > "$work/training.profdata"
(cd "$work" && echo 'a7aa61792a6b87668f1c41d9ab20d368fe46c541540bacbe26d0e4e7e5be086f  training.profdata' | sha256sum -c -)
```

Two RC3 profile-use builds with the frozen profile produced server SHA-256 `bd5f8f18a7006bc0029dce3494394c5d169df9ac3d3475dcc004d4949d0cebb1`. Use the common container recipe below with the RC3 work directory.

## Frozen RC2 profile

The 0.3.0-rc.2 Linux server uses application source `2d200d0df980135115d359fa52bd1428d17e40a6` and the profile under [profiles/2d200d0](profiles/2d200d0/). The archive expands to 5,522,368 bytes. Its 18,442 function records cover 210,770 counter blocks. [training.json](profiles/2d200d0/training.json) records the command counts for each protocol.

```sh
work=$(mktemp -d)
xz -dc tools/pgo/profiles/2d200d0/training.profdata.xz > "$work/training.profdata"
(cd "$work" && echo '4b760c9e13781ac01e1a76b96fda6c987ba333cd78b240e9eccc65777512305f  training.profdata' | sha256sum -c -)
```

## Build from a frozen profile

Both releases used the official Rust 1.96.1 slim Debian trixie image on amd64. Select the work directory and source revision for one profile above. The following build maps the checkout, output, target and compiler wrapper to the release paths. Cargo uses a fresh target directory inside the disposable container. A warm dependency cache with matching flags can also be mounted at `/target`.

```sh
builder=docker.io/library/rust@sha256:d8f0d5c09580253ecdd6d6894ff112b2b760683ff2a74585e5189f2578728ce4
podman run --rm --platform linux/amd64 -v "$PWD:/src:ro" -v "$work:/work" \
    -e CARGO_BUILD_JOBS=3 -e RIVET_PGO_TARGET_MOUNT=/target \
    -e RUSTC_WORKSPACE_WRAPPER=/tmp/rivet-workspace-rustc \
    "$builder" sh -ec 'cp /src/tools/pgo/rustc.sh "$RUSTC_WORKSPACE_WRAPPER"
        chmod +x "$RUSTC_WORKSPACE_WRAPPER"
        sh /src/tools/pgo/build.sh use /work'
case $(sha256sum "$work/training.profdata" | cut -d' ' -f1) in
    a7aa61792a6b87668f1c41d9ab20d368fe46c541540bacbe26d0e4e7e5be086f) expected=bd5f8f18a7006bc0029dce3494394c5d169df9ac3d3475dcc004d4949d0cebb1 ;;
    4b760c9e13781ac01e1a76b96fda6c987ba333cd78b240e9eccc65777512305f) expected=8cf78ee1a9be8ea66930c1bf2a257a39c864c54b00008e4fb8467f71ee6dd03b ;;
    *) echo 'Unknown release profile' >&2; exit 1 ;;
esac
(cd "$work" && echo "$expected  rivet-server-use" | sha256sum -c -)
```

## Dedicated worker training experiment

The [additional trainer](traffic.py) exercises seven open connections on a single worker with a 300 µs poll budget. Batches vary between one and 71 commands. A deterministic sequence contains 101,475 changing binary writes and 143,525 reads, of which 35,201 miss. Each batch must match the expected RESP bytes. A final shuffled scan checks all 26,038 stored values. Training requests are separate from the timed benchmark.

Run the following after the regular generate and train steps for `deee0a3e`. Each output directory must be fresh. The ordinary RC3 release uses the original three-protocol training profile. Two separate experimental builds used the output of this workload alone and merged with the original profile.

```sh
merger="$(rustc --print sysroot)/lib/rustlib/$(rustc -vV | sed -n 's/^host: //p')/bin/llvm-profdata"
python3 tools/pgo/traffic.py "$work/rivet-server-generate" "$work/traffic"
mkdir "$work/single" "$work/combined"
"$merger" merge --failure-mode=any -output="$work/single/training.profdata" "$work"/traffic/raw/*.profraw
"$merger" merge --failure-mode=any -output="$work/combined/training.profdata" "$work"/traffic/raw/*.profraw "$work/training.profdata"
```

Use a separate profile-use build for each output directory. To reproduce the exact experimental binaries, expand the corresponding archived profile to `training.profdata` inside a fresh work directory and run the common container build above. Replace the release checksum step with the corresponding digest from [the experiment record](profiles/deee0a3e/traffic.json). [Single-worker profile](profiles/deee0a3e/single.profdata.xz) · [Merged profile](profiles/deee0a3e/combined.profdata.xz)
