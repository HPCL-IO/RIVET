# Local release packaging

Build Windows and Linux from the same committed revision. Use the Rust version in the CI workflow, Python 3.12 or later and the native C and CMake toolchain required by the server dependencies. On Linux, install the static C and C++ runtime archives for the target. A Debian Rust build image includes these archives.

## Windows x64

Run in an x64 Windows MSVC build environment.

```powershell
$env:CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_RUSTFLAGS = '-Ctarget-feature=+crt-static'
cargo build --locked --release --target x86_64-pc-windows-msvc --features server,client --bins
```

The two executables are under `$env:CARGO_TARGET_DIR/x86_64-pc-windows-msvc/release`, or under `target/x86_64-pc-windows-msvc/release` with the default target directory.

## Linux amd64

Run on an x86-64 Linux builder. Specifying the Cargo target keeps the build tools and procedural macros on their usual host runtime.

```sh
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS='-Ctarget-feature=+crt-static'
cargo build --locked --release --target x86_64-unknown-linux-gnu --features server,client,uring,uring-network --bins
```

Use the two executables under `${CARGO_TARGET_DIR:-target}/x86_64-unknown-linux-gnu/release`.

## Assemble and run

Make both binary directories available on the packaging host. From the same Git revision run these commands, substituting the local paths.

```sh
python tools/release.py --windows /path/to/windows/release --linux /path/to/linux/release --out /path/to/package
python tests/verify_release.py --out /path/to/package --podman podman
```

The source ZIP takes every file from the committed Git tree. Both binary distributions preserve the deployment directories and include the Python gateways, high-availability tools, client and operator scripts they use. `SOURCE-REVISION` records the Git commit. The OCI image carries the same revision label. The version comes from the root Cargo package.

The packager checks the executable formats, static runtime requirements and archive contents. It stages its files before placing them in the output directory and writes the SHA-256 manifest last. Use a separate output directory for each release revision. Archive timestamps are fixed, so repeated packaging with the same inputs and compression tools produces the same checksums.

The verifier compares source files against the Git object IDs and runs the packaged server and CLI on a matching x64 Windows or Linux host. The Podman option loads the verified image content under a disposable local tag and exercises PING, SET and GET with its read-only, unprivileged scratch filesystem. It removes that container and tag on exit. All steps operate locally.
