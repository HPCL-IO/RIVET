# Local release packaging

Build Windows and Linux from the same committed revision. For 0.4.0-rc.4 the binary revision is `ec2017db` and the verification report is `release-ec2017db.json`. Package from the subsequent distribution commit containing the reports. Both recorded builds used Rust 1.96.1. Use Python 3.12 or later and the native C and CMake toolchain required by the server dependencies. On Linux, install the static C and C++ runtime archives for the target. A Debian Rust build image includes these archives.

## Windows x64

Run from the repository root in PowerShell 7 with the x64 MSVC toolchain. The following flags map the Rust and native dependency build paths to stable names and omit the linker host directory from PE debug records.

```powershell
$source = (Get-Location).Path
$cargo = [IO.Path]::GetFullPath(($env:CARGO_HOME ?? (Join-Path $env:USERPROFILE '.cargo')))
$rustup = [IO.Path]::GetFullPath(($env:RUSTUP_HOME ?? (Join-Path $env:USERPROFILE '.rustup')))
$target = [IO.Path]::GetFullPath(($env:CARGO_TARGET_DIR ?? (Join-Path $source 'target')))
New-Item -ItemType Directory -Force -Path $target | Out-Null
$paths = [ordered]@{ $source='/src/rivet'; $cargo='/cargo'; $rustup='/rustup'; $target='/build' }
$filesystem = New-Object -ComObject Scripting.FileSystemObject
$mappings = foreach ($entry in $paths.GetEnumerator()) {
    "$($entry.Key)=$($entry.Value)"
    if (Test-Path -LiteralPath $entry.Key) {
        $short = $filesystem.GetFolder($entry.Key).ShortPath
        if ($short -ne $entry.Key) { "$short=$($entry.Value)" }
    }
}
$flags = @('-Ctarget-feature=+crt-static', '-Cstrip=symbols', '-Clink-arg=/PDBALTPATH:%_PDB%')
$env:CARGO_ENCODED_RUSTFLAGS = ($flags + @($mappings | ForEach-Object { "--remap-path-prefix=$_" })) -join [char]31
$env:_CL_ = '/experimental:deterministic ' + (($mappings | ForEach-Object { '"/pathmap:' + $_ + '"' }) -join ' ')
$env:CFLAGS_x86_64_pc_windows_msvc = '/experimental:deterministic'
$env:CXXFLAGS_x86_64_pc_windows_msvc = '/experimental:deterministic'
cargo rustc --locked --release --target x86_64-pc-windows-msvc --features server,client --bin rivet-server -- -Clink-arg=/Brepro
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
cargo rustc --locked --release --target x86_64-pc-windows-msvc --features server,client --bin rivet-cli -- -Clink-arg=/Brepro
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
cargo rustc --locked --release --target x86_64-pc-windows-msvc --no-default-features --features native-server --bin rivet-native -- -Clink-arg=/Brepro
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
cargo rustc --locked --release --target x86_64-pc-windows-msvc -p rivet-c --lib --crate-type staticlib -- --print=native-static-libs
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
$companions = [ordered]@{ 'rivet-quorum'='rivet-ha'; 'rivet-shards'='rivet-ha'; 'rivet-regions'='rivet-ha'
    'rivet-gateway'='rivet-gateway'; 'rivet-memcached'='rivet-memcached'; 'rivet-migrate'='rivet-migrate'
    'rivet-backup'='rivet-backup'; 'rivet-cdc'='rivet-cdc' }
foreach ($entry in $companions.GetEnumerator()) {
    cargo rustc --locked --release --target x86_64-pc-windows-msvc -p $entry.Value --bin $entry.Key -- -Clink-arg=/Brepro
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
```

MSVC dependencies can also use DOS short names. The mappings include both forms. Use a new target directory when changing the remapping flags so all native objects are rebuilt. The three server executables, the eight companion programs and `rivet_c.lib` are under `$env:CARGO_TARGET_DIR/x86_64-pc-windows-msvc/release`, or under `target/x86_64-pc-windows-msvc/release` with the default target directory.

RC3 and RC4 pass `/Brepro` only to the final executable links. This stabilizes the PE timestamp and debug identifier. The server, CLI and C library matched byte for byte across two checkout and target directory pairs. [RC4 checksums](tests/results/release-9f918891.json) · [RC3 checksums](tests/results/release-deee0a3e.json)

## Linux amd64

Run on an x86-64 Linux builder. The example uses a checkout mounted at `/src`, a target volume at `/target` and the standard Rust build image's Cargo and rustup directories. Substitute the corresponding absolute paths when using another builder. Specifying the Cargo target keeps the build tools and procedural macros on their usual host runtime.

```sh
export CARGO_TARGET_DIR=/target
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS='-Ctarget-feature=+crt-static -Cstrip=symbols --remap-path-prefix=/usr/local/cargo=/cargo --remap-path-prefix=/usr/local/rustup=/rustup --remap-path-prefix=/target=/build --remap-path-prefix=/src=/src/rivet'
export CFLAGS='-ffile-prefix-map=/usr/local/cargo=/cargo -ffile-prefix-map=/target=/build -ffile-prefix-map=/src=/src/rivet'
export CXXFLAGS="$CFLAGS"
cargo build --locked --release --target x86_64-unknown-linux-gnu --features server,client,uring,uring-network --bin rivet-server --bin rivet-cli
cargo build --locked --release --target x86_64-unknown-linux-gnu --no-default-features --features native-server --bin rivet-native
cargo rustc --locked --release --target x86_64-unknown-linux-gnu -p rivet-c --lib --crate-type staticlib -- --print=native-static-libs
cargo build --locked --release --target x86_64-unknown-linux-gnu -p rivet-ha -p rivet-gateway -p rivet-memcached -p rivet-migrate -p rivet-backup -p rivet-cdc -p rivet-upgrade -p rivet-operator
```

Use `rivet-server`, `rivet-native`, `rivet-cli`, the ten companion programs and `librivet_c.a` under `${CARGO_TARGET_DIR:-target}/x86_64-unknown-linux-gnu/release`. Build `rivet-native` separately with the `native-server` feature to produce the dedicated RVT/2 executable.

The 0.4.0-rc.4 Linux archive and OCI image use a profile-guided server with the optional jemalloc feature. Run the generate, train and use steps in the PGO guide with the release toolchain, then stage its `rivet-server-use` as `rivet-server` beside the regular Linux CLI, companion programs and C archive. Compare the staged executable's SHA-256 with the verification report before packaging. Windows uses the regular MSVC release build. A separate Windows profile-feedback trial showed mixed latency and throughput in repeated deep-pipeline reads. [Linux build and frozen training profile](tools/pgo/README.md) · [Windows release measurements](SERVER.md#benchmarks)

## Assemble and run

Make both binary directories available on the packaging host. For 0.4.0-rc.4, set `MEASUREMENTS` to the filename of the release verification report committed under `tests/results/`. From the distribution revision run these commands, substituting the local paths.

```sh
VERSION=0.4.0-rc.4
MEASUREMENTS=release-ec2017db.json
PACKAGE="output/rivet-$VERSION"
python tools/release.py --windows /path/to/windows/release --linux /path/to/linux/release --out "$PACKAGE"
python tests/verify_release.py --out "$PACKAGE" --measurements "${MEASUREMENTS:?set the report filename}" --cc cc --podman podman
```

The source ZIP takes every file from the committed Git tree. Both binary distributions include the companion programs (quorum, network shards, regional replication, HTTP and gRPC gateway, memcached gateway, migration, backup and change data capture), the deployment manifests, language clients, and the embedded C header and static library. The Linux archive and OCI image also contain the live upgrade supervisor and the Kubernetes operator. The benchmark guides, drivers, raw measurements and compatibility reports accompany the binaries. Linux retains the Git executable bit on shipped scripts. `SOURCE-REVISION` records the Git commit. The OCI image carries the same revision label. The version comes from the root Cargo package.

The verifier compares each executable and static C library with its platform's `artifacts_sha256` map in the measurement report. For 0.4.0-rc.4 these maps cover the 26 artifacts of both platforms, including the companion programs. The verifier also starts every packaged companion of the host platform. Each binary archive also includes `BINARY-SHA256SUMS` with paths relative to its root. On Linux, extract the archive and run `sha256sum -c BINARY-SHA256SUMS`. The packaging command accepts an existing identical distribution and refuses to replace differing files.

The packager checks the executable formats, static runtime requirements and archive contents. It rejects the packaging user's home path in UTF-8 and UTF-16 executable data. For a build performed elsewhere, pass `--exclude-build-path PATH` for each additional private checkout, dependency or target directory. It stages its files before placing them in the output directory and writes the SHA-256 manifest last. Use a separate output directory for each release revision. Archive timestamps are fixed, so repeated packaging with the same inputs and compression tools produces the same checksums.

The verifier compares source files against the Git object IDs and runs the packaged servers and CLI on a matching x64 Windows or Linux host. It checks the full server using RVT/1, then performs `rivet-cli --rvt2 --addr HOST:PORT PUT example value` and `GET example` against each server over loopback. Run the same verifier with `--cc cl` in an x64 MSVC developer environment to link and run the packaged C API test against the Windows static library. On GNU/Linux use `--cc cc`.

The OCI image starts `/usr/bin/rivet-server` by default. Select `--entrypoint /usr/bin/rivet-native` to run the dedicated server. The Podman verification loads the verified image under a disposable local tag and exercises both entrypoints with the packaged CLI on the loopback interface of separate containers. Each runs under UID 65532 with a read-only root filesystem. The verifier removes the test containers and tag on exit.
