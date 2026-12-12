# Local release packaging

Build Windows and Linux from the same committed revision. Use the Rust version in the CI workflow, Python 3.12 or later and the native C and CMake toolchain required by the server dependencies. On Linux, install the static C and C++ runtime archives for the target. A Debian Rust build image includes these archives.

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
cargo rustc --locked --release --target x86_64-pc-windows-msvc -p rivet-c --lib --crate-type staticlib -- --print=native-static-libs
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
```

MSVC dependencies can also use DOS short names. The mappings include both forms. Use a new target directory when changing the remapping flags so all native objects are rebuilt. The two executables are under `$env:CARGO_TARGET_DIR/x86_64-pc-windows-msvc/release`, or under `target/x86_64-pc-windows-msvc/release` with the default target directory.

RC3 and RC4 pass `/Brepro` only to the final executable links. This stabilizes the PE timestamp and debug identifier. The server, CLI and C library matched byte for byte across two checkout and target directory pairs. [RC4 checksums](tests/results/release-9f918891.json) · [RC3 checksums](tests/results/release-deee0a3e.json)

## Linux amd64

Run on an x86-64 Linux builder. The example uses a checkout mounted at `/src`, a target volume at `/target` and the standard Rust build image's Cargo and rustup directories. Substitute the corresponding absolute paths when using another builder. Specifying the Cargo target keeps the build tools and procedural macros on their usual host runtime.

```sh
export CARGO_TARGET_DIR=/target
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS='-Ctarget-feature=+crt-static -Cstrip=symbols --remap-path-prefix=/usr/local/cargo=/cargo --remap-path-prefix=/usr/local/rustup=/rustup --remap-path-prefix=/target=/build --remap-path-prefix=/src=/src/rivet'
export CFLAGS='-ffile-prefix-map=/usr/local/cargo=/cargo -ffile-prefix-map=/target=/build -ffile-prefix-map=/src=/src/rivet'
export CXXFLAGS="$CFLAGS"
cargo build --locked --release --target x86_64-unknown-linux-gnu --features server,client,uring,uring-network --bins
cargo rustc --locked --release --target x86_64-unknown-linux-gnu -p rivet-c --lib --crate-type staticlib -- --print=native-static-libs
```

Use the two executables and `librivet_c.a` under `${CARGO_TARGET_DIR:-target}/x86_64-unknown-linux-gnu/release`. The Windows target directory must contain both executables and `rivet_c.lib`.

The RC2, RC3 and RC4 Linux archives and OCI images use a profile-guided server. Build it with the same features and toolchain, then stage its `rivet-server-use` as `rivet-server` beside the regular Linux CLI and C archive. Compare the staged executable's SHA-256 with the recorded benchmark binary before packaging. Windows uses the regular MSVC release build. A separate Windows profile-feedback trial showed mixed latency and throughput in repeated deep-pipeline reads. [Linux build and frozen training profile](tools/pgo/README.md) · [Windows release measurements](SERVER.md#benchmarks)

## Assemble and run

Make both binary directories available on the packaging host. From the same Git revision run these commands, substituting the local paths.

```sh
python tools/release.py --windows /path/to/windows/release --linux /path/to/linux/release --out /path/to/package
python tests/verify_release.py --out /path/to/package --podman podman
```

The source ZIP takes every file from the committed Git tree. Both binary distributions include the deployment directories, gateways, high-availability tools, language clients, embedded C header and static library, migration helpers and operator scripts. The benchmark guides, drivers, raw measurements and compatibility reports accompany the binaries. Linux retains the Git executable bit on shipped scripts. `SOURCE-REVISION` records the Git commit. The OCI image carries the same revision label. The version comes from the root Cargo package.

For the measured RC5 distribution, add `--measurements release-8ebdd540.json` to the verifier. It checks all six native files against the report in the verified source ZIP. The packaging command accepts an existing identical distribution and refuses to replace differing files.

The packager checks the executable formats, static runtime requirements and archive contents. It rejects the packaging user's home path in UTF-8 and UTF-16 executable data. For a build performed elsewhere, pass `--exclude-build-path PATH` for each additional private checkout, dependency or target directory. It stages its files before placing them in the output directory and writes the SHA-256 manifest last. Use a separate output directory for each release revision. Archive timestamps are fixed, so repeated packaging with the same inputs and compression tools produces the same checksums.

The verifier compares source files against the Git object IDs and runs the packaged server and CLI on a matching x64 Windows or Linux host. Add `--cc cl` in an x64 MSVC developer environment or `--cc cc` on GNU/Linux to compile and run the C API test against the static library extracted from that platform's archive. The Podman option loads the verified image content under a disposable local tag and exercises PING, SET and GET with its read-only, unprivileged scratch filesystem. It removes that container and tag on exit. All steps operate locally.
