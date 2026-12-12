#!/bin/sh
set -eu

usage() {
    echo "Usage: $0 generate|train|use|symbols OUTPUT_DIRECTORY" >&2
    exit 2
}

[ "$#" = 2 ] || usage
stage=$1
case "$stage" in generate|train|use|symbols) ;; *) usage ;; esac
mkdir -p "$2"
output=$(cd "$2" && pwd -P)
scripts=$(cd "$(dirname "$0")" && pwd -P)
cd "$scripts/../.."
target=x86_64-unknown-linux-gnu
export RIVET_PGO_STAGE="$stage"
export RIVET_PGO_DATA="$output/training.profdata"
export RIVET_PGO_RAW="$output/raw"
exec 9>"$output/build.lock"
flock 9

if [ "$stage" = train ]; then
    [ -x "$output/rivet-server-generate" ] || { echo "Run the generate stage first." >&2; exit 1; }
    sysroot=$(rustc --print sysroot)
    host=$(rustc -vV | sed -n 's/^host: //p')
    profdata=${LLVM_PROFDATA:-$sysroot/lib/rustlib/$host/bin/llvm-profdata}
    [ -x "$profdata" ] || { echo "Install the llvm-tools rustup component for this toolchain." >&2; exit 1; }
    samples=$(mktemp -d "$output/raw.XXXXXXXX")
    python3 "$scripts/train.py" "$output/rivet-server-generate" "$samples" "$samples/commands.json"
    export LD_LIBRARY_PATH="$sysroot/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    "$profdata" merge --failure-mode=any -output="$samples/merged.profdata" "$samples"/*.profraw
    "$profdata" show "$samples/merged.profdata"
    cp "$samples/merged.profdata" "$samples/next.profdata"
    mv -f "$samples/next.profdata" "$RIVET_PGO_DATA"
    sha256sum "$RIVET_PGO_DATA"
    exit 0
fi

if [ "$stage" = generate ]; then
    mkdir -p "$RIVET_PGO_RAW"
else
    [ -s "$RIVET_PGO_DATA" ] || { echo "Run the train stage first." >&2; exit 1; }
fi
if [ -n "${RIVET_PGO_TARGET_MOUNT:-}" ]; then
    export CARGO_TARGET_DIR="$RIVET_PGO_TARGET_MOUNT"
else
    cache=${RIVET_PGO_CACHE:-$output/target}/$stage
    if [ "$stage" != generate ]; then
        digest=$(sha256sum "$RIVET_PGO_DATA" | cut -d' ' -f1)
        cache="$cache-$digest"
    fi
    mkdir -p "$cache"
    export CARGO_TARGET_DIR="$output/active-target"
    if [ -e "$CARGO_TARGET_DIR" ] && [ ! -L "$CARGO_TARGET_DIR" ]; then
        echo "$CARGO_TARGET_DIR already exists as a regular file or directory" >&2
        exit 1
    fi
    ln -sfnT "$(cd "$cache" && pwd -P)" "$CARGO_TARGET_DIR"
fi
export CARGO_INCREMENTAL=0
export RUSTC_WORKSPACE_WRAPPER="${RUSTC_WORKSPACE_WRAPPER:-$scripts/rustc.sh}"
cargo_home=${CARGO_HOME:-$HOME/.cargo}
rustup_home=${RUSTUP_HOME:-$HOME/.rustup}
export CARGO_ENCODED_RUSTFLAGS="$(printf '%s\037%s\037%s\037%s\037%s\037%s' \
    -Ctarget-feature=+crt-static -Cstrip=symbols "--remap-path-prefix=$cargo_home=/cargo" \
    "--remap-path-prefix=$rustup_home=/rustup" "--remap-path-prefix=$CARGO_TARGET_DIR=/build" \
    "--remap-path-prefix=$PWD=/src/rivet")"
set -- "-ffile-prefix-map=$cargo_home=/cargo" "-ffile-prefix-map=$CARGO_TARGET_DIR=/build" \
    "-ffile-prefix-map=$PWD=/src/rivet"
case "$cargo_home$CARGO_TARGET_DIR$PWD" in
    *[!a-zA-Z0-9./=_+:,-]*)
        CFLAGS=$(python3 -c 'import shlex, sys; print(shlex.join(sys.argv[1:]))' "$@")
        export CC_SHELL_ESCAPED_FLAGS=1
        ;;
    *) CFLAGS="$*" ;;
esac
export CFLAGS
export CXXFLAGS="$CFLAGS"
cargo build --locked --release --target "$target" --features server,client,uring,uring-network,jemalloc --bin rivet-server
cp "$CARGO_TARGET_DIR/$target/release/rivet-server" "$output/rivet-server-$stage"
sha256sum "$output/rivet-server-$stage"
