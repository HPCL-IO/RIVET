#!/bin/sh
set -eu

previous=
crate=
for arg in "$@"; do
    if [ "$previous" = --crate-name ]; then
        crate=$arg
        break
    fi
    previous=$arg
done

case "$crate" in
    rivet_kv|rivet_server)
        case "$RIVET_PGO_STAGE" in
            generate) set -- "$@" "-Cprofile-generate=$RIVET_PGO_RAW" ;;
            use|symbols)
                set -- "$@" "-Cprofile-use=$RIVET_PGO_DATA" -Cllvm-args=-pgo-warn-missing-function
                if [ "$crate" = rivet_server ] && [ "$RIVET_PGO_STAGE" = symbols ]; then
                    set -- "$@" -Cstrip=none
                fi
                ;;
            *) exit 2 ;;
        esac
        ;;
esac
exec "$@"
