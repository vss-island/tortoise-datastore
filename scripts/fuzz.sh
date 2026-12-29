#!/bin/sh
# Fuzzes each target for some seconds, all at once. See docs/testing.md.
#
#   scripts/fuzz.sh [seconds]
#
# What it finds is in fuzz/artifacts. Needs `cargo install cargo-fuzz`.
set -eu
cd "$(dirname "$0")/.."
seconds=${1:-60}
# The fuzzer needs options of the compiler that are not stable, and this allows them.
export RUSTC_BOOTSTRAP=1
# The targets make many small files, and nothing depends on a real disk.
if [ -d /dev/shm ]; then
    TMPDIR=$(mktemp -d /dev/shm/tortoise-fuzz.XXXXXX)
    export TMPDIR
    trap 'rm -rf "$TMPDIR"' EXIT
fi

cargo fuzz build
# On a line of its own, so that this stops if it fails.
targets=$(cargo fuzz list)
jobs=
for target in $targets; do
    mkdir -p "fuzz/corpus/$target"
    cargo fuzz run "$target" "fuzz/corpus/$target" "tests/fuzz/$target" -- \
        -max_total_time="$seconds" -max_len=60000 -timeout=20 -rss_limit_mb=2048 \
        -malloc_limit_mb=256 -print_final_stats=1 >"fuzz/corpus/$target.log" 2>&1 &
    jobs="$jobs $target:$!"
done
failed=0
for job in $jobs; do
    target=${job%:*}
    if wait "${job#*:}"; then
        echo "$target: nothing found, $(grep number_of_executed_units "fuzz/corpus/$target.log")"
    else
        echo "$target: FAILED"
        tail -n 60 "fuzz/corpus/$target.log"
        failed=1
    fi
done
exit $failed
