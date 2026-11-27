#!/usr/bin/env bash
# @describe Development tasks for cgamesplay-capnweb

set -eu

# @cmd Install the JS dependencies
setup() {
    (cd dev && npm ci)
}

# @cmd Run all tests
test() {
    cargo test --workspace
    node --test 'dev/interop/*.test.mjs'
}

# @cmd Format, lint, and test the whole repo
check() {
    cargo fmt --all
    cargo clippy --workspace --all-targets -- -D warnings
    RUSTDOCFLAGS=-Dwarnings cargo doc --workspace --no-deps
    test
}

# @cmd Benchmark against the JS implementation under emulated network conditions
# @meta require-tools node,sudo,tc
# @option --filter Only run scenarios whose name contains this text
# @option --runs=3 Runs per cell; the table shows the median
# @option --warmup=1 Seconds to run before measuring
# @option --measure=5 Seconds to measure
bench() {
    cargo build --release -p cgamesplay-capnweb-bench
    node dev/bench/run.mjs target/release/cgamesplay-capnweb-bench \
        --filter "${argc_filter:-}" --runs "$argc_runs" --warmup "$argc_warmup" --measure "$argc_measure"
}

if ! command -v argc >/dev/null; then
    echo "This command requires argc. Install from https://github.com/sigoden/argc" >&2
    exit 100
fi
eval "$(argc --argc-eval "$0" "$@")"
