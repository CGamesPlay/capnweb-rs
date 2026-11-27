#!/usr/bin/env bash
# @describe Development tasks for cgamesplay-capnweb

set -eu

# @cmd Install the JS dependencies used by the interop harness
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

if ! command -v argc >/dev/null; then
    echo "This command requires argc. Install from https://github.com/sigoden/argc" >&2
    exit 100
fi
eval "$(argc --argc-eval "$0" "$@")"
