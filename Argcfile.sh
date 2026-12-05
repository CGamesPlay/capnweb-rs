#!/usr/bin/env bash
# @describe Development tasks for cgamesplay-capnweb

set -eu

# @cmd Install the JS dependencies
setup() {
    (cd dev && npm ci)
    (cd codegen && npm ci)
}

# @cmd Run all tests
test() {
    node codegen/src/bin.ts --check dev/codegen-fixture/codegen.json
    cargo test --workspace
    node --test 'dev/interop/*.test.mjs' codegen/test/*.test.ts
}

# @cmd Regenerate the checked-in bindings of codegen-fixture
codegen() {
    node codegen/src/bin.ts dev/codegen-fixture/codegen.json
}

# @cmd Pack the codegen package, install it, and check the fixture with it
codegen-smoke() (
    dir=$(mktemp -d)
    # shellcheck disable=SC2064
    trap "rm -rf '$dir'" EXIT
    # Built explicitly, since prepack does not run where npm ignores scripts.
    (cd codegen && npm run --silent build && npm pack --silent --pack-destination "$dir" >/dev/null)
    (cd "$dir" && npm init -y >/dev/null && npm install --silent ./*.tgz)
    "$dir/node_modules/.bin/capnweb-codegen-rs" --check dev/codegen-fixture/codegen.json
)

# @cmd Lint and test the whole repo without modifying it
ci() {
    cargo fmt --all --check
    # The adapter crates share no private dependency, so each keeps a copy.
    cmp tungstenite/src/keepalive.rs axum/src/keepalive.rs
    cargo clippy --workspace --all-targets -- -D warnings
    RUSTDOCFLAGS=-Dwarnings cargo doc --workspace --no-deps
    (cd codegen && npx tsc -p .)
    test
    codegen-smoke
}

# @cmd Format, lint, and test the whole repo
check() {
    cargo fmt --all
    ci
}

# @cmd Bump every published package to a version, commit, tag, and push
# @meta require-tools jj,npm,cargo,cargo-semver-checks
# @flag --dry-run Show the version bump and changelog, then undo them
# @arg version! The new version, e.g. 0.2.0; prereleases are not supported
release() (
    new=$argc_version
    if ! [[ $new =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        echo "not a MAJOR.MINOR.PATCH version: $new" >&2
        exit 1
    fi
    old=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)
    if [[ $new == "$old" || $(printf '%s\n' "$old" "$new" | sort -V | tail -1) != "$new" ]]; then
        echo "$new is not greater than the current version $old" >&2
        exit 1
    fi
    if [[ $(jj log -r @ --no-graph -T 'empty && description == ""') != true ]]; then
        echo "the working copy has changes or a description; commit or abandon them first" >&2
        exit 1
    fi

    start_op=$(jj op log -n1 --no-graph -T 'id')
    # Until the push, any exit (including --dry-run) undoes the release.
    # shellcheck disable=SC2064
    trap "jj op restore '$start_op'" EXIT
    jj new main
    sed -i \
        -e "s/^version = \"$old\"$/version = \"$new\"/" \
        -e "s/^\(cgamesplay-capnweb[a-z-]* = { path = \"[a-z]*\", version = \)\"$old\"/\1\"$new\"/" \
        Cargo.toml
    (cd codegen && npm version --no-git-tag-version "$new" >/dev/null)
    cargo update --workspace --quiet
    # workspace.package.version plus one workspace.dependencies entry per published crate
    if [[ $(grep -c "version = \"$new\"" Cargo.toml) != 5 ]]; then
        echo "Cargo.toml did not get the new version everywhere" >&2
        exit 1
    fi

    unreleased=$(awk '/^## /{in_section = ($0 == "## Unreleased"); next} in_section' CHANGELOG.md)
    if [[ -z ${unreleased//[[:space:]]/} ]]; then
        echo "CHANGELOG.md has no Unreleased entries" >&2
        exit 1
    fi
    IFS=. read -r old_major old_minor _ <<<"$old"
    IFS=. read -r new_major new_minor _ <<<"$new"
    # Cargo treats a change to the left-most non-zero component as breaking.
    if ((old_major > 0)); then
        breaking_bump=$((new_major > old_major))
    elif ((old_minor > 0)); then
        breaking_bump=$((new_major > 0 || new_minor > old_minor))
    else
        breaking_bump=1
    fi
    has_breaking=$(grep -qx '### Breaking' <<<"$unreleased" && echo 1 || echo 0)
    if ((has_breaking && !breaking_bump)); then
        echo "CHANGELOG.md lists breaking changes, but $old -> $new is not a breaking bump" >&2
        exit 1
    fi
    if ((breaking_bump && !has_breaking && old_major + old_minor > 0)); then
        echo "$old -> $new is a breaking bump, but CHANGELOG.md lists no breaking changes" >&2
        exit 1
    fi
    cargo semver-checks \
        -p cgamesplay-capnweb -p cgamesplay-capnweb-axum \
        -p cgamesplay-capnweb-reqwest -p cgamesplay-capnweb-tungstenite
    awk -v heading="## $new - $(date -u +%F)" \
        '$0 == "## Unreleased" {print; print ""; print heading; next} {print}' \
        CHANGELOG.md >CHANGELOG.md.new
    mv CHANGELOG.md.new CHANGELOG.md

    if [[ -n ${argc_dry_run:-} ]]; then
        jj diff --git
        exit 0
    fi

    check
    jj describe -m "Release v$new"
    jj bookmark set main -r @
    jj tag set "v$new" -r @
    jj git push --bookmark main --tag "v$new"
    trap - EXIT
)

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
