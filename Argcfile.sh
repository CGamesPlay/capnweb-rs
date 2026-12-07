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

# @cmd Bump every published package to the version the Unreleased changelog calls for, and print it
# @meta require-tools npm,cargo
release-prepare() (
    unreleased=$(awk '/^## /{in_section = ($0 == "## Unreleased"); next} in_section' CHANGELOG.md)
    if [[ -z ${unreleased//[[:space:]]/} ]]; then
        echo "CHANGELOG.md has no Unreleased entries" >&2
        exit 1
    fi
    unknown=$(grep '^#' <<<"$unreleased" | grep -vx -e '### Breaking' -e '### Added' -e '### Fixed' || true)
    if [[ -n $unknown ]]; then
        echo "CHANGELOG.md has an unknown Unreleased heading: $unknown" >&2
        exit 1
    fi
    old=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)
    IFS=. read -r major minor patch <<<"$old"
    # Cargo treats a change to the left-most non-zero component as breaking.
    if grep -qx '### Breaking' <<<"$unreleased"; then
        if ((major > 0)); then
            new=$((major + 1)).0.0
        else
            new=0.$((minor + 1)).0
        fi
    elif ((major > 0)) && grep -qx '### Added' <<<"$unreleased"; then
        new=$major.$((minor + 1)).0
    else
        new=$major.$minor.$((patch + 1))
    fi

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
    awk -v heading="## $new - $(date -u +%F)" \
        '$0 == "## Unreleased" {print; print ""; print heading; next} {print}' \
        CHANGELOG.md >CHANGELOG.md.new
    mv CHANGELOG.md.new CHANGELOG.md
    echo "$new"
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
