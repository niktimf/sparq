#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
cargo fmt --all --check
# Needs cargo-deny: cargo install --locked cargo-deny
cargo deny --locked check

# Include transitive normal dependencies, keeping test tooling out of the graph.
core_deps=$(cargo tree --locked -p sparq -p sparq-wire --all-features \
    --edges normal --prefix none --color never)
banned='tokio|async-std|smol|reqwest|hyper|axum|tonic|ureq|quinn|socket2|mio|rustls|assert2|rstest|proptest|criterion'
if printf '%s\n' "$core_deps" | grep -E "^($banned) v" >&2; then
    echo 'У sparq и sparq-wire появилась зависимость от сети, рантайма или тестового кода' >&2
    exit 1
fi

check_features() {
    CLIPPY_CONF_DIR="$PWD/ci/core" cargo clippy --workspace --locked --lib "$@" -- \
        -D warnings -D clippy::disallowed_methods -D clippy::disallowed_types
    cargo clippy --workspace --locked --all-targets "$@" -- -D warnings
    cargo test --workspace --locked "$@"
}

check_features --no-default-features
check_features --all-features
