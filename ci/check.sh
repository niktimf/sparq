#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
cargo fmt --all --check
# Needs cargo-deny: cargo install --locked cargo-deny
cargo deny --locked check

core_deps=$(cargo tree --locked -p sparq-core -p sparq-wire --all-features \
    --edges normal --prefix none --color never)
if printf '%s\n' "$core_deps" | grep -q '^tokio v'; then
    echo 'sparq-core и sparq-wire должны собираться без Tokio' >&2
    exit 1
fi

check_features() {
    cargo clippy --workspace --locked --all-targets "$@" -- -D warnings
    cargo test --workspace --locked "$@"
}

check_features --no-default-features
check_features --features sparq/fastack-conserve
check_features --features sparq/tokio
check_features --all-features
