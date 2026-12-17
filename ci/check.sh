#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
cargo fmt --all --check

check_features() {
    cargo clippy --locked --all-targets "$@" -- -D warnings
    cargo test --locked "$@"
}

check_features --no-default-features
check_features --features fastack-conserve
check_features --features tokio
check_features --all-features
