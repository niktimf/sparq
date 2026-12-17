#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features
cargo test --locked --no-default-features
cargo test --locked --features fastack-conserve
cargo test --locked --features tokio
cargo test --locked --all-features
