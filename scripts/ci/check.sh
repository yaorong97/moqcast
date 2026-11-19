#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repo_root"

sh tests/runners/test-infra.sh

cargo fmt --check
cargo clippy --locked --workspace --exclude moqcast-cli --all-targets --all-features -- \
    -D warnings --force-warn clippy::unwrap_used --force-warn clippy::expect_used
cargo test --locked --workspace --exclude moqcast-cli --all-features
cargo check --locked --workspace --exclude moqcast-cli
cargo build --locked --release --bin moqcast-signaling-server --bin moqcast-relay-node

npm ci
npm run generate:protocol
git diff --exit-code -- schemas Cargo.lock
npm run lint
npm run format:check
npm run build:web
npm run test --workspaces --if-present
