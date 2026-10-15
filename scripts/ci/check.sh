#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repo_root"

cargo fmt --check
cargo clippy --locked --workspace --exclude moqcast-linux --all-targets -- -D warnings
cargo test --locked --workspace --exclude moqcast-linux
cargo check --locked --workspace --exclude moqcast-linux
cargo build --locked --release --bin moqcast-signaling-server --bin moqcast-relay-node

npm ci
npm run generate:protocol
git diff --exit-code -- schemas Cargo.lock
npm run build:web
npm run test --workspaces --if-present
