#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repo_root"

cargo fmt --check
cargo clippy --workspace --exclude moqcast-linux --all-targets -- -D warnings
cargo test --workspace --exclude moqcast-linux
cargo check --workspace --exclude moqcast-linux
cargo build --release --bin moqcast-signaling-server --bin moqcast-relay-node

npm ci
npm run generate:protocol
git diff --exit-code -- schemas Cargo.lock
npm run build:web
npm run test --workspaces --if-present
