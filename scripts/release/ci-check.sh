#!/bin/sh
set -eu

cargo fmt --check
cargo test --workspace --exclude moqcast-linux-x86
cargo check --workspace --exclude moqcast-linux-x86
cargo build --release --bin moqcast-signaling-server --bin moqcast-relay-node

cd apps/web-demo
npm ci
npm run build
