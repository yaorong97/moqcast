#!/bin/sh
set -eu

cargo fmt --check
cargo test --workspace --exclude moqcast-linux
cargo check --workspace --exclude moqcast-linux
cargo build --release --bin moqcast-signaling-server --bin moqcast-relay-node

cd apps/web-demo
npm ci
npm run build

cd ../admin-console
npm ci
npm run build
