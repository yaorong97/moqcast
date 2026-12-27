#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repo_root"

check_rust() {
  cargo fmt --check
  cargo clippy --locked --workspace --exclude moqcast-cli --all-targets --all-features -- -D warnings
  cargo test --locked --workspace --exclude moqcast-cli --all-features
  cargo check --locked --workspace --exclude moqcast-cli
}

check_web() {
  npm ci
  npm run generate:protocol
  git diff --exit-code -- schemas Cargo.lock
  npm run lint
  npm run format:check
  if [ "$1" = all ]; then
    npm run build:web
  else
    npm run build --workspace @moqcast/web-sdk
  fi
  npm run test --workspaces --if-present
}

# CI builds the release binaries and frontend bundles in the images job.
case "${1:-all}" in
  rust) check_rust ;;
  web) check_web web ;;
  all)
    sh tests/runners/test-infra.sh
    check_rust
    cargo build --locked --release --bin moqcast-signaling-server --bin moqcast-relay-node
    check_web all
    ;;
  *) echo "Usage: $0 [all|rust|web]" >&2; exit 2 ;;
esac
