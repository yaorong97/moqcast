#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
RUST_TOOLCHAIN=${RUST_TOOLCHAIN:-1.80.0}
NFPM_VERSION=${NFPM_VERSION:-v2.41.3}

ensure_packages() {
  if command -v apk >/dev/null 2>&1; then
    apk add --no-cache bash curl git nodejs npm build-base perl go
    return
  fi

  if command -v apt-get >/dev/null 2>&1; then
    apt-get update
    apt-get install -y --no-install-recommends bash curl git nodejs npm build-essential perl ca-certificates golang-go
    return
  fi

  echo "unsupported package manager for bootstrapping CI dependencies" >&2
  exit 1
}

ensure_rust() {
  if [ ! -x "$HOME/.cargo/bin/rustup" ]; then
    curl https://sh.rustup.rs -sSf | sh -s -- -y --profile minimal
  fi
  # shellcheck disable=SC1090
  . "$HOME/.cargo/env"
  rustup toolchain install "$RUST_TOOLCHAIN" --profile minimal
  rustup default "$RUST_TOOLCHAIN"
  rustup component add rustfmt clippy
}

ensure_nfpm() {
  if command -v nfpm >/dev/null 2>&1; then
    return
  fi
  if ! command -v go >/dev/null 2>&1; then
    echo "go is required to bootstrap nfpm in Gitee Go" >&2
    exit 1
  fi
  GO111MODULE=on go install "github.com/goreleaser/nfpm/v2/cmd/nfpm@${NFPM_VERSION}"
  export PATH="$(go env GOPATH)/bin:$PATH"
}

ensure_packages
ensure_rust

cd "$ROOT_DIR"

MODE=${1:-ci}
if [ "$#" -gt 0 ]; then
  shift
fi

case "$MODE" in
  ci)
    sh scripts/release/ci-check.sh
    ;;
  linux-client)
    sh scripts/release/build-linux-client.sh "$@"
    ;;
  bundle)
    sh scripts/release/build-server-bundle.sh "${1:-}"
    ;;
  deb)
    ensure_nfpm
    sh scripts/release/build-debs.sh "${1:-}"
    ;;
  *)
    echo "usage: $0 [ci|linux-client|bundle|deb] [args]" >&2
    exit 1
    ;;
esac
