#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
VERSION=${1:-$(git -C "$ROOT_DIR" rev-parse --short HEAD)}
ARTIFACTS_DIR=${ARTIFACTS_DIR:-"$ROOT_DIR/artifacts"}
RELEASE_ROOT="$ARTIFACTS_DIR/release"
STAGE_DIR="$RELEASE_ROOT/moqcast-server-$VERSION"
TARBALL="$RELEASE_ROOT/moqcast-server-$VERSION.tar.gz"

mkdir -p "$RELEASE_ROOT"
rm -rf "$STAGE_DIR"
mkdir -p "$STAGE_DIR/bin" "$STAGE_DIR/web" "$STAGE_DIR/packaging" "$STAGE_DIR/scripts"

cd "$ROOT_DIR"

cargo build --release --bin moqcast-signaling-server --bin moqcast-relay-node

cd "$ROOT_DIR/apps/web-demo"
npm ci
npm run build

cd "$ROOT_DIR"
cp target/release/moqcast-signaling-server "$STAGE_DIR/bin/"
cp target/release/moqcast-relay-node "$STAGE_DIR/bin/"
cp -R apps/web-demo/dist/. "$STAGE_DIR/web/"
cp -R packaging/systemd "$STAGE_DIR/packaging/"
cp -R packaging/env "$STAGE_DIR/packaging/"
cp -R packaging/caddy "$STAGE_DIR/packaging/"
cp scripts/release/render-web-env.sh "$STAGE_DIR/scripts/"
cp scripts/release/install-from-tar.sh "$STAGE_DIR/scripts/"
printf '%s\n' "$VERSION" > "$STAGE_DIR/VERSION"

export LC_ALL=C
tar -C "$RELEASE_ROOT" -czf "$TARBALL" "moqcast-server-$VERSION"
printf '%s\n' "$TARBALL"
