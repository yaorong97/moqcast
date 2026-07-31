#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/linux-target.sh"
VERSION=${1:-$(git -C "$ROOT_DIR" rev-parse --short HEAD)}
TARGET=${LINUX_TARGET:-$(resolve_linux_target)}
RUST_TARGET=$(linux_target_rust_triple "$TARGET")
DEB_ARCH=$(linux_target_deb_arch "$TARGET")
ARTIFACTS_DIR=${ARTIFACTS_DIR:-"$ROOT_DIR/artifacts"}
RELEASE_ROOT="$ARTIFACTS_DIR/release"
STAGE_DIR="$RELEASE_ROOT/moqcast-server-$VERSION-$DEB_ARCH"
TARBALL="$RELEASE_ROOT/moqcast-server-$VERSION-$DEB_ARCH.tar.gz"
BINARY_DIR="$ROOT_DIR/target/$RUST_TARGET/release"

mkdir -p "$RELEASE_ROOT"
rm -rf "$STAGE_DIR"
mkdir -p "$STAGE_DIR/bin" "$STAGE_DIR/web" "$STAGE_DIR/packaging" "$STAGE_DIR/scripts"

cd "$ROOT_DIR"

cargo build --release --target "$RUST_TARGET" --bin moqcast-signaling-server --bin moqcast-relay-node

cd "$ROOT_DIR/apps/web-demo"
npm ci
npm run build

cd "$ROOT_DIR"
cp "$BINARY_DIR/moqcast-signaling-server" "$STAGE_DIR/bin/"
cp "$BINARY_DIR/moqcast-relay-node" "$STAGE_DIR/bin/"
cp -R apps/web-demo/dist/. "$STAGE_DIR/web/"
cp -R packaging/systemd "$STAGE_DIR/packaging/"
cp -R packaging/env "$STAGE_DIR/packaging/"
cp -R packaging/caddy "$STAGE_DIR/packaging/"
cp scripts/release/render-web-env.sh "$STAGE_DIR/scripts/"
cp scripts/release/install-from-tar.sh "$STAGE_DIR/scripts/"
printf '%s\n' "$VERSION" > "$STAGE_DIR/VERSION"

export LC_ALL=C
tar -C "$RELEASE_ROOT" -czf "$TARBALL" "moqcast-server-$VERSION-$DEB_ARCH"
printf '%s\n' "$TARBALL"
