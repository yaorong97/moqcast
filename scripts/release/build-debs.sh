#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/linux-target.sh"
VERSION=${1:-$(git -C "$ROOT_DIR" describe --tags --always)}
ARTIFACTS_DIR=${ARTIFACTS_DIR:-"$ROOT_DIR/artifacts"}
STAGING_ROOT="$ARTIFACTS_DIR/packages/staging"
OUTPUT_ROOT="$ARTIFACTS_DIR/packages/out"
TMP_CONFIG_DIR="$ARTIFACTS_DIR/packages/config"
TARGET=${LINUX_TARGET:-$(resolve_linux_target)}
RUST_TARGET=$(linux_target_rust_triple "$TARGET")
ARCH=${DEB_ARCH:-$(linux_target_deb_arch "$TARGET")}
BINARY_DIR="$ROOT_DIR/target/$RUST_TARGET/release"

if ! command -v nfpm >/dev/null 2>&1; then
  echo "nfpm is required. Install it first or run through scripts/release/gitee-go-build.sh deb" >&2
  exit 1
fi

mkdir -p "$STAGING_ROOT" "$OUTPUT_ROOT" "$TMP_CONFIG_DIR"
rm -rf "$STAGING_ROOT"/*

cd "$ROOT_DIR"

cargo build --release --target "$RUST_TARGET" --bin moqcast-signaling-server --bin moqcast-relay-node

cd "$ROOT_DIR/apps/web-demo"
npm ci
npm run build

cd "$ROOT_DIR"

mkdir -p "$STAGING_ROOT/signaling/usr/bin" "$STAGING_ROOT/signaling/lib/systemd/system" "$STAGING_ROOT/signaling/etc/moqcast"
cp "$BINARY_DIR/moqcast-signaling-server" "$STAGING_ROOT/signaling/usr/bin/"
cp packaging/systemd/moqcast-signaling.service "$STAGING_ROOT/signaling/lib/systemd/system/"
cp packaging/env/signaling.env.example "$STAGING_ROOT/signaling/etc/moqcast/"

mkdir -p "$STAGING_ROOT/relay/usr/bin" "$STAGING_ROOT/relay/lib/systemd/system" "$STAGING_ROOT/relay/etc/moqcast"
cp "$BINARY_DIR/moqcast-relay-node" "$STAGING_ROOT/relay/usr/bin/"
cp packaging/systemd/moqcast-relay.service "$STAGING_ROOT/relay/lib/systemd/system/"
cp packaging/env/relay.env.example "$STAGING_ROOT/relay/etc/moqcast/"

mkdir -p "$STAGING_ROOT/web/usr/share/moqcast/web" "$STAGING_ROOT/web/usr/lib/moqcast" "$STAGING_ROOT/web/etc/moqcast" "$STAGING_ROOT/web/etc/caddy/conf.d"
cp -R apps/web-demo/dist/. "$STAGING_ROOT/web/usr/share/moqcast/web/"
cp scripts/release/render-web-env.sh "$STAGING_ROOT/web/usr/lib/moqcast/"
cp packaging/env/web.env.example "$STAGING_ROOT/web/etc/moqcast/"
cp packaging/caddy/moqcast-deb.Caddyfile "$STAGING_ROOT/web/etc/caddy/conf.d/moqcast.Caddyfile.example"

render_config() {
  template=$1
  staging=$2
  output=$3
  sed \
    -e "s|__ARCH__|$ARCH|g" \
    -e "s|__VERSION__|$VERSION|g" \
    -e "s|__STAGING__|$staging|g" \
    "$template" > "$output"
}

render_config packaging/nfpm/signaling.yaml.tpl "$STAGING_ROOT/signaling" "$TMP_CONFIG_DIR/signaling.yaml"
render_config packaging/nfpm/relay.yaml.tpl "$STAGING_ROOT/relay" "$TMP_CONFIG_DIR/relay.yaml"
render_config packaging/nfpm/web.yaml.tpl "$STAGING_ROOT/web" "$TMP_CONFIG_DIR/web.yaml"

nfpm package --packager deb --config "$TMP_CONFIG_DIR/signaling.yaml" --target "$OUTPUT_ROOT/moqcast-signaling_${VERSION}_${ARCH}.deb"
nfpm package --packager deb --config "$TMP_CONFIG_DIR/relay.yaml" --target "$OUTPUT_ROOT/moqcast-relay_${VERSION}_${ARCH}.deb"
nfpm package --packager deb --config "$TMP_CONFIG_DIR/web.yaml" --target "$OUTPUT_ROOT/moqcast-web_${VERSION}_${ARCH}.deb"

printf '%s\n' "$OUTPUT_ROOT"
