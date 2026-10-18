#!/bin/sh
set -eu

# Build and package the CLI for Debian/Ubuntu.
# Usage: sh scripts/release/package-linux-cli-deb.sh [version]

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/linux-target.sh"
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/version.sh"

VERSION=${1:-$(workspace_version "$ROOT_DIR")}
WORKSPACE_VERSION=$(workspace_version "$ROOT_DIR")
if [ "$VERSION" != "$WORKSPACE_VERSION" ]; then
  echo "package version $VERSION must match workspace version $WORKSPACE_VERSION" >&2
  exit 1
fi
DEBIAN_VERSION=$(debian_version "$VERSION")
ARTIFACTS_DIR=${ARTIFACTS_DIR:-"$ROOT_DIR/artifacts"}
STAGING_ROOT="$ARTIFACTS_DIR/packages/linux-client/staging"
OUTPUT_ROOT="$ARTIFACTS_DIR/packages/linux-client/out"
CONFIG_ROOT="$ARTIFACTS_DIR/packages/linux-client/config"
# Release packages default to Ubuntu amd64. LINUX_TARGET remains available for
# local use, but CI only builds and publishes the default target.
TARGET=${LINUX_TARGET:-linux-x64}
RUST_TARGET=$(linux_target_rust_triple "$TARGET")
ARCH=${DEB_ARCH:-$(linux_target_deb_arch "$TARGET")}
BINARY_DIR="$ROOT_DIR/target/$RUST_TARGET/release"

if ! command -v nfpm >/dev/null 2>&1; then
  echo "nfpm is required to create a Debian package" >&2
  exit 1
fi

mkdir -p "$STAGING_ROOT/usr/bin" "$STAGING_ROOT/etc/moqcast/linux" "$OUTPUT_ROOT" "$CONFIG_ROOT"
rm -rf "$STAGING_ROOT/usr"
mkdir -p "$STAGING_ROOT/usr/bin"

cd "$ROOT_DIR"
cargo build --locked --release --target "$RUST_TARGET" -p moqcast-cli \
  --bin moqcast-watch --bin moqcast-publish

cp "$BINARY_DIR/moqcast-watch" "$STAGING_ROOT/usr/bin/"
cp "$BINARY_DIR/moqcast-publish" "$STAGING_ROOT/usr/bin/"
cp apps/cli/config/watch.toml "$STAGING_ROOT/etc/moqcast/linux/watch.toml.example"
cp apps/cli/config/publish.toml "$STAGING_ROOT/etc/moqcast/linux/publish.toml.example"

sed \
  -e "s|__ARCH__|$ARCH|g" \
  -e "s|__VERSION__|$DEBIAN_VERSION|g" \
  -e "s|__STAGING__|$STAGING_ROOT|g" \
  scripts/release/packaging/linux-cli-deb.nfpm.yaml.tpl > "$CONFIG_ROOT/linux-cli-deb.yaml"

nfpm package --packager deb --config "$CONFIG_ROOT/linux-cli-deb.yaml" \
  --target "$OUTPUT_ROOT/moqcast-linux-client_${DEBIAN_VERSION}_${ARCH}.deb"

printf 'cargo_version=%s\n' "$VERSION"
printf 'debian_version=%s\n' "$DEBIAN_VERSION"
printf '%s\n' "$OUTPUT_ROOT"
