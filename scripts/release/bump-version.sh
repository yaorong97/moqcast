#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/version.sh"

BUMP=${1:-patch}
CURRENT_VERSION=$(workspace_version "$ROOT_DIR")
NEW_VERSION=$(next_release_version "$CURRENT_VERSION" "$BUMP")

NEW_VERSION=$NEW_VERSION LC_ALL=C perl -0pi -e '
  my $version = $ENV{"NEW_VERSION"};
  my $count = s/(\[workspace\.package\]\s*(?:(?!\n\[).)*?\nversion\s*=\s*")[^"]+(")/$1$version$2/s;
  die "workspace.package.version not found in Cargo.toml\n" unless $count == 1;
' "$ROOT_DIR/Cargo.toml"

for package in \
  moqcast-android-ffi \
  moqcast-client \
  moqcast-core \
  moqcast-linux \
  moqcast-protocol-schema \
  moqcast-relay \
  moqcast-signaling \
  moqcast-transport
do
  PACKAGE=$package NEW_VERSION=$NEW_VERSION LC_ALL=C perl -0pi -e '
    my $version = $ENV{"NEW_VERSION"};
    my $package = $ENV{"PACKAGE"};
    my $count = s/(\[\[package\]\]\nname = "\Q$package\E"\nversion = ")[^"]+(")/$1$version$2/g;
    die "workspace package $package not found in Cargo.lock\n" unless $count == 1;
  ' "$ROOT_DIR/Cargo.lock"
done

if [ "$(workspace_version "$ROOT_DIR")" != "$NEW_VERSION" ]; then
  echo "failed to bump workspace version to $NEW_VERSION" >&2
  exit 1
fi

printf 'previous_version=%s\n' "$CURRENT_VERSION"
printf 'new_version=%s\n' "$NEW_VERSION"
