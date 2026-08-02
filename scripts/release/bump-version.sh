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

NEW_VERSION=$NEW_VERSION LC_ALL=C perl -0pi -e '
  my $version = $ENV{"NEW_VERSION"};
  my %workspace = map { $_ => 1 } qw(
    moqcast-client
    moqcast-core
    moqcast-linux
    moqcast-relay
    moqcast-signaling
    moqcast-transport
  );
  s/(\[\[package\]\]\nname = "([^"]+)"\nversion = ")[^"]+(")/
    $workspace{$2} ? "$1$version$3" : $&
  /gex;
' "$ROOT_DIR/Cargo.lock"

if [ "$(workspace_version "$ROOT_DIR")" != "$NEW_VERSION" ]; then
  echo "failed to bump workspace version to $NEW_VERSION" >&2
  exit 1
fi

printf 'previous_version=%s\n' "$CURRENT_VERSION"
printf 'new_version=%s\n' "$NEW_VERSION"
