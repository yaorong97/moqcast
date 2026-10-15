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

# Let Cargo discover all workspace members and refresh their lock entries without
# upgrading dependencies that are already locked.
cargo update --workspace --manifest-path "$ROOT_DIR/Cargo.toml"
# Validate the release lockfile without downloading sources for other platforms.
cargo update --workspace --locked --offline --manifest-path "$ROOT_DIR/Cargo.toml"

if [ "$(workspace_version "$ROOT_DIR")" != "$NEW_VERSION" ]; then
  echo "failed to bump workspace version to $NEW_VERSION" >&2
  exit 1
fi

printf 'previous_version=%s\n' "$CURRENT_VERSION"
printf 'new_version=%s\n' "$NEW_VERSION"
