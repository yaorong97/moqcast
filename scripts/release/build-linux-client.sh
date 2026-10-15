#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/linux-target.sh"

TARGET=${LINUX_TARGET:-$(resolve_linux_target)}
RUST_TARGET=$(linux_target_rust_triple "$TARGET")
PROFILE=${PROFILE:-release}

case "$PROFILE" in
  release|debug)
    ;;
  *)
    echo "unsupported PROFILE: $PROFILE" >&2
    exit 1
    ;;
esac

CARGO_PROFILE_FLAG=
if [ "$PROFILE" = "release" ]; then
  CARGO_PROFILE_FLAG=--release
fi

cd "$ROOT_DIR"

if [ "$#" -eq 0 ]; then
  cargo build --locked $CARGO_PROFILE_FLAG --target "$RUST_TARGET" -p moqcast-linux
else
  for bin in "$@"; do
    cargo build --locked $CARGO_PROFILE_FLAG --target "$RUST_TARGET" -p moqcast-linux --bin "$bin"
  done
fi

printf 'linux_target=%s\n' "$TARGET"
printf 'rust_target=%s\n' "$RUST_TARGET"
printf 'artifacts=%s/%s\n' "$ROOT_DIR" "$(linux_target_artifact_dir "$TARGET" "$PROFILE")"
