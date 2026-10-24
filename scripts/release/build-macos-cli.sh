#!/bin/sh
set -eu

# Native Apple Silicon builds only. Usage: [release|debug] [bin ...]
repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
if [ "$(uname -s)" != Darwin ] || [ "$(uname -m)" != arm64 ]; then
  echo "macOS CLI builds require a native Apple Silicon shell (Darwin arm64)." >&2
  exit 1
fi

profile=${PROFILE:-release}
case "${1:-}" in
  release|debug) profile=$1; shift ;;
esac
case "$profile" in
  release|debug) ;;
  *) echo "unsupported PROFILE: $profile" >&2; exit 1 ;;
esac

if ! command -v pkg-config >/dev/null 2>&1 ||
   ! pkg-config --atleast-version=1.22 gstreamer-1.0 ||
   ! pkg-config --exists gstreamer-app-1.0; then
  echo "GStreamer >= 1.22 development libraries are required." >&2
  echo "Install with: brew install pkg-config gstreamer" >&2
  echo "For the official SDK, set PKG_CONFIG_PATH to its pkgconfig directory." >&2
  exit 1
fi

for bin in "$@"; do
  shift
  case "$bin" in
    moqcast-publish|moqcast-watch) set -- "$@" --bin "$bin" ;;
    *) echo "unknown CLI binary: $bin" >&2; exit 1 ;;
  esac
done
if [ "$#" -eq 0 ]; then
  set -- --bins
fi
if [ "$profile" = release ]; then
  set -- --release "$@"
fi

cd "$repo_root"
cargo build --locked --target aarch64-apple-darwin -p moqcast-cli "$@"
printf 'artifacts=%s/target/aarch64-apple-darwin/%s\n' "$repo_root" "$profile"
