#!/bin/sh
set -eu

# Usage:
#   sh scripts/release/build-linux-client.sh [x64|arm64] [release|debug] [bin ...]
#
# Command-line arguments override LINUX_TARGET and PROFILE.
# Defaults to x64 and release when neither is specified.
# With no bin arguments, both Linux client binaries are built.
# ARM64 uses the Buildroot SDK at SDK_ROOT (default: /opt/sdk).

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/linux-target.sh"

setup_arm64_sdk() {
  SDK_ROOT=${SDK_ROOT:-/opt/sdk}
  TOOL_PREFIX=aarch64-buildroot-linux-gnu
  if [ -x "$SDK_ROOT/host/bin/$TOOL_PREFIX-gcc" ]; then
    TOOLCHAIN_ROOT="$SDK_ROOT/host"
  else
    TOOLCHAIN_ROOT="$SDK_ROOT"
  fi
  if [ ! -d "$TOOLCHAIN_ROOT" ]; then
    echo "missing SDK directory: $TOOLCHAIN_ROOT" >&2
    exit 1
  fi
  TOOLCHAIN_ROOT=$(CDPATH= cd -- "$TOOLCHAIN_ROOT" && pwd)

  SYSROOT="$TOOLCHAIN_ROOT/$TOOL_PREFIX/sysroot"
  CC="$TOOLCHAIN_ROOT/bin/$TOOL_PREFIX-gcc"
  CXX="$TOOLCHAIN_ROOT/bin/$TOOL_PREFIX-g++"
  AR="$TOOLCHAIN_ROOT/bin/$TOOL_PREFIX-gcc-ar"
  RANLIB="$TOOLCHAIN_ROOT/bin/$TOOL_PREFIX-gcc-ranlib"
  PKG_CONFIG="$TOOLCHAIN_ROOT/bin/pkg-config"

  for tool in "$CC" "$CXX" "$AR" "$RANLIB" "$PKG_CONFIG"; do
    if [ ! -x "$tool" ]; then
      echo "missing ARM64 SDK tool: $tool" >&2
      exit 1
    fi
  done
  if [ ! -d "$SYSROOT" ]; then
    echo "missing ARM64 sysroot: $SYSROOT" >&2
    exit 1
  fi

  PKG_CONFIG_LIBDIR="$SYSROOT/usr/lib/pkgconfig:$SYSROOT/usr/share/pkgconfig"
  export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER="$CC"
  export CC_aarch64_unknown_linux_gnu="$CC"
  export CXX_aarch64_unknown_linux_gnu="$CXX"
  export AR_aarch64_unknown_linux_gnu="$AR"
  export RANLIB_aarch64_unknown_linux_gnu="$RANLIB"
  export PKG_CONFIG
  export PKG_CONFIG_ALLOW_CROSS=1
  export PKG_CONFIG_SYSROOT_DIR="$SYSROOT"
  export PKG_CONFIG_LIBDIR
  export PKG_CONFIG_PATH=
  export PKG_CONFIG_aarch64_unknown_linux_gnu="$PKG_CONFIG"
  export PKG_CONFIG_ALLOW_CROSS_aarch64_unknown_linux_gnu=1
  export PKG_CONFIG_SYSROOT_DIR_aarch64_unknown_linux_gnu="$SYSROOT"
  export PKG_CONFIG_LIBDIR_aarch64_unknown_linux_gnu="$PKG_CONFIG_LIBDIR"
  export PKG_CONFIG_PATH_aarch64_unknown_linux_gnu=

  "$PKG_CONFIG" --print-errors --exists gstreamer-1.0 gstreamer-app-1.0
}

TARGET_INPUT=${LINUX_TARGET:-linux-x64}
if [ "$#" -gt 0 ] &&
   TARGET_ARG=$(normalize_linux_target "$1" 2>/dev/null); then
  TARGET_INPUT=$TARGET_ARG
  shift
fi
TARGET=$(normalize_linux_target "$TARGET_INPUT")
RUST_TARGET=$(linux_target_rust_triple "$TARGET")
PROFILE=${PROFILE:-release}
case "${1:-}" in
  release|debug)
    PROFILE=$1
    shift
    ;;
esac

case "$PROFILE" in
  release|debug)
    ;;
  *)
    echo "unsupported PROFILE: $PROFILE" >&2
    exit 1
    ;;
esac

if [ "$TARGET" = "linux-arm64" ]; then
  setup_arm64_sdk
fi

# Replace each binary name with a separate --bin argument.
for bin in "$@"; do
  shift
  set -- "$@" --bin "$bin"
done
if [ "$#" -eq 0 ]; then
  set -- --bins
fi
if [ "$PROFILE" = "release" ]; then
  set -- --release "$@"
fi

cd "$ROOT_DIR"
cargo build --locked --target "$RUST_TARGET" -p moqcast-linux "$@"

printf 'target=%s\n' "$TARGET"
printf 'rust_target=%s\n' "$RUST_TARGET"
printf 'profile=%s\n' "$PROFILE"
if [ "$TARGET" = "linux-arm64" ]; then
  printf 'sysroot=%s\n' "$SYSROOT"
fi
printf 'artifacts=%s/%s\n' "$ROOT_DIR" "$(linux_target_artifact_dir "$TARGET" "$PROFILE")"
