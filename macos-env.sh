#!/bin/sh
# Official GStreamer SDK only: source ./macos-env.sh
# For a custom installation, export GSTREAMER_ROOT before sourcing.

moqcast_setup_macos_env() {
  if [ "$(uname -s)" != Darwin ] || [ "$(uname -m)" != arm64 ]; then
    echo "macOS CLI environment requires a native Apple Silicon shell (Darwin arm64)." >&2
    return 1
  fi

  # Function arguments keep the temporary SDK path out of the caller's shell.
  set -- "${GSTREAMER_ROOT:-/Library/Frameworks/GStreamer.framework/Versions/1.0}"
  if [ ! -f "$1/lib/pkgconfig/gstreamer-1.0.pc" ] ||
     [ ! -f "$1/lib/pkgconfig/gstreamer-app-1.0.pc" ]; then
    echo "GStreamer development SDK not found at: $1" >&2
    echo "Install GStreamer runtime and development packages, or set GSTREAMER_ROOT." >&2
    return 1
  fi

  export GSTREAMER_ROOT="$1"
  case ":${PATH:-}:" in
    *:"$1/bin":*) ;;
    *) export PATH="$1/bin${PATH:+:$PATH}" ;;
  esac
  case ":${PKG_CONFIG_PATH:-}:" in
    *:"$1/lib/pkgconfig":*) ;;
    *) export PKG_CONFIG_PATH="$1/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}" ;;
  esac
}

if moqcast_setup_macos_env; then
  unset -f moqcast_setup_macos_env
else
  unset -f moqcast_setup_macos_env
  return 1
fi
