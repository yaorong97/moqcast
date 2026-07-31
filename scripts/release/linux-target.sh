#!/bin/sh

normalize_linux_target() {
  case "${1:-}" in
    linux-x64|x64|amd64|x86_64|x86_64-unknown-linux-gnu)
      printf '%s\n' "linux-x64"
      ;;
    linux-arm64|arm64|aarch64|aarch64-unknown-linux-gnu)
      printf '%s\n' "linux-arm64"
      ;;
    *)
      echo "unsupported Linux target: ${1:-<empty>}" >&2
      return 1
      ;;
  esac
}

linux_target_from_host() {
  case "$(uname -m)" in
    x86_64)
      printf '%s\n' "linux-x64"
      ;;
    aarch64|arm64)
      printf '%s\n' "linux-arm64"
      ;;
    *)
      echo "unsupported host architecture: $(uname -m)" >&2
      return 1
      ;;
  esac
}

resolve_linux_target() {
  if [ -n "${LINUX_TARGET:-}" ]; then
    normalize_linux_target "$LINUX_TARGET"
    return
  fi

  linux_target_from_host
}

linux_target_rust_triple() {
  case "$(normalize_linux_target "$1")" in
    linux-x64)
      printf '%s\n' "x86_64-unknown-linux-gnu"
      ;;
    linux-arm64)
      printf '%s\n' "aarch64-unknown-linux-gnu"
      ;;
  esac
}

linux_target_deb_arch() {
  case "$(normalize_linux_target "$1")" in
    linux-x64)
      printf '%s\n' "amd64"
      ;;
    linux-arm64)
      printf '%s\n' "arm64"
      ;;
  esac
}

linux_target_docker_platform() {
  case "$(normalize_linux_target "$1")" in
    linux-x64)
      printf '%s\n' "linux/amd64"
      ;;
    linux-arm64)
      printf '%s\n' "linux/arm64"
      ;;
  esac
}

linux_target_artifact_dir() {
  target=$(normalize_linux_target "$1") || return 1
  profile=${2:-release}
  triple=$(linux_target_rust_triple "$target") || return 1
  printf 'target/%s/%s\n' "$triple" "$profile"
}
