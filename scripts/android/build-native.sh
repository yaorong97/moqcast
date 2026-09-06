#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
sdk_root="${ANDROID_SDK_ROOT:-${ANDROID_HOME:-$HOME/Library/Android/sdk}}"
ndk_version="23.2.8568313"
ndk_root="$sdk_root/ndk/$ndk_version"
target="aarch64-linux-android"

case "$(uname -s)" in
  Darwin) host_tag="darwin-x86_64" ;;
  Linux) host_tag="linux-x86_64" ;;
  *)
    echo "Unsupported host OS for Android native build: $(uname -s)" >&2
    exit 1
    ;;
esac

toolchain="$ndk_root/toolchains/llvm/prebuilt/$host_tag/bin"

if [[ ! -x "$toolchain/aarch64-linux-android${ANDROID_API_LEVEL:-26}-clang" ]]; then
  echo "NDK $ndk_version not found at $ndk_root" >&2
  exit 1
fi

rustup target list --installed | grep -qx "$target" || {
  echo "Rust target $target is not installed; run: rustup target add $target" >&2
  exit 1
}

clang="$toolchain/aarch64-linux-android${ANDROID_API_LEVEL:-26}-clang"
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$clang"
export CC_aarch64_linux_android="$clang"
export CXX_aarch64_linux_android="$toolchain/aarch64-linux-android${ANDROID_API_LEVEL:-26}-clang++"
export AR_aarch64_linux_android="$toolchain/llvm-ar"
cargo build --release -p moqcast-android-ffi --target "$target" --manifest-path "$repo_root/Cargo.toml"

output_dir="$repo_root/apps/android/sdk/src/main/jniLibs/arm64-v8a"
mkdir -p "$output_dir"
cp "$repo_root/target/$target/release/libmoqcast_android_ffi.so" "$output_dir/"
echo "Copied native library to $output_dir"
