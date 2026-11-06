#!/bin/sh
set -eu

# Operator-driven CLI/Web interop smoke test. It does not change network
# settings; publish-web starts the capture devices from PUBLISH_CONFIG.
# For watch-web, start Signaling/Relay and a Web Demo publisher first, then
# copy the publisher_id into WATCH_CONFIG.
repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../../.." && pwd)
suffix=
if [ "$(uname -s)" = Darwin ]; then
  suffix=_macos
fi
watch_config=${WATCH_CONFIG:-"$repo_root/apps/cli/config/watch${suffix}.toml"}
publish_config=${PUBLISH_CONFIG:-"$repo_root/apps/cli/config/publish${suffix}.toml"}
mode=${1:-watch-web}

case "$mode" in
  watch-web)
    echo "CLI watch <- Web publish: config=$watch_config"
    echo "Set session.publisher_id in the config to the Web Demo publisher id."
    exec cargo run -p moqcast-cli --bin moqcast-watch -- --config "$watch_config"
    ;;
  publish-web)
    echo "CLI publish -> Web watch: config=$publish_config"
    echo "Open the Web Demo, select the printed publisher_id and camera/main/video."
    exec cargo run -p moqcast-cli --bin moqcast-publish -- --config "$publish_config"
    ;;
  *)
    echo "usage: $0 {watch-web|publish-web}" >&2
    exit 64
    ;;
esac
