#!/bin/sh
set -eu

# Safe, operator-driven interop smoke test.  It never starts a camera or
# changes network settings; bring up Signaling/Relay and a Web Demo publisher
# first, then copy the displayed publisher_id into WATCH_CONFIG.
repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
watch_config=${WATCH_CONFIG:-"$repo_root/apps/linux/config/watch.toml"}
publish_config=${PUBLISH_CONFIG:-"$repo_root/apps/linux/config/publish.toml"}
mode=${1:-watch-web}

case "$mode" in
  watch-web)
    echo "Linux watch <- Web publish: config=$watch_config"
    echo "Set session.publisher_id in the config to the Web Demo publisher id."
    exec cargo run -p moqcast-linux --bin moqcast-linux-watch -- --config "$watch_config"
    ;;
  publish-web)
    echo "Linux publish -> Web watch: config=$publish_config"
    echo "Open the Web Demo, select the printed publisher_id and camera/main/video."
    exec cargo run -p moqcast-linux --bin moqcast-linux-publish -- --config "$publish_config"
    ;;
  *)
    echo "usage: $0 {watch-web|publish-web}" >&2
    exit 64
    ;;
esac
