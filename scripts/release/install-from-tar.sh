#!/bin/sh
set -eu

if [ "$(id -u)" -ne 0 ]; then
  echo "run as root" >&2
  exit 1
fi

ARCHIVE_PATH=${1:-}
if [ -z "$ARCHIVE_PATH" ]; then
  echo "usage: $0 /path/to/moqcast-server-<version>.tar.gz" >&2
  exit 1
fi

ROOT_DIR=${MOQCAST_INSTALL_ROOT:-/opt/moqcast}
RELEASES_DIR="$ROOT_DIR/releases"
CURRENT_LINK="$ROOT_DIR/current"
CONFIG_DIR=${MOQCAST_CONFIG_DIR:-/etc/moqcast}
CADDY_SNIPPET_DIR=${MOQCAST_CADDY_SNIPPET_DIR:-/etc/caddy/conf.d}
TMP_DIR=$(mktemp -d)
cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

if ! getent group moqcast >/dev/null 2>&1; then
  groupadd --system moqcast
fi

if ! id moqcast >/dev/null 2>&1; then
  useradd \
    --system \
    --gid moqcast \
    --home-dir /var/lib/moqcast \
    --create-home \
    --shell /usr/sbin/nologin \
    moqcast
fi

install -d -o moqcast -g moqcast "$RELEASES_DIR" "$CONFIG_DIR" /var/lib/moqcast /var/log/moqcast
install -d "$CADDY_SNIPPET_DIR"

tar -C "$TMP_DIR" -xzf "$ARCHIVE_PATH"

RELEASE_DIR=$(find "$TMP_DIR" -mindepth 1 -maxdepth 1 -type d | head -n 1)
if [ -z "$RELEASE_DIR" ]; then
  echo "release archive does not contain a top-level directory" >&2
  exit 1
fi

VERSION=$(basename "$RELEASE_DIR")
TARGET_DIR="$RELEASES_DIR/$VERSION"
if [ -e "$TARGET_DIR" ]; then
  echo "target release already exists: $TARGET_DIR" >&2
  exit 1
fi

mv "$RELEASE_DIR" "$TARGET_DIR"
chown -R moqcast:moqcast "$TARGET_DIR"

install -m 0644 "$TARGET_DIR/packaging/systemd/moqcast-signaling.service" /etc/systemd/system/moqcast-signaling.service
install -m 0644 "$TARGET_DIR/packaging/systemd/moqcast-relay.service" /etc/systemd/system/moqcast-relay.service

if [ ! -f "$CONFIG_DIR/signaling.env" ]; then
  install -m 0644 "$TARGET_DIR/packaging/env/signaling.env.example" "$CONFIG_DIR/signaling.env"
fi

if [ ! -f "$CONFIG_DIR/relay.env" ]; then
  install -m 0644 "$TARGET_DIR/packaging/env/relay.env.example" "$CONFIG_DIR/relay.env"
fi

if [ ! -f "$CONFIG_DIR/web.env" ]; then
  install -m 0644 "$TARGET_DIR/packaging/env/web.env.example" "$CONFIG_DIR/web.env"
fi

if [ ! -f "$CADDY_SNIPPET_DIR/moqcast.Caddyfile" ]; then
  install -m 0644 "$TARGET_DIR/packaging/caddy/moqcast-host.Caddyfile" "$CADDY_SNIPPET_DIR/moqcast.Caddyfile"
fi

ln -sfn "$TARGET_DIR" "$CURRENT_LINK"

"$CURRENT_LINK/scripts/render-web-env.sh" "$CONFIG_DIR/web.env" "$CURRENT_LINK/web"

if command -v systemctl >/dev/null 2>&1; then
  systemctl daemon-reload
  systemctl enable moqcast-signaling.service moqcast-relay.service
  systemctl restart moqcast-signaling.service moqcast-relay.service
  if systemctl list-unit-files caddy.service >/dev/null 2>&1; then
    systemctl reload caddy.service || true
  fi
fi

wait_http() {
  url=$1
  attempts=${2:-30}
  while [ "$attempts" -gt 0 ]; do
    if curl --fail --silent "$url" >/dev/null; then
      return 0
    fi
    attempts=$((attempts - 1))
    sleep 1
  done
  return 1
}

if command -v curl >/dev/null 2>&1; then
  wait_http "http://127.0.0.1:8080/healthz"
  wait_http "http://127.0.0.1:4444/healthz"
fi

printf 'installed %s\n' "$TARGET_DIR"
