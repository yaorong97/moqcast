#!/bin/sh
set -eu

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

install -d -o moqcast -g moqcast /etc/moqcast /var/lib/moqcast /var/log/moqcast

if [ ! -f /etc/moqcast/relay.env ] && [ -f /etc/moqcast/relay.env.example ]; then
  cp /etc/moqcast/relay.env.example /etc/moqcast/relay.env
fi

if command -v systemctl >/dev/null 2>&1; then
  systemctl daemon-reload || true
fi

echo "MoqCast relay installed. Edit /etc/moqcast/relay.env before enabling the service."
