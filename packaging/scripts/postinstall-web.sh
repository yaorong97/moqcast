#!/bin/sh
set -eu

install -d /etc/moqcast

if [ ! -f /etc/moqcast/web.env ] && [ -f /etc/moqcast/web.env.example ]; then
  cp /etc/moqcast/web.env.example /etc/moqcast/web.env
fi

if [ -x /usr/lib/moqcast/render-web-env.sh ]; then
  /usr/lib/moqcast/render-web-env.sh /etc/moqcast/web.env /usr/share/moqcast/web
fi

echo "MoqCast web assets installed. Copy /etc/caddy/conf.d/moqcast.Caddyfile.example into your Caddy config and adjust as needed."
