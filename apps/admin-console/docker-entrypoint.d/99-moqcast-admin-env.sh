#!/bin/sh
set -eu

escape_js() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

SIGNALING_BASE_URL_ESCAPED=$(escape_js "${MOQCAST_SIGNALING_BASE_URL:-http://127.0.0.1:8080}")
{
  printf 'window.MOQCAST_ADMIN_CONFIG = {\n'
  printf '  signalingBaseUrl: "%s"\n' "$SIGNALING_BASE_URL_ESCAPED"
  printf '};\n'
} > /usr/share/nginx/html/env.js
