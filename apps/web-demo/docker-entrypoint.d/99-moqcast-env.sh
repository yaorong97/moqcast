#!/bin/sh
set -eu

escape_js() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

SIGNALING_BASE_URL_ESCAPED=$(escape_js "${MOQCAST_SIGNALING_BASE_URL:-http://127.0.0.1:8080}")
SIGNALING_WS_URL_ESCAPED=$(escape_js "${MOQCAST_SIGNALING_WS_URL:-ws://127.0.0.1:8080/v1/ws}")
RELAY_STATS_URL_ESCAPED=$(escape_js "${MOQCAST_RELAY_STATS_URL:-http://127.0.0.1:4444/stats}")

{
  printf 'window.MOQCAST_CONFIG = {\n'
  printf '  signalingBaseUrl: "%s",\n' "$SIGNALING_BASE_URL_ESCAPED"
  printf '  signalingWsUrl: "%s",\n' "$SIGNALING_WS_URL_ESCAPED"
  printf '  relayStatsUrl: "%s"\n' "$RELAY_STATS_URL_ESCAPED"
  printf '};\n'
} > /usr/share/nginx/html/env.js
