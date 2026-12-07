#!/bin/sh
set -eu

escape_js() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

SIGNALING_BASE_URL_ESCAPED=$(escape_js "${MOQCAST_SIGNALING_BASE_URL:-}")
SIGNALING_WS_URL_ESCAPED=$(escape_js "${MOQCAST_SIGNALING_WS_URL:-}")
RELAY_STATS_URL_ESCAPED=$(escape_js "${MOQCAST_RELAY_STATS_URL:-}")

{
  printf 'window.MOQCAST_CONFIG = {\n'
  printf '  signalingBaseUrl: "%s",\n' "$SIGNALING_BASE_URL_ESCAPED"
  printf '  signalingWsUrl: "%s",\n' "$SIGNALING_WS_URL_ESCAPED"
  printf '  relayStatsUrl: "%s"\n' "$RELAY_STATS_URL_ESCAPED"
  printf '};\n'
} > /usr/share/nginx/html/env.js
