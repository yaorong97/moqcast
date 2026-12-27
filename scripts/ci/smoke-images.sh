#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
network="moqcast-ci-$$"
containers=""

cleanup() {
  status=$?
  for id in $containers; do
    if [ "$status" -ne 0 ]; then docker logs --tail 100 "$id" || true; fi
    docker rm -f "$id" >/dev/null || true
  done
  docker network rm "$network" >/dev/null || true
  exit "$status"
}

start() {
  service=$1
  port=$2
  if [ "$service" = relay ] || [ "$service" = signaling ]; then
    set -- -v "$PWD/deploy/config/moqcast-$service.local.yaml:/config.yaml:ro" \
      "moqcast-$service:ci" -c /config.yaml
  else
    set -- "moqcast-$service:ci"
  fi
  id=$(docker run -d --pull=never --network "$network" --network-alias "$service" \
    -p "127.0.0.1::$port" "$@")
  containers="$id $containers"
  address=$(docker port "$id" "$port/tcp")
}

probe() {
  echo "Checking $1"
  body=$(curl -fsS --max-time 3 --retry 15 --retry-delay 1 --retry-all-errors "$1")
  printf '%s\n' "$body" | grep -Fq "$2" || {
    echo "Expected '$2' in response from $1" >&2
    exit 1
  }
}

docker network create "$network" >/dev/null
trap cleanup EXIT
start relay 4444
probe "http://$address/healthz" ok
start signaling 8080
probe "http://$address/healthz" ok
probe "http://$address/readyz" ok

for frontend in web admin; do
  start "$frontend" 80
  probe "http://$address/" 'id="app"'
  if [ "$frontend" = web ]; then
    probe "http://$address/env.js" 'window.MOQCAST_CONFIG'
  else
    probe "http://$address/env.js" 'window.MOQCAST_ADMIN_CONFIG'
  fi
  probe "http://$address/v1/catalog?tenant_id=ci&room_id=smoke" '"tracks"'
done
