#!/bin/sh
set -eu

# Public stream-first weak-network test defaults. Override any value by
# exporting the same variable before invoking this script.
export MOQCAST_WEB_URL="${MOQCAST_WEB_URL:-https://www.moqcast.tech/}"
export MOQCAST_VIDEO_DELTA_MODE="${MOQCAST_VIDEO_DELTA_MODE:-stream_first}"
export MOQCAST_LATENCY_SAMPLES="${MOQCAST_LATENCY_SAMPLES:-1000}"
export MOQCAST_LATENCY_WARMUP_SAMPLES="${MOQCAST_LATENCY_WARMUP_SAMPLES:-150}"
export MOQCAST_LATENCY_WEAK_SAMPLES="${MOQCAST_LATENCY_WEAK_SAMPLES:-1000}"
export MOQCAST_LATENCY_RECOVERY_SAMPLES="${MOQCAST_LATENCY_RECOVERY_SAMPLES:-1000}"
export MOQCAST_LATENCY_TIMEOUT_MS="${MOQCAST_LATENCY_TIMEOUT_MS:-600000}"
export MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS="${MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS:-150}"
export MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES="${MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES:-30}"
export MOQCAST_E2E_HEADLESS="${MOQCAST_E2E_HEADLESS:-1}"
export MOQCAST_E2E_PUBLISHER_ID="${MOQCAST_E2E_PUBLISHER_ID:-linux-weak-publisher}"

export MOQCAST_WEAK_DELAY_MS="${MOQCAST_WEAK_DELAY_MS:-40}"
export MOQCAST_WEAK_JITTER_MS="${MOQCAST_WEAK_JITTER_MS:-10}"
export MOQCAST_WEAK_LOSS_PERCENT="${MOQCAST_WEAK_LOSS_PERCENT:-0.5}"
export MOQCAST_WEAK_RATE="${MOQCAST_WEAK_RATE:-600kbit}"

namespace="${MOQCAST_WEAK_NAMESPACE:-moqcast-weak}"
host_interface="${MOQCAST_WEAK_HOST_INTERFACE:-mqweak-h}"
namespace_interface="${MOQCAST_WEAK_NAMESPACE_INTERFACE:-mqweak-n}"
subnet="10.203.0.0/24"
host_address="10.203.0.1"
namespace_address="10.203.0.2"

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
script_path="$repo_root/scripts/test/linux-weak-network-e2e.sh"
netem_path="$repo_root/scripts/test/netem.sh"

fail() {
  echo "error: $*" >&2
  exit 1
}

require_unsigned_integer() {
  name=$1
  value=$2
  case "$value" in
    ''|*[!0-9]*) fail "$name must be an unsigned integer, got '$value'" ;;
  esac
}

require_safe_name() {
  name=$1
  value=$2
  case "$value" in
    ''|*[!A-Za-z0-9_.-]*) fail "$name contains unsupported characters: '$value'" ;;
  esac
}

run_netem_hook() {
  action=$1
  delay_ms=$2
  jitter_ms=$3
  loss_percent=$4
  rate=$5
  current_interface=$6
  host_peer=$7

  [ "$(id -u)" -eq 0 ] || fail "the internal netem hook must run as root"
  require_unsigned_integer "delay" "$delay_ms"
  require_unsigned_integer "jitter" "$jitter_ms"
  require_safe_name "namespace interface" "$current_interface"
  require_safe_name "host interface" "$host_peer"
  case "$loss_percent" in
    ''|*[!0-9.]*) fail "loss must be numeric, got '$loss_percent'" ;;
  esac
  case "$rate" in
    ''|*[!A-Za-z0-9]*) fail "rate contains unsupported characters: '$rate'" ;;
  esac

  case "$action" in
    __apply)
      sh "$netem_path" apply \
        --interface "$current_interface" \
        --delay "$delay_ms" \
        --jitter "$jitter_ms" \
        --loss "$loss_percent" \
        --rate "$rate" \
        --execute
      nsenter --target 1 --net sh "$netem_path" apply \
        --interface "$host_peer" \
        --delay "$delay_ms" \
        --jitter "$jitter_ms" \
        --loss "$loss_percent" \
        --rate "$rate" \
        --execute
      ;;
    __clear)
      hook_status=0
      sh "$netem_path" clear --interface "$current_interface" --execute || hook_status=$?
      nsenter --target 1 --net sh "$netem_path" clear \
        --interface "$host_peer" --execute || hook_status=$?
      return "$hook_status"
      ;;
    *) fail "unsupported internal action '$action'" ;;
  esac
}

case "${1:-}" in
  __apply|__clear)
    [ "$#" -eq 7 ] || fail "invalid internal netem hook arguments"
    run_netem_hook "$1" "$2" "$3" "$4" "$5" "$6" "$7"
    exit $?
    ;;
esac

[ "$(uname -s)" = "Linux" ] || fail "this test runner requires Linux"
[ "$(id -u)" -ne 0 ] || fail "run this script as your normal user; it will request sudo once"

for command_name in sudo ip tc iptables nsenter node; do
  command -v "$command_name" >/dev/null 2>&1 || fail "missing command: $command_name"
done

require_unsigned_integer "MOQCAST_LATENCY_SAMPLES" "$MOQCAST_LATENCY_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_WARMUP_SAMPLES" "$MOQCAST_LATENCY_WARMUP_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_WEAK_SAMPLES" "$MOQCAST_LATENCY_WEAK_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_RECOVERY_SAMPLES" "$MOQCAST_LATENCY_RECOVERY_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_TIMEOUT_MS" "$MOQCAST_LATENCY_TIMEOUT_MS"
require_unsigned_integer "MOQCAST_WEAK_DELAY_MS" "$MOQCAST_WEAK_DELAY_MS"
require_unsigned_integer "MOQCAST_WEAK_JITTER_MS" "$MOQCAST_WEAK_JITTER_MS"
require_safe_name "namespace" "$namespace"
require_safe_name "host interface" "$host_interface"
require_safe_name "namespace interface" "$namespace_interface"
[ "${#host_interface}" -le 15 ] || fail "host interface name is longer than 15 characters"
[ "${#namespace_interface}" -le 15 ] || fail "namespace interface name is longer than 15 characters"
case "$MOQCAST_WEAK_LOSS_PERCENT" in
  ''|*[!0-9.]*) fail "MOQCAST_WEAK_LOSS_PERCENT must be numeric" ;;
esac
case "$MOQCAST_WEAK_RATE" in
  ''|*[!A-Za-z0-9]*) fail "MOQCAST_WEAK_RATE contains unsupported characters" ;;
esac
case "$script_path" in
  *"'"*) fail "repository path cannot contain a single quote" ;;
esac

ip netns list | awk '{print $1}' | grep -Fx "$namespace" >/dev/null 2>&1 \
  && fail "network namespace '$namespace' already exists; refusing to reuse it"
ip link show dev "$host_interface" >/dev/null 2>&1 \
  && fail "interface '$host_interface' already exists; refusing to reuse it"
[ ! -e "/etc/netns/$namespace" ] \
  || fail "/etc/netns/$namespace already exists; refusing to overwrite it"

uplink=$(ip route show default | awk 'NR == 1 { print $5 }')
[ -n "$uplink" ] || fail "cannot determine the default-route interface"
require_safe_name "uplink interface" "$uplink"

run_user=$(id -un)
original_ip_forward=$(cat /proc/sys/net/ipv4/ip_forward)
namespace_created=0
resolv_created=0
forward_changed=0
nat_added=0
forward_out_added=0
forward_in_added=0
sudo_keepalive_pid=

cleanup() {
  exit_status=$?
  trap - EXIT HUP INT TERM
  set +e

  if [ -n "$sudo_keepalive_pid" ]; then
    kill "$sudo_keepalive_pid" >/dev/null 2>&1
  fi

  sudo -n tc qdisc del dev "$host_interface" root >/dev/null 2>&1
  if [ "$namespace_created" = "1" ]; then
    sudo -n ip netns exec "$namespace" tc qdisc del dev "$namespace_interface" root \
      >/dev/null 2>&1
  fi
  if [ "$forward_in_added" = "1" ]; then
    sudo -n iptables -w -D FORWARD -i "$uplink" -o "$host_interface" \
      -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT >/dev/null 2>&1
  fi
  if [ "$forward_out_added" = "1" ]; then
    sudo -n iptables -w -D FORWARD -i "$host_interface" -o "$uplink" \
      -j ACCEPT >/dev/null 2>&1
  fi
  if [ "$nat_added" = "1" ]; then
    sudo -n iptables -w -t nat -D POSTROUTING -s "$subnet" -o "$uplink" \
      -j MASQUERADE >/dev/null 2>&1
  fi
  if [ "$namespace_created" = "1" ]; then
    sudo -n ip netns del "$namespace" >/dev/null 2>&1
  fi
  sudo -n ip link del "$host_interface" >/dev/null 2>&1
  if [ "$resolv_created" = "1" ]; then
    sudo -n rm -f "/etc/netns/$namespace/resolv.conf" >/dev/null 2>&1
    sudo -n rmdir "/etc/netns/$namespace" >/dev/null 2>&1
  fi
  if [ "$forward_changed" = "1" ]; then
    sudo -n sysctl -q -w "net.ipv4.ip_forward=$original_ip_forward" >/dev/null 2>&1
  fi

  exit "$exit_status"
}

trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

echo "Requesting sudo once for isolated network setup and netem hooks..."
sudo -v
(
  while sudo -n true >/dev/null 2>&1; do
    sleep 60
  done
) &
sudo_keepalive_pid=$!

sudo -n ip netns add "$namespace"
namespace_created=1
sudo -n ip link add "$host_interface" type veth peer name "$namespace_interface"
sudo -n ip link set "$namespace_interface" netns "$namespace"
sudo -n ip address add "$host_address/24" dev "$host_interface"
sudo -n ip link set "$host_interface" up
sudo -n ip netns exec "$namespace" ip address add \
  "$namespace_address/24" dev "$namespace_interface"
sudo -n ip netns exec "$namespace" ip link set lo up
sudo -n ip netns exec "$namespace" ip link set "$namespace_interface" up
sudo -n ip netns exec "$namespace" ip route add default via "$host_address"

sudo -n mkdir -p "/etc/netns/$namespace"
resolv_created=1
printf '%s\n' 'nameserver 223.5.5.5' 'nameserver 1.1.1.1' \
  | sudo -n tee "/etc/netns/$namespace/resolv.conf" >/dev/null

if [ "$original_ip_forward" != "1" ]; then
  sudo -n sysctl -q -w net.ipv4.ip_forward=1
  forward_changed=1
fi
sudo -n iptables -w -t nat -A POSTROUTING -s "$subnet" -o "$uplink" -j MASQUERADE
nat_added=1
sudo -n iptables -w -A FORWARD -i "$host_interface" -o "$uplink" -j ACCEPT
forward_out_added=1
sudo -n iptables -w -A FORWARD -i "$uplink" -o "$host_interface" \
  -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT
forward_in_added=1

timestamp=$(date +%Y%m%d-%H%M%S)
export MOQCAST_LATENCY_OUTPUT_DIR="${MOQCAST_LATENCY_OUTPUT_DIR:-$repo_root/.test/linux-weak-stream-$timestamp}"
export MOQCAST_E2E_ROOM_ID="${MOQCAST_E2E_ROOM_ID:-linux-weak-$timestamp}"

export MOQCAST_WEAK_APPLY_COMMAND="sudo -n '$script_path' __apply '$MOQCAST_WEAK_DELAY_MS' '$MOQCAST_WEAK_JITTER_MS' '$MOQCAST_WEAK_LOSS_PERCENT' '$MOQCAST_WEAK_RATE' '$namespace_interface' '$host_interface'"
export MOQCAST_WEAK_CLEAR_COMMAND="sudo -n '$script_path' __clear '$MOQCAST_WEAK_DELAY_MS' '$MOQCAST_WEAK_JITTER_MS' '$MOQCAST_WEAK_LOSS_PERCENT' '$MOQCAST_WEAK_RATE' '$namespace_interface' '$host_interface'"

echo "Running MoqCast weak-network test:"
echo "  URL:       $MOQCAST_WEB_URL"
echo "  mode:      $MOQCAST_VIDEO_DELTA_MODE"
echo "  network:   delay=${MOQCAST_WEAK_DELAY_MS}ms jitter=${MOQCAST_WEAK_JITTER_MS}ms loss=${MOQCAST_WEAK_LOSS_PERCENT}% rate=$MOQCAST_WEAK_RATE (both directions)"
echo "  samples:   healthy=$MOQCAST_LATENCY_SAMPLES weak=$MOQCAST_LATENCY_WEAK_SAMPLES recovery=$MOQCAST_LATENCY_RECOVERY_SAMPLES"
echo "  timeout:   ${MOQCAST_LATENCY_TIMEOUT_MS}ms per phase"
echo "  output:    $MOQCAST_LATENCY_OUTPUT_DIR"

sudo -n ip netns exec "$namespace" sudo -H -u "$run_user" env \
  "PATH=$PATH" \
  "MOQCAST_WEB_URL=$MOQCAST_WEB_URL" \
  "MOQCAST_VIDEO_DELTA_MODE=$MOQCAST_VIDEO_DELTA_MODE" \
  "MOQCAST_LATENCY_SAMPLES=$MOQCAST_LATENCY_SAMPLES" \
  "MOQCAST_LATENCY_WARMUP_SAMPLES=$MOQCAST_LATENCY_WARMUP_SAMPLES" \
  "MOQCAST_LATENCY_WEAK_SAMPLES=$MOQCAST_LATENCY_WEAK_SAMPLES" \
  "MOQCAST_LATENCY_RECOVERY_SAMPLES=$MOQCAST_LATENCY_RECOVERY_SAMPLES" \
  "MOQCAST_LATENCY_TIMEOUT_MS=$MOQCAST_LATENCY_TIMEOUT_MS" \
  "MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS=$MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS" \
  "MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES=$MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES" \
  "MOQCAST_E2E_HEADLESS=$MOQCAST_E2E_HEADLESS" \
  "MOQCAST_E2E_PUBLISHER_ID=$MOQCAST_E2E_PUBLISHER_ID" \
  "MOQCAST_E2E_ROOM_ID=$MOQCAST_E2E_ROOM_ID" \
  "MOQCAST_LATENCY_OUTPUT_DIR=$MOQCAST_LATENCY_OUTPUT_DIR" \
  "MOQCAST_WEAK_APPLY_COMMAND=$MOQCAST_WEAK_APPLY_COMMAND" \
  "MOQCAST_WEAK_CLEAR_COMMAND=$MOQCAST_WEAK_CLEAR_COMMAND" \
  sh "$repo_root/scripts/test/latency-e2e.sh"
