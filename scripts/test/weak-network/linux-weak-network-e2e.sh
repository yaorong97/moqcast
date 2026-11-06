#!/bin/sh
set -eu

# Web -> Web weak-network test in an isolated network namespace. Both
# browsers run inside the namespace; "up" shapes traffic leaving it (the
# publisher's media) and "down" shapes traffic entering it (the subscriber's
# media). Override any value by exporting the same variable first.
#
# MOQCAST_WEAK_SCENARIO selects a timed step file (a name under
# scripts/test/weak-network/scenarios/ or a path). Without it, the static
# MOQCAST_WEAK_{UP,DOWN}_* values apply for the whole weak phase.
#
# MOQCAST_WEAK_LOCAL_STACK=1 tests the local docker compose stack: the
# namespace forwards 127.0.0.1 ports to the host through the shaped link, so
# the page keeps its http://127.0.0.1:5173 origin.
export MOQCAST_WEAK_LOCAL_STACK="${MOQCAST_WEAK_LOCAL_STACK:-0}"
# `web` drives two Chromium pages through Playwright; `native` drives the Rust
# CLI publisher and watcher. Both run inside the namespace and shape the same
# uplink/downlink path, so a scenario file is comparable across clients.
export MOQCAST_WEAK_CLIENT="${MOQCAST_WEAK_CLIENT:-web}"
if [ "$MOQCAST_WEAK_LOCAL_STACK" = "1" ]; then
  export MOQCAST_WEB_URL="${MOQCAST_WEB_URL:-http://127.0.0.1:5173/}"
else
  export MOQCAST_WEB_URL="${MOQCAST_WEB_URL:-https://www.moqcast.tech/}"
fi
export MOQCAST_WEAK_LOCAL_PORTS="${MOQCAST_WEAK_LOCAL_PORTS:-5173/tcp 8080/tcp 4444/tcp 4443/udp}"
export MOQCAST_VIDEO_DELTA_MODE="${MOQCAST_VIDEO_DELTA_MODE:-stream_first}"
export MOQCAST_RATE_CONTROL_MODE="${MOQCAST_RATE_CONTROL_MODE:-shadow}"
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
export MOQCAST_WEAK_UP_DELAY_MS="${MOQCAST_WEAK_UP_DELAY_MS:-$MOQCAST_WEAK_DELAY_MS}"
export MOQCAST_WEAK_UP_JITTER_MS="${MOQCAST_WEAK_UP_JITTER_MS:-$MOQCAST_WEAK_JITTER_MS}"
export MOQCAST_WEAK_UP_LOSS="${MOQCAST_WEAK_UP_LOSS:-$MOQCAST_WEAK_LOSS_PERCENT}"
export MOQCAST_WEAK_UP_RATE="${MOQCAST_WEAK_UP_RATE:-$MOQCAST_WEAK_RATE}"
export MOQCAST_WEAK_DOWN_DELAY_MS="${MOQCAST_WEAK_DOWN_DELAY_MS:-$MOQCAST_WEAK_DELAY_MS}"
export MOQCAST_WEAK_DOWN_JITTER_MS="${MOQCAST_WEAK_DOWN_JITTER_MS:-$MOQCAST_WEAK_JITTER_MS}"
export MOQCAST_WEAK_DOWN_LOSS="${MOQCAST_WEAK_DOWN_LOSS:-$MOQCAST_WEAK_LOSS_PERCENT}"
export MOQCAST_WEAK_DOWN_RATE="${MOQCAST_WEAK_DOWN_RATE:-$MOQCAST_WEAK_RATE}"
export MOQCAST_WEAK_QUEUE_MS="${MOQCAST_WEAK_QUEUE_MS:-200}"

namespace="${MOQCAST_WEAK_NAMESPACE:-moqcast-weak}"
host_interface="${MOQCAST_WEAK_HOST_INTERFACE:-mqweak-h}"
namespace_interface="${MOQCAST_WEAK_NAMESPACE_INTERFACE:-mqweak-n}"
subnet="10.203.0.0/24"
host_address="10.203.0.1"
namespace_address="10.203.0.2"

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../../.." && pwd)
script_path="$repo_root/scripts/test/weak-network/linux-weak-network-e2e.sh"
netem_path="$repo_root/scripts/test/weak-network/netem.sh"
scenario_dir="$repo_root/scripts/test/weak-network/scenarios"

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

require_safe_path() {
  name=$1
  value=$2
  case "$value" in
    /*) ;;
    *) fail "$name must be an absolute path, got '$value'" ;;
  esac
  case "$value" in
    *[!A-Za-z0-9_./-]*|*..*) fail "$name contains unsupported characters: '$value'" ;;
  esac
}

# Validates one step and applies it. Runs as root inside the test namespace;
# "down" is the host-side veth peer, reached through PID 1's network namespace.
apply_step() {
  direction=$1
  delay_ms=$2
  jitter_ms=$3
  loss=$4
  rate=$5
  queue_ms=$6
  current_interface=$7
  host_peer=$8

  require_unsigned_integer "delay" "$delay_ms"
  require_unsigned_integer "jitter" "$jitter_ms"
  case "$loss" in
    ge:*) ;;
    ''|*[!0-9.]*) fail "loss must be numeric or ge:P:R, got '$loss'" ;;
  esac
  case "$rate" in
    ''|*[!A-Za-z0-9]*) fail "rate contains unsupported characters: '$rate'" ;;
  esac

  case "$direction" in
    up|both)
      sh "$netem_path" apply --interface "$current_interface" \
        --delay "$delay_ms" --jitter "$jitter_ms" --loss "$loss" \
        --rate "$rate" --queue-ms "$queue_ms" --execute
      ;;
  esac
  case "$direction" in
    down|both)
      nsenter --target 1 --net sh "$netem_path" apply --interface "$host_peer" \
        --delay "$delay_ms" --jitter "$jitter_ms" --loss "$loss" \
        --rate "$rate" --queue-ms "$queue_ms" --execute
      ;;
    up) ;;
    *) fail "direction must be up, down or both, got '$direction'" ;;
  esac
}

# Steps file format, one step per line ('#' comments allowed):
#   <hold_s> <up|down|both> <delay_ms> <jitter_ms> <loss%|ge:P:R> <rate|none>
# A step applies immediately and holds for hold_s seconds; 0 lets the next
# line apply at the same instant. The last step stays until the clear hook.
run_schedule() {
  steps_file=$1
  timeline_file=$2
  current_interface=$3
  host_peer=$4
  queue_ms=$5

  grep -v '^[[:space:]]*\(#\|$\)' "$steps_file" | while read -r hold direction delay jitter loss rate extra; do
    [ -n "$rate" ] && [ -z "${extra:-}" ] || fail "malformed step: $hold $direction $delay $jitter $loss $rate ${extra:-}"
    require_unsigned_integer "hold" "$hold"
    apply_step "$direction" "$delay" "$jitter" "$loss" "$rate" "$queue_ms" \
      "$current_interface" "$host_peer"
    printf '{"at_epoch_ms":%s,"direction":"%s","delay_ms":%s,"jitter_ms":%s,"loss":"%s","rate":"%s","queue_ms":%s,"hold_s":%s}\n' \
      "$(date +%s%3N)" "$direction" "$delay" "$jitter" "$loss" "$rate" "$queue_ms" "$hold" \
      >>"$timeline_file"
    [ "$hold" -eq 0 ] || sleep "$hold"
  done
}

case "${1:-}" in
  __start)
    [ "$#" -eq 6 ] || fail "invalid internal start arguments"
    [ "$(id -u)" -eq 0 ] || fail "the internal netem hook must run as root"
    require_safe_path "steps file" "$2"
    require_safe_path "timeline file" "$3"
    require_safe_name "namespace interface" "$4"
    require_safe_name "host interface" "$5"
    require_unsigned_integer "queue-ms" "$6"
    pid_file="/run/moqcast-weak-$5.pid"
    [ ! -e "$pid_file" ] || fail "$pid_file exists; a schedule is already running"
    schedule_log="$3.log"
    rm -f "$pid_file.status"
    shift
    # The hook runner waits for stdout/stderr to close, so detach both.
    setsid sh "$script_path" __schedule "$@" "$pid_file.status" </dev/null >>"$schedule_log" 2>&1 &
    echo "$!" >"$pid_file"
    echo "schedule started: pid=$! steps=$1"
    exit 0
    ;;
  __schedule)
    shift
    status_file=$6
    trap 'schedule_status=$?; printf "%s\n" "$schedule_status" >"$status_file"' EXIT
    run_schedule "$@"
    exit $?
    ;;
  __stop)
    [ "$#" -eq 3 ] || fail "invalid internal stop arguments"
    [ "$(id -u)" -eq 0 ] || fail "the internal netem hook must run as root"
    require_safe_name "namespace interface" "$2"
    require_safe_name "host interface" "$3"
    pid_file="/run/moqcast-weak-$3.pid"
    schedule_status=0
    if [ -f "$pid_file.status" ]; then
      schedule_status=$(cat "$pid_file.status")
    fi
    if [ -f "$pid_file" ]; then
      schedule_pid=$(cat "$pid_file")
      require_unsigned_integer "schedule pid" "$schedule_pid"
      # The shell pipeline and its sleeps share this dedicated process group.
      # Killing only the parent leaves children able to reapply netem later.
      python3 - "$schedule_pid" <<'PYKILL'
import os, signal, sys
try:
    os.killpg(int(sys.argv[1]), signal.SIGTERM)
except ProcessLookupError:
    pass
PYKILL
      attempts=0
      while kill -0 "$schedule_pid" >/dev/null 2>&1 && [ "$attempts" -lt 50 ]; do
        sleep 0.1
        attempts=$((attempts + 1))
      done
      # Re-read after termination so a failure racing with __stop is retained.
      if [ -f "$pid_file.status" ]; then
        final_status=$(cat "$pid_file.status")
        case "$final_status" in 0|143) ;; *) schedule_status=$final_status ;; esac
      fi
      rm -f "$pid_file" "$pid_file.status"
    fi
    hook_status=0
    sh "$netem_path" clear --interface "$2" --execute || hook_status=$?
    nsenter --target 1 --net sh "$netem_path" clear --interface "$3" --execute || hook_status=$?
    [ "$schedule_status" = "0" ] || hook_status=1
    exit "$hook_status"
    ;;
esac

[ "$(uname -s)" = "Linux" ] || fail "this test runner requires Linux"
[ "$(id -u)" -ne 0 ] || fail "run this script as your normal user; it will request sudo once"

for command_name in sudo ip tc iptables nsenter setsid python3; do
  command -v "$command_name" >/dev/null 2>&1 || fail "missing command: $command_name"
done
case "$MOQCAST_WEAK_CLIENT" in
  web) command -v node >/dev/null 2>&1 || fail "missing command: node" ;;
  native) ;;
  *) fail "MOQCAST_WEAK_CLIENT must be 'web' or 'native', got '$MOQCAST_WEAK_CLIENT'" ;;
esac

require_unsigned_integer "MOQCAST_LATENCY_SAMPLES" "$MOQCAST_LATENCY_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_WARMUP_SAMPLES" "$MOQCAST_LATENCY_WARMUP_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_WEAK_SAMPLES" "$MOQCAST_LATENCY_WEAK_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_RECOVERY_SAMPLES" "$MOQCAST_LATENCY_RECOVERY_SAMPLES"
require_unsigned_integer "MOQCAST_LATENCY_TIMEOUT_MS" "$MOQCAST_LATENCY_TIMEOUT_MS"
require_unsigned_integer "MOQCAST_WEAK_QUEUE_MS" "$MOQCAST_WEAK_QUEUE_MS"
require_safe_name "namespace" "$namespace"
require_safe_name "host interface" "$host_interface"
require_safe_name "namespace interface" "$namespace_interface"
[ "${#host_interface}" -le 15 ] || fail "host interface name is longer than 15 characters"
[ "${#namespace_interface}" -le 15 ] || fail "namespace interface name is longer than 15 characters"
case "$repo_root" in
  *[!A-Za-z0-9_./-]*) fail "repository path must only contain [A-Za-z0-9_./-]: $repo_root" ;;
esac

timestamp=$(date +%Y%m%d-%H%M%S)
scenario="${MOQCAST_WEAK_SCENARIO:-}"
if [ -n "$scenario" ]; then
  case "$scenario" in
    */*) steps_source=$scenario ;;
    *) steps_source="$scenario_dir/$scenario.steps" ;;
  esac
  [ -f "$steps_source" ] || fail "weak scenario not found: $steps_source"
  scenario_name=$(basename "$steps_source" .steps)
else
  scenario_name=static
fi
require_safe_name "scenario name" "$scenario_name"

export MOQCAST_LATENCY_OUTPUT_DIR="${MOQCAST_LATENCY_OUTPUT_DIR:-$repo_root/.test/weak-$scenario_name-$MOQCAST_VIDEO_DELTA_MODE-$MOQCAST_RATE_CONTROL_MODE-$timestamp}"
export MOQCAST_E2E_ROOM_ID="${MOQCAST_E2E_ROOM_ID:-linux-weak-$timestamp}"
mkdir -p "$MOQCAST_LATENCY_OUTPUT_DIR"
output_dir=$(CDPATH= cd -- "$MOQCAST_LATENCY_OUTPUT_DIR" && pwd)
require_safe_path "MOQCAST_LATENCY_OUTPUT_DIR" "$output_dir"

# Copy the steps into the run directory so the artifact records exactly what
# was applied, even if the scenario file changes later.
steps_file="$output_dir/netem-steps.txt"
if [ -n "$scenario" ]; then
  cp "$steps_source" "$steps_file"
else
  {
    echo "# static weak network from MOQCAST_WEAK_{UP,DOWN}_*"
    echo "0 up $MOQCAST_WEAK_UP_DELAY_MS $MOQCAST_WEAK_UP_JITTER_MS $MOQCAST_WEAK_UP_LOSS $MOQCAST_WEAK_UP_RATE"
    echo "0 down $MOQCAST_WEAK_DOWN_DELAY_MS $MOQCAST_WEAK_DOWN_JITTER_MS $MOQCAST_WEAK_DOWN_LOSS $MOQCAST_WEAK_DOWN_RATE"
  } >"$steps_file"
fi
timeline_file="$output_dir/netem-timeline.jsonl"
: >"$timeline_file"
: >"$timeline_file.log"

# Fail fast on a bad step file before touching the network. Timed scenarios
# collect the weak phase by wall-clock time instead of by sample count.
schedule_seconds=0
step_lines=$(grep -v '^[[:space:]]*\(#\|$\)' "$steps_file" || true)
[ -n "$step_lines" ] || fail "no steps in $steps_file"
while read -r hold direction delay jitter loss rate extra; do
  [ -n "$rate" ] && [ -z "${extra:-}" ] || fail "malformed step in $steps_file: $hold $direction $delay $jitter $loss $rate ${extra:-}"
  require_unsigned_integer "hold" "$hold"
  case "$direction" in up|down|both) ;; *) fail "invalid direction '$direction' in $steps_file" ;; esac
  sh "$netem_path" apply --interface dry-run-check --delay "$delay" --jitter "$jitter" \
    --loss "$loss" --rate "$rate" --queue-ms "$MOQCAST_WEAK_QUEUE_MS" >/dev/null
  schedule_seconds=$((schedule_seconds + hold))
done <<EOF
$step_lines
EOF
if [ "$schedule_seconds" -gt 0 ] && [ -z "${MOQCAST_LATENCY_WEAK_DURATION_MS:-}" ]; then
  export MOQCAST_LATENCY_WEAK_DURATION_MS=$((schedule_seconds * 1000))
fi
export MOQCAST_WEAK_SCENARIO_NAME="$scenario_name"
# A full blackout necessarily creates a silence window; validate recovery
# separately from the outage itself while keeping 3s for loss/rate scenarios.
if [ "$scenario_name" = "s5-blackout" ] && [ -z "${MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS:-}" ]; then
  export MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS=8000
fi
export MOQCAST_WEAK_TIMELINE_PATH="$timeline_file"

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

  if [ "$namespace_created" = "1" ]; then
    sudo -n ip netns exec "$namespace" sh "$script_path" __stop \
      "$namespace_interface" "$host_interface" >/dev/null 2>&1
  fi
  sudo -n tc qdisc del dev "$host_interface" root >/dev/null 2>&1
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

if [ "$MOQCAST_WEAK_LOCAL_STACK" = "1" ]; then
  # These rules live in the test namespace only and vanish with it.
  sudo -n ip netns exec "$namespace" sysctl -q -w net.ipv4.conf.all.route_localnet=1
  for entry in $MOQCAST_WEAK_LOCAL_PORTS; do
    port=${entry%/*}
    protocol=${entry#*/}
    require_unsigned_integer "local port" "$port"
    case "$protocol" in tcp|udp) ;; *) fail "local port protocol must be tcp or udp: $entry" ;; esac
    sudo -n ip netns exec "$namespace" iptables -w -t nat -A OUTPUT -d 127.0.0.1 \
      -p "$protocol" --dport "$port" -j DNAT --to-destination "$host_address:$port"
  done
  sudo -n ip netns exec "$namespace" iptables -w -t nat -A POSTROUTING \
    -s 127.0.0.1 -d "$host_address" -j SNAT --to-source "$namespace_address"
fi

hook_args="'$steps_file' '$timeline_file' '$namespace_interface' '$host_interface' '$MOQCAST_WEAK_QUEUE_MS'"
export MOQCAST_WEAK_APPLY_COMMAND="sudo -n sh '$script_path' __start $hook_args"
export MOQCAST_WEAK_CLEAR_COMMAND="sudo -n sh '$script_path' __stop '$namespace_interface' '$host_interface'"

echo "Running MoqCast weak-network test:"
echo "  URL:       $MOQCAST_WEB_URL (local stack: $MOQCAST_WEAK_LOCAL_STACK)"
echo "  mode:      $MOQCAST_VIDEO_DELTA_MODE, rate control $MOQCAST_RATE_CONTROL_MODE"
echo "  scenario:  $scenario_name ($steps_file)"
sed 's/^/             /' "$steps_file"
if [ -n "${MOQCAST_LATENCY_WEAK_DURATION_MS:-}" ]; then
  echo "  samples:   healthy=$MOQCAST_LATENCY_SAMPLES weak=${MOQCAST_LATENCY_WEAK_DURATION_MS}ms recovery=$MOQCAST_LATENCY_RECOVERY_SAMPLES"
else
  echo "  samples:   healthy=$MOQCAST_LATENCY_SAMPLES weak=$MOQCAST_LATENCY_WEAK_SAMPLES recovery=$MOQCAST_LATENCY_RECOVERY_SAMPLES"
fi
echo "  timeout:   ${MOQCAST_LATENCY_TIMEOUT_MS}ms per phase"
echo "  output:    $output_dir"

set -- \
  "PATH=$PATH" \
  "MOQCAST_WEB_URL=$MOQCAST_WEB_URL" \
  "MOQCAST_VIDEO_DELTA_MODE=$MOQCAST_VIDEO_DELTA_MODE" \
  "MOQCAST_RATE_CONTROL_MODE=$MOQCAST_RATE_CONTROL_MODE" \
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
  "MOQCAST_LATENCY_OUTPUT_DIR=$output_dir" \
  "MOQCAST_WEAK_APPLY_COMMAND=$MOQCAST_WEAK_APPLY_COMMAND" \
  "MOQCAST_WEAK_CLEAR_COMMAND=$MOQCAST_WEAK_CLEAR_COMMAND" \
  "MOQCAST_WEAK_SCENARIO_NAME=$MOQCAST_WEAK_SCENARIO_NAME" \
  "MOQCAST_WEAK_TIMELINE_PATH=$MOQCAST_WEAK_TIMELINE_PATH"
# Forward optional settings only when set; an empty value would override the
# page's own runtime configuration.
for name in MOQCAST_LATENCY_WEAK_DURATION_MS MOQCAST_E2E_SIGNALING_BASE_URL \
  MOQCAST_E2E_SIGNALING_WS_URL MOQCAST_E2E_RELAY_STATS_URL \
  MOQCAST_E2E_REQUIRE_AUDIO MOQCAST_CHROMIUM_EXECUTABLE_PATH \
  PUBLISH_CONFIG WATCH_CONFIG MOQCAST_PUBLISH_BIN MOQCAST_WATCH_BIN \
  MOQCAST_NATIVE_WARMUP_S MOQCAST_NATIVE_RECOVERY_S \
  MOQCAST_NATIVE_STATS_INTERVAL_S MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS MOQCAST_RELAY_STATS_TOKEN; do
  eval "is_set=\${$name+x}"
  if [ -n "$is_set" ]; then
    eval "value=\${$name}"
    set -- "$@" "$name=$value"
  fi
done

case "$MOQCAST_WEAK_CLIENT" in
  web) driver="$repo_root/scripts/test/runners/latency-e2e.sh" ;;
  native) driver="$repo_root/scripts/test/runners/latency-e2e-native.sh" ;;
esac

sudo -n ip netns exec "$namespace" sudo -H -u "$run_user" env "$@" \
  sh "$driver"
