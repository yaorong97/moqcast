#!/bin/sh
set -eu

usage() {
  echo "usage: $0 <show|apply|clear> --interface IFACE [--delay MS] [--jitter MS] [--loss PERCENT|ge:P:R] [--rate RATE] [--queue-ms MS] [--execute]" >&2
  exit 2
}

[ "$#" -ge 1 ] || usage
action=$1
shift
interface=
delay_ms=0
jitter_ms=0
loss=0
rate=
queue_ms=200
execute=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --interface) interface=$2; shift 2 ;;
    --delay) delay_ms=$2; shift 2 ;;
    --jitter) jitter_ms=$2; shift 2 ;;
    --loss) loss=$2; shift 2 ;;
    --rate) rate=$2; shift 2 ;;
    --queue-ms) queue_ms=$2; shift 2 ;;
    --execute) execute=1; shift ;;
    *) usage ;;
  esac
done

[ -n "$interface" ] || usage
case "$interface" in
  *[!A-Za-z0-9_.-]*|-*) echo "invalid interface name" >&2; exit 2 ;;
esac
percentage() {
  awk -v value="$1" 'BEGIN { exit !(value ~ /^[0-9]+([.][0-9]+)?$/ && value >= 0 && value <= 100) }'
}
case "$interface" in
  lo|lo0|en0|eth0)
    echo "refusing broad/default interface '$interface'; use a dedicated namespace/veth interface" >&2
    exit 2
    ;;
esac
for value in "$delay_ms" "$jitter_ms" "$queue_ms"; do
  case "$value" in
    ''|*[!0-9]*) echo "delay, jitter and queue-ms must be unsigned integers" >&2; exit 2 ;;
  esac
done
[ "$rate" != "none" ] || rate=

# Random loss is "PERCENT"; bursty loss is "ge:P:R", the Gilbert-Elliott
# good->bad (P) and bad->good (R) transition percentages.
case "$loss" in
  ge:*:*)
    ge_p=${loss#ge:}
    ge_r=${ge_p#*:}
    ge_p=${ge_p%%:*}
    percentage "$ge_p" && percentage "$ge_r" || {
      echo "invalid Gilbert-Elliott loss '$loss'" >&2; exit 2;
    }
    loss_args="loss gemodel ${ge_p}% ${ge_r}%"
    ;;
  ''|*[!0-9.]*) echo "invalid loss '$loss'" >&2; exit 2 ;;
  *) percentage "$loss" || { echo "loss must be between 0 and 100" >&2; exit 2; }
     loss_args="loss ${loss}%" ;;
esac

# netem's default 1000-packet limit turns a rate cap into seconds of
# bufferbloat. Size the queue to hold the delayed packets plus queue_ms of
# backlog at the shaped rate, so the bottleneck drops like a real one.
limit_args=
if [ -n "$rate" ]; then
  limit=$(printf '%s\n' "$rate" | awk -v window_ms="$((delay_ms + jitter_ms + queue_ms))" '
    {
      if (match($0, /^[0-9]+(\.[0-9]+)?/) == 0) exit 1
      value = substr($0, 1, RLENGTH)
      if (value <= 0) exit 1
      unit = tolower(substr($0, RLENGTH + 1))
      if (unit == "bit") scale = 1
      else if (unit == "kbit") scale = 1000
      else if (unit == "mbit") scale = 1000000
      else if (unit == "gbit") scale = 1000000000
      else exit 1
      packets = int(value * scale / 8 * window_ms / 1000 / 1200) + 1
      print (packets < 16 ? 16 : packets)
    }') || { echo "invalid rate '$rate'; use bit, kbit, mbit or gbit" >&2; exit 2; }
  limit_args="rate $rate limit $limit"
fi

case "$action" in
  show) command="tc qdisc show dev $interface" ;;
  clear) command="tc qdisc del dev $interface root" ;;
  apply) command="tc qdisc replace dev $interface root netem delay ${delay_ms}ms ${jitter_ms}ms $loss_args $limit_args" ;;
  *) usage ;;
esac

if [ "$execute" != "1" ]; then
  echo "dry-run: $command"
  echo "add --execute only inside a dedicated Linux network namespace or veth test path"
  exit 0
fi

[ "$(uname -s)" = "Linux" ] || { echo "tc netem execution requires Linux" >&2; exit 1; }
command -v tc >/dev/null 2>&1 || { echo "tc is not installed" >&2; exit 1; }

# Every component above is validated, so word splitting is intentional.
# shellcheck disable=SC2086
$command
