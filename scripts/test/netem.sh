#!/bin/sh
set -eu

usage() {
  echo "usage: $0 <show|apply|clear> --interface IFACE [--delay MS] [--jitter MS] [--loss PERCENT] [--rate RATE] [--execute]" >&2
  exit 2
}

[ "$#" -ge 1 ] || usage
action=$1
shift
interface=
delay_ms=0
jitter_ms=0
loss_percent=0
rate=
execute=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --interface) interface=$2; shift 2 ;;
    --delay) delay_ms=$2; shift 2 ;;
    --jitter) jitter_ms=$2; shift 2 ;;
    --loss) loss_percent=$2; shift 2 ;;
    --rate) rate=$2; shift 2 ;;
    --execute) execute=1; shift ;;
    *) usage ;;
  esac
done

[ -n "$interface" ] || usage
case "$interface" in
  lo|lo0|en0|eth0)
    echo "refusing broad/default interface '$interface'; use a dedicated namespace/veth interface" >&2
    exit 2
    ;;
esac

case "$action" in
  show) command="tc qdisc show dev $interface" ;;
  clear) command="tc qdisc del dev $interface root" ;;
  apply)
    command="tc qdisc replace dev $interface root netem delay ${delay_ms}ms ${jitter_ms}ms loss ${loss_percent}%"
    [ -z "$rate" ] || command="$command rate $rate"
    ;;
  *) usage ;;
esac

if [ "$execute" != "1" ]; then
  echo "dry-run: $command"
  echo "add --execute only inside a dedicated Linux network namespace or veth test path"
  exit 0
fi

[ "$(uname -s)" = "Linux" ] || { echo "tc netem execution requires Linux" >&2; exit 1; }
command -v tc >/dev/null 2>&1 || { echo "tc is not installed" >&2; exit 1; }

case "$action" in
  show) tc qdisc show dev "$interface" ;;
  clear) tc qdisc del dev "$interface" root ;;
  apply)
    if [ -n "$rate" ]; then
      tc qdisc replace dev "$interface" root netem delay "${delay_ms}ms" "${jitter_ms}ms" loss "${loss_percent}%" rate "$rate"
    else
      tc qdisc replace dev "$interface" root netem delay "${delay_ms}ms" "${jitter_ms}ms" loss "${loss_percent}%"
    fi
    ;;
esac
