#!/usr/bin/env python3
"""Shape QUIC on loopback inside a private user/network namespace only."""
import argparse
import math
import os
from pathlib import Path
import subprocess

PROFILES = {
    'clear': ({}, {}),
    'rate800': ({'rate': 800, 'delay': 20}, {'rate': 4000, 'delay': 20}),
    'rate400': ({'rate': 400, 'delay': 20}, {'rate': 4000, 'delay': 20}),
    'loss3': ({'loss': '3%', 'delay': 20}, {'loss': '3%', 'delay': 20}),
    'burst': ({'burst': True, 'delay': 20}, {'burst': True, 'delay': 20}),
    'blackout': ({'loss': '100%'}, {'loss': '100%'}),
    'highrtt': ({'delay': 150}, {'delay': 150}),
    'downlink400': ({}, {'rate': 400, 'delay': 20}),
}


def netem_options(profile):
    # Include propagation delay in the queue allowance, without the default
    # thousand-packet queue turning a 400k path into seconds of buffering.
    limit = max(4, math.ceil(profile['rate'] * (200 + profile.get('delay', 0)) / 8 / 1200)) if profile.get('rate') else 256
    options = ['netem', 'limit', str(limit)]
    if profile.get('delay'):
        options += ['delay', f"{profile['delay']}ms"]
    if profile.get('loss'):
        options += ['loss', profile['loss']]
    if profile.get('burst'):
        options += ['loss', 'gemodel', '8%', '50%', '100%', '0%']
    if profile.get('rate'):
        options += ['rate', f"{profile['rate']}kbit"]
    return options


def watcher_ports(config):
    """Resolve the primary viewer's UDP sockets; extra viewers keep their path."""
    config = str(config.resolve())
    inodes = set()
    for process in Path('/proc').iterdir():
        if not process.name.isdigit():
            continue
        try:
            command = (process / 'cmdline').read_bytes().split(b'\0')
            if b'--config' not in command or os.fsencode(config) not in command:
                continue
            for descriptor in (process / 'fd').iterdir():
                target = os.readlink(descriptor)
                if target.startswith('socket:['):
                    inodes.add(target[8:-1])
        except (OSError, PermissionError):
            continue
    ports = set()
    for table in ('udp', 'udp6'):
        for line in (Path('/proc/net') / table).read_text().splitlines()[1:]:
            fields = line.split()
            if fields[9] in inodes:
                ports.add(int(fields[1].split(':')[1], 16))
    if not ports:
        raise RuntimeError('primary watcher UDP ports not found; refusing broad downlink shaping')
    return sorted(ports)


def run_tc(*arguments):
    subprocess.run(['tc', *arguments], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['setup', 'apply', 'clear'])
    parser.add_argument('--scenario', choices=PROFILES, default='clear')
    target = parser.add_mutually_exclusive_group()
    target.add_argument('--watch-config', type=Path)
    target.add_argument('--viewer-address', choices=['127.0.0.2'])
    parser.add_argument('--parent-netns', required=True)
    args = parser.parse_args()
    mapping = [line.split() for line in Path('/proc/self/uid_map').read_text().splitlines()]
    private_user = len(mapping) == 1 and mapping[0][0] == '0' and mapping[0][2] == '1'
    if os.getuid() != 0 or not private_user or os.readlink('/proc/self/ns/net') == args.parent_netns:
        parser.error('requires a private user/network namespace; host network is never modified')
    if args.action == 'setup':
        subprocess.run(['ip', 'link', 'set', 'lo', 'up'], check=True)
        subprocess.run(['ip', 'link', 'set', 'lo', 'mtu', '1500'], check=True)
        # Loopback UDP GSO can make one queued skb contain many QUIC packets;
        # disable it here so the netem packet limit reflects a normal link.
        subprocess.run(['ethtool', '-K', 'lo', 'tx-udp-segmentation', 'off'], check=True)
        run_tc('qdisc', 'add', 'dev', 'lo', 'root', 'handle', '1:', 'prio', 'bands', '3',
               'priomap', *(['0'] * 16))
    else:
        print('qdisc statistics before reconfiguration:', flush=True)
        subprocess.run(['tc', '-s', 'qdisc', 'show', 'dev', 'lo'], check=True)
        run_tc('filter', 'del', 'dev', 'lo', 'parent', '1:')
    scenario = args.scenario if args.action == 'apply' else 'clear'
    up, down = PROFILES[scenario]
    for band, handle, profile in [('1:2', '20:', up), ('1:3', '30:', down)]:
        # `replace netem limit ...` keeps omitted delay/loss/rate settings.
        # Recreate it so clear really clears all parameters and queued packets.
        subprocess.run(['tc', 'qdisc', 'del', 'dev', 'lo', 'parent', band],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        run_tc('qdisc', 'add', 'dev', 'lo', 'parent', band, 'handle', handle, *netem_options(profile))
    run_tc('filter', 'add', 'dev', 'lo', 'protocol', 'ip', 'parent', '1:', 'prio', '10',
           'flower', 'ip_proto', 'udp', 'dst_port', '4443', 'flowid', '1:2')
    if scenario == 'downlink400':
        if not args.watch_config and not args.viewer_address:
            parser.error('downlink400 requires --watch-config or --viewer-address for endpoint isolation')
        if args.viewer_address:
            run_tc('filter', 'add', 'dev', 'lo', 'protocol', 'ip', 'parent', '1:', 'prio', '20',
                   'flower', 'ip_proto', 'udp', 'src_ip', args.viewer_address, 'src_port', '4443', 'flowid', '1:3')
            print('shaped primary viewer relay address:', args.viewer_address, flush=True)
        else:
            ports = watcher_ports(args.watch_config)
            for port in ports:
                run_tc('filter', 'add', 'dev', 'lo', 'protocol', 'ip', 'parent', '1:', 'prio', '20',
                       'flower', 'ip_proto', 'udp', 'src_port', '4443', 'dst_port', str(port), 'flowid', '1:3')
            print('shaped primary watcher ports:', ports, flush=True)
    else:
        run_tc('filter', 'add', 'dev', 'lo', 'protocol', 'ip', 'parent', '1:', 'prio', '20',
               'flower', 'ip_proto', 'udp', 'src_port', '4443', 'flowid', '1:3')
    subprocess.run(['tc', '-s', 'qdisc', 'show', 'dev', 'lo'], check=True)


if __name__ == '__main__':
    main()
