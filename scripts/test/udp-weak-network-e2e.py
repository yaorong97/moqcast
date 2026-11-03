#!/usr/bin/env python3
"""Run an isolated local Native/Relay/Signaling stack through the UDP test proxy."""
import argparse
import importlib.util
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('native_driver', ROOT / 'scripts/test/latency-e2e-native.py')
native = importlib.util.module_from_spec(spec)
spec.loader.exec_module(native)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, default=ROOT / 'target/debug')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--scenario', choices=['rate800', 'rate400', 'loss3', 'burst', 'blackout', 'highrtt', 'downlink400'], required=True)
    parser.add_argument('--mode', choices=['shadow', 'enforced'], default='enforced')
    parser.add_argument('--warmup', type=int, default=5)
    parser.add_argument('--weak', type=int, default=10)
    parser.add_argument('--recovery', type=int, default=10)
    args = parser.parse_args()
    output, binaries = args.output.resolve(), args.bin_dir.resolve()
    output.mkdir(parents=True, exist_ok=False)
    processes, logs = [], []
    env = dict(os.environ)
    # The test stack must not inherit production endpoint/auth configuration.
    for key in list(env):
        if key.startswith('MOQCAST_'):
            del env[key]
    env.update(MOQCAST_MEDIA_ENDPOINT='https://127.0.0.1:4445/moq',
               MOQCAST_MEDIA_CERTIFICATE_HASH_ENABLED='false',
               MOQCAST_RELAY_CERT_PEM=str(output / 'relay.cert.pem'),
               MOQCAST_RELAY_KEY_PEM=str(output / 'relay.key.pem'))
    proxy = ROOT / 'scripts/test/udp-impairment-proxy.py'
    try:
        for name, command in [
            ('relay', [str(binaries / 'moqcast-relay-node')]),
            ('signaling', [str(binaries / 'moqcast-signaling-server')]),
            ('proxy', [sys.executable, str(proxy)]),
        ]:
            log = (output / f'{name}.log').open('w')
            logs.append(log)
            processes.append(subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=log, start_new_session=True))
        for _ in range(50):
            if any(p.poll() is not None for p in processes):
                raise RuntimeError('test service exited; inspect service logs')
            try:
                with urllib.request.urlopen('http://127.0.0.1:4444/stats', timeout=.2):
                    pass
                import socket
                with socket.create_connection(('127.0.0.1', 8080), timeout=.2):
                    pass
                with socket.create_connection(('127.0.0.1', 4446), timeout=.2) as control:
                    control.sendall(b'stats\n')
                    control.recv(4096)
                break
            except OSError:
                time.sleep(.1)
        else:
            raise RuntimeError('relay startup timeout')
        # Safe shell quoting is necessary because the native driver accepts hooks.
        import shlex
        control = shlex.join([sys.executable, str(proxy), '--profile'])
        env.update(MOQCAST_PUBLISH_BIN=str(binaries / 'moqcast-publish'),
                   MOQCAST_WATCH_BIN=str(binaries / 'moqcast-watch'),
                   MOQCAST_LATENCY_OUTPUT_DIR=str(output / 'run'),
                   MOQCAST_NATIVE_WARMUP_S=str(args.warmup),
                   MOQCAST_NATIVE_RECOVERY_S=str(args.recovery),
                   MOQCAST_LATENCY_WEAK_DURATION_MS=str(args.weak * 1000),
                   MOQCAST_RATE_CONTROL_MODE=args.mode,
                   MOQCAST_NATIVE_PUBLISHER_STARTUP_S='1',
                   MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS='8000' if args.scenario == 'blackout' else '3000',
                   MOQCAST_NATIVE_EXTRA_WATCHERS='1' if args.scenario == 'downlink400' else '0',
                   MOQCAST_WEAK_SCENARIO_NAME='udp-proxy-' + args.scenario,
                   MOQCAST_WEAK_APPLY_COMMAND=control + ' ' + args.scenario,
                   MOQCAST_WEAK_CLEAR_COMMAND=control + ' clear')
        result = subprocess.call([sys.executable, str(ROOT / 'scripts/test/latency-e2e-native.py')], cwd=ROOT, env=env)
        with (output / 'proxy-stats.json').open('w') as stream:
            subprocess.run([sys.executable, str(proxy), '--profile', 'stats'], stdout=stream, check=True)
        return result
    finally:
        for process in reversed(processes):
            native.stop(process)
        for log in logs:
            log.close()


if __name__ == '__main__':
    def terminate(signum, frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, terminate)
    sys.exit(main())
