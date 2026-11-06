#!/usr/bin/env python3
"""Run a local Native or Chromium media stack through UDP proxy or private netem."""
import argparse
import importlib.util
import os
from pathlib import Path
import signal
import shutil
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location('native_driver', ROOT / 'scripts/test/runners/latency-e2e-native.py')
native = importlib.util.module_from_spec(spec)
spec.loader.exec_module(native)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, default=ROOT / 'target/debug')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--scenario', choices=['clear', 'rate800', 'rate400', 'loss3', 'burst', 'blackout', 'highrtt', 'downlink400'], required=True)
    parser.add_argument('--client', choices=['native', 'web'], default='native')
    parser.add_argument('--backend', choices=['udp', 'netem'], default='udp')
    parser.add_argument('--in-netns', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--parent-netns', help=argparse.SUPPRESS)
    parser.add_argument('--chromium', default=shutil.which('google-chrome') or shutil.which('chromium'))
    parser.add_argument('--video-mode', choices=['stream_first', 'datagram_first'], default='stream_first')
    parser.add_argument('--video-file', type=Path, help='Y4M clip for Chromium fake-camera capture')
    parser.add_argument('--real-camera', action='store_true', help='use physical camera (and Web microphone)')
    parser.add_argument('--check-uplink', action='store_true', help='validate weak-phase Web playback under 400/800kbps uplink')
    parser.add_argument('--mode', choices=['shadow', 'enforced'], default='enforced')
    parser.add_argument('--warmup', type=int, default=5)
    parser.add_argument('--weak', type=int, default=10)
    parser.add_argument('--recovery', type=int, default=10)
    args = parser.parse_args()
    if args.real_camera and args.video_file:
        parser.error('--real-camera cannot be combined with --video-file')
    if args.check_uplink and (args.client != 'web' or args.scenario not in ('rate400', 'rate800')):
        parser.error('--check-uplink requires web and rate400/rate800')
    if min(args.warmup, args.weak, args.recovery) <= 0:
        parser.error('phase lengths must be positive')
    if args.video_file and (args.client != 'web' or not args.video_file.is_file()):
        parser.error('--video-file requires web and an existing Y4M clip')
    if args.client == 'web' and args.scenario == 'downlink400':
        if args.backend != 'netem':
            parser.error('web downlink400 requires netem for per-browser endpoint isolation')
    if args.backend == 'netem' and not args.in_netns:
        return subprocess.call(['unshare', '--user', '--map-root-user', '--net', sys.executable,
                                str(Path(__file__).resolve()), *sys.argv[1:], '--in-netns',
                                '--parent-netns', os.readlink('/proc/self/ns/net')], cwd=ROOT)
    output, binaries = args.output.resolve(), args.bin_dir.resolve()
    output.mkdir(parents=True, exist_ok=False)
    processes, logs = [], []
    env = dict(os.environ)
    # The test stack must not inherit production endpoint/auth configuration.
    for key in list(env):
        if key.startswith('MOQCAST_') or key in ('PUBLISH_CONFIG', 'WATCH_CONFIG'):
            del env[key]
    env.update(MOQCAST_MEDIA_ENDPOINT='https://127.0.0.1:4445/moq',
               MOQCAST_WEB_ORIGIN='http://127.0.0.1:5173',
               MOQCAST_MEDIA_CERTIFICATE_HASH_ENABLED='true' if args.client == 'web' else 'false',
               MOQCAST_MEDIA_CERT_PEM=str(output / 'relay.cert.pem'),
               MOQCAST_RELAY_CERT_PEM=str(output / 'relay.cert.pem'),
               MOQCAST_RELAY_KEY_PEM=str(output / 'relay.key.pem'))
    proxy = ROOT / 'scripts/test/weak-network/udp-impairment-proxy.py'
    netem = ROOT / 'scripts/test/weak-network/local-netem.py'
    try:
        if args.backend == 'netem':
            subprocess.run([sys.executable, str(netem), 'setup', '--parent-netns', args.parent_netns], check=True)
            env['MOQCAST_MEDIA_ENDPOINT'] = 'https://127.0.0.1:4443/moq'
            if args.client == 'web' and args.scenario == 'downlink400':
                # The private namespace has loopback only. Serve both .1
                # (publisher/healthy viewer) and .2 (shaped viewer).
                env['MOQCAST_RELAY_ADDR'] = '0.0.0.0:4443'
        services = [
            ('relay', [str(binaries / 'moqcast-relay-node')]),
            ('signaling', [str(binaries / 'moqcast-signaling-server')]),
        ]
        if args.backend == 'udp':
            services.append(('proxy', [sys.executable, str(proxy)]))
        if args.client == 'web':
            services.append(('web', ['npm', 'run', 'dev', '--workspace', 'apps/web-demo', '--', '--strictPort']))
        for name, command in services:
            if name == 'signaling' and args.client == 'web':
                # Hash advertisement needs the certificate minted by Relay.
                for _ in range(50):
                    if (output / 'relay.cert.pem').exists():
                        break
                    if processes[0].poll() is not None:
                        raise RuntimeError('relay exited before certificate creation')
                    time.sleep(.1)
                else:
                    raise RuntimeError('relay certificate creation timed out')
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
                if args.backend == 'udp':
                    with socket.create_connection(('127.0.0.1', 4446), timeout=.2) as control:
                        control.sendall(b'stats\n')
                        control.recv(4096)
                if args.client == 'web':
                    with urllib.request.urlopen('http://127.0.0.1:5173/', timeout=.2):
                        pass
                break
            except OSError:
                time.sleep(.1)
        else:
            raise RuntimeError('relay startup timeout')
        # Safe shell quoting is necessary because the native driver accepts hooks.
        import shlex
        control = shlex.join([sys.executable, str(proxy), '--profile'])
        apply = control + ' ' + args.scenario
        clear = control + ' clear'
        if args.backend == 'netem':
            apply = shlex.join([sys.executable, str(netem), 'apply', '--scenario', args.scenario,
                                '--parent-netns', args.parent_netns,
                                '--viewer-address' if args.client == 'web' else '--watch-config',
                                '127.0.0.2' if args.client == 'web' else str(output / 'run/watch.toml')])
            clear = shlex.join([sys.executable, str(netem), 'clear', '--parent-netns', args.parent_netns])
        env.update(MOQCAST_PUBLISH_BIN=str(binaries / 'moqcast-publish'),
                   MOQCAST_WATCH_BIN=str(binaries / 'moqcast-watch'),
                   MOQCAST_LATENCY_OUTPUT_DIR=str(output / 'run'),
                   MOQCAST_NATIVE_WARMUP_S=str(args.warmup),
                   MOQCAST_NATIVE_RECOVERY_S=str(args.recovery),
                   MOQCAST_LATENCY_WEAK_DURATION_MS=str(args.weak * 1000),
                   MOQCAST_RATE_CONTROL_MODE=args.mode,
                   MOQCAST_VIDEO_DELTA_MODE=args.video_mode,
                   MOQCAST_NATIVE_PUBLISHER_STARTUP_S='1',
                   MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS='8000' if args.scenario == 'blackout' else '3000',
                   MOQCAST_NATIVE_EXTRA_WATCHERS='1' if args.scenario == 'downlink400' else '0',
                   MOQCAST_WEAK_SCENARIO_NAME=args.backend + '-' + args.scenario,
                   MOQCAST_WEAK_APPLY_COMMAND=apply,
                   MOQCAST_WEAK_CLEAR_COMMAND=clear)
        if args.client == 'native' and args.real_camera:
            config = (ROOT / 'scripts/test/runners/native-config/publish.toml').read_text()
            config = native.override_config(config, 'video.source', 'factory', 'v4l2src')
            # Testsrc-only properties are invalid for v4l2src.
            start = config.index('[video.source.properties]')
            end = config.index('[video.encoding]', start)
            config = config[:start] + '[video.source.properties]\ndevice = \"/dev/video0\"\n\n' + config[end:]
            config = native.override_config(config, 'video.encoding', 'width', 1280)
            config = native.override_config(config, 'video.encoding', 'height', 720)
            config = native.override_config(config, 'video.encoding', 'bitrate_bps', 1000000)
            camera_config = output / 'camera-publish.toml'
            camera_config.write_text(config)
            env['PUBLISH_CONFIG'] = str(camera_config)
        if args.client == 'web':
            env.update(MOQCAST_WEB_URL='http://127.0.0.1:5173/',
                       MOQCAST_E2E_REAL_CAMERA='1' if args.real_camera else '0',
                       MOQCAST_E2E_CHECK_UPLINK='1' if args.check_uplink else '0',
                       MOQCAST_E2E_SIGNALING_BASE_URL='http://127.0.0.1:8080',
                       MOQCAST_E2E_SIGNALING_WS_URL='ws://127.0.0.1:8080/v1/ws',
                       MOQCAST_E2E_RELAY_STATS_URL='http://127.0.0.1:4444/stats',
                       MOQCAST_E2E_REQUIRE_AUDIO='1',
                       MOQCAST_E2E_HEALTHY_VIEWER='1' if args.scenario == 'downlink400' else '0',
                       MOQCAST_E2E_SLOW_RELAY_ADDRESS='127.0.0.2' if args.scenario == 'downlink400' else '',
                       MOQCAST_LATENCY_WARMUP_SAMPLES=str(args.warmup * 30),
                       MOQCAST_LATENCY_SAMPLES='150',
                       MOQCAST_LATENCY_RECOVERY_SAMPLES=str(args.recovery * 30),
                       MOQCAST_LATENCY_RECOVERY_DURATION_MS=str(args.recovery * 1000),
                       MOQCAST_LATENCY_MAX_RECOVERY_MS='8000' if args.scenario == 'blackout' else '3000',
                       MOQCAST_LATENCY_TIMEOUT_MS=str(max(120000, (args.warmup + args.weak + args.recovery) * 3000)))
            if args.chromium:
                env['MOQCAST_CHROMIUM_EXECUTABLE_PATH'] = args.chromium
            if args.video_file:
                env['MOQCAST_E2E_VIDEO_FILE'] = str(args.video_file.resolve())
            command = ['node', str(ROOT / 'apps/web-demo/test/e2e/latency-e2e.mjs')]
        else:
            command = [sys.executable, str(ROOT / 'scripts/test/runners/latency-e2e-native.py')]
        result = subprocess.call(command, cwd=ROOT, env=env)
        with (output / ('proxy-stats.json' if args.backend == 'udp' else 'netem-stats.txt')).open('w') as stream:
            command = [sys.executable, str(proxy), '--profile', 'stats'] if args.backend == 'udp' else ['tc', '-s', 'qdisc', 'show', 'dev', 'lo']
            subprocess.run(command, stdout=stream, check=True)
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
