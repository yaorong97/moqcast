#!/usr/bin/env python3
"""Unified local test entry point; delegates to the component tests and existing drivers."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import runpy
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
TEST_ROOT = ROOT / 'tests'
QUICK = ['infra', 'rust', 'web']
ALL = QUICK + ['cli', 'android', 'relay', 'e2e-native', 'e2e-web', 'weak-native', 'weak-web']
CHOICES = ['quick', 'all', 'check', 'e2e', 'weak', *ALL]


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument('suites', nargs='*', choices=sorted(set(CHOICES)),
                        help='default: quick; all requires the complete Linux toolchain')
    result.add_argument('--client', choices=['native', 'web'], default='web',
                        help='client used by the e2e/weak aliases (default: web)')
    result.add_argument('--backend', choices=['udp', 'netem'], default='udp')
    result.add_argument('--chromium', type=Path, help='use an installed Chromium instead of downloading one')
    result.add_argument('--repeats', type=int, default=1, help='weak-network repeats per scenario')
    result.add_argument('--duration', type=int, default=10, help='seconds per small Relay benchmark')
    result.add_argument('--output', type=Path, help='new report directory (default: unique directory under .test/)')
    result.add_argument('--dry-run', action='store_true', help='show suites without running commands or creating files')
    return result


def expand_suites(names, client):
    suites = []
    for name in names or ['quick']:
        expanded = {'quick': QUICK, 'all': ALL, 'e2e': [f'e2e-{client}'],
                    'weak': [f'weak-{client}']}.get(name, [name])
        for suite in expanded:
            if suite not in suites:
                suites.append(suite)
    return suites


def preflight(suites, args):
    media = any(name.startswith(('e2e-', 'weak-')) for name in suites)
    if sys.platform != 'linux' and (any(name.endswith('-native') for name in suites)
                                    or (media and args.backend == 'netem')):
        raise ValueError('Native media and netem suites require Linux; use quick or select supported suites explicitly')
    needed = {'sh'}
    if any(name != 'infra' and name != 'android' for name in suites):
        needed.add('cargo')
    if any(name in ('web', 'check') or name.endswith('-web') for name in suites):
        needed.update(['node', 'npm'])
    if 'android' in suites:
        needed.add(os.environ.get('GRADLE', 'gradle'))
    if media and args.backend == 'netem':
        needed.update(['unshare', 'ip', 'tc', 'ethtool'])
    missing = sorted(name for name in needed if not shutil.which(name))
    if missing:
        raise ValueError('missing tools: ' + ', '.join(missing) + '; see tests/README.md')
    if args.chromium and not args.chromium.is_file():
        raise ValueError(f'Chromium executable not found: {args.chromium}')


def stop(process):
    # Drivers start their own children; signal the complete process group.
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGKILL):
        if process.poll() is not None:
            return
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            return
        try:
            process.wait(timeout=10 if sig == signal.SIGINT else 3)
            return
        except subprocess.TimeoutExpired:
            pass
    raise RuntimeError(f'could not stop process {process.pid}')


class Runner:
    def __init__(self, args, output):
        self.args, self.output = args, output
        self.ready = set()
        self.env = dict(os.environ)
        self.bin_dir = Path(self.env.get('CARGO_TARGET_DIR', ROOT / 'target'))
        if not self.bin_dir.is_absolute():
            self.bin_dir = ROOT / self.bin_dir
        self.bin_dir = self.bin_dir / self.env.get('CARGO_BUILD_TARGET', '') / 'debug'
        self.release_dir = self.bin_dir.parent / 'release'
        self.log = None

    def command(self, command, env=None):
        command = [str(value) for value in command]
        line = '$ ' + shlex.join(command)
        print(line, flush=True)
        self.log.write(line + '\n')
        self.log.flush()
        process = subprocess.Popen(command, cwd=ROOT, env=env if env is not None else self.env,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   text=True, start_new_session=True)
        try:
            for line in process.stdout:
                print(line, end='', flush=True)
                self.log.write(line)
                self.log.flush()
            if process.wait():
                raise RuntimeError(f'command exited {process.returncode}: {shlex.join(command)}')
        finally:
            stop(process)
            process.stdout.close()

    def prepare(self, kind):
        if kind in self.ready:
            return
        if kind == 'web':
            self.command(['npm', 'ci'])
            self.command(['npm', 'run', 'generate:protocol'])
        elif kind == 'browser':
            self.prepare('web')
            if self.args.chromium:
                self.chromium = str(self.args.chromium.resolve())
            else:
                self.command(['npm', 'exec', '--workspace', '@moqcast/web-demo', '--',
                              'playwright', 'install', 'chromium'])
                self.chromium = subprocess.check_output(
                    ['node', '--input-type=module', '-e',
                     'import {chromium} from "playwright"; process.stdout.write(chromium.executablePath())'],
                    cwd=ROOT, env=self.env, text=True).strip()
        elif kind == 'cli-env' and sys.platform == 'darwin':
            # Reuse the official SDK setup when Homebrew/pkg-config is unavailable.
            pkg_config = self.env.get('PKG_CONFIG', 'pkg-config')
            available = shutil.which(pkg_config) and subprocess.run(
                [pkg_config, '--exists', 'gstreamer-1.0 >= 1.22', 'gstreamer-app-1.0'],
                env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
            if self.env.get('GSTREAMER_ROOT') or not available:
                data = subprocess.check_output(
                    ['sh', '-c', '. ./macos-env.sh && exec "$1" -c "$2"', 'moqcast-test-env',
                     sys.executable, 'import json, os; print(json.dumps(dict(os.environ)))'],
                    cwd=ROOT, env=self.env, text=True)
                self.env = json.loads(data)
        elif kind == 'media':
            self.prepare('cli-env')
            self.command(['cargo', 'build', '--locked', '-p', 'moqcast-cli',
                          '-p', 'moqcast-relay', '-p', 'moqcast-signaling', '--bins'])
        elif kind == 'relay-services':
            self.command(['cargo', 'build', '--locked', '-p', 'moqcast-relay',
                          '-p', 'moqcast-signaling', '--bins'])
        elif kind == 'relay':
            self.command(['cargo', 'build', '--locked', '--release', '-p', 'moqcast-relay',
                          '-p', 'moqcast-relay-bench', '--bins'])
        elif kind != 'cli-env':
            raise ValueError(f'unknown preparation: {kind}')
        self.ready.add(kind)

    @contextmanager
    def relay(self, output):
        env = {key: value for key, value in self.env.items() if not key.startswith('MOQCAST_')}
        # Dedicated loopback ports and certificates keep this separate from a running deployment.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp, socket.socket() as tcp:
            udp.bind(('127.0.0.1', 0))
            tcp.bind(('127.0.0.1', 0))
            media_port, stats_port = udp.getsockname()[1], tcp.getsockname()[1]
        with (output / 'relay.log').open('w') as log:
            process = subprocess.Popen([
                str(self.release_dir / 'moqcast-relay-node'), '--addr', f'127.0.0.1:{media_port}',
                '--stats-addr', f'127.0.0.1:{stats_port}', '--cert-pem', str(output / 'relay.cert.pem'),
                '--key-pem', str(output / 'relay.key.pem')], cwd=ROOT, env=env,
                stdout=log, stderr=log, start_new_session=True)
            try:
                for _ in range(100):
                    if process.poll() is not None:
                        raise RuntimeError('Relay exited; inspect relay/relay.log')
                    try:
                        with urllib.request.urlopen(f'http://127.0.0.1:{stats_port}/stats', timeout=.2):
                            break
                    except OSError:
                        time.sleep(.1)
                else:
                    raise RuntimeError('Relay startup timed out; inspect relay/relay.log')
                yield f'https://127.0.0.1:{media_port}/moq', env
            finally:
                stop(process)

    def run_suite(self, suite):
        if suite == 'infra':
            self.command(['sh', TEST_ROOT / 'runners/test-infra.sh'])
        elif suite == 'rust':
            self.command(['cargo', 'test', '--locked', '--workspace', '--exclude', 'moqcast-cli'])
        elif suite == 'web':
            self.prepare('web')
            self.command(['npm', 'run', 'build:web'])
            self.command(['npm', 'run', 'test', '--workspaces', '--if-present'])
        elif suite == 'cli':
            self.prepare('cli-env')
            self.command(['cargo', 'test', '--locked', '-p', 'moqcast-cli'])
        elif suite == 'android':
            self.command([os.environ.get('GRADLE', 'gradle'), '-p', 'apps/android',
                          ':moqcast-sdk:testDebugUnitTest', '-x', 'buildAndroidNative', '--no-daemon'])
        elif suite == 'check':
            self.command(['sh', ROOT / 'scripts/ci/check.sh'])
        elif suite.startswith(('e2e-', 'weak-')):
            client = suite.split('-', 1)[1]
            self.prepare('media' if client == 'native' else 'relay-services')
            if client == 'web':
                self.prepare('browser')
            common = ['--client', client, '--backend', self.args.backend,
                      '--bin-dir', self.bin_dir,
                      '--output', self.output / suite]
            if client == 'web':
                common += ['--chromium', self.chromium]
            if suite.startswith('e2e-'):
                self.command([sys.executable, TEST_ROOT / 'weak-network/udp-weak-network-e2e.py',
                              '--scenario', 'clear', *common])
            else:
                # Reuse the matrix's scenario inventory; Web UDP cannot isolate one slow viewer.
                scenarios = runpy.run_path(str(TEST_ROOT / 'weak-network/weak-network-matrix.py'))['SCENARIOS']
                if client == 'web' and self.args.backend == 'udp':
                    scenarios = [name for name in scenarios if name != 'downlink400']
                self.command([sys.executable, TEST_ROOT / 'weak-network/weak-network-matrix.py',
                              '--scenarios', *scenarios, '--repeats', self.args.repeats, *common])
        elif suite == 'relay':
            self.prepare('relay')
            output = self.output / 'relay'
            output.mkdir()
            with self.relay(output) as (url, env):
                self.command([self.release_dir / 'moqt-interop', '--relay', url, '--insecure'], env)
                self.command([self.release_dir / 'relay-queue-bench', '--duration-seconds', self.args.duration,
                              '--subscribers', 10, '--output', output / 'queue.json'], env)
                self.command([self.release_dir / 'relay-e2e-bench', '--relay', url, '--insecure',
                              '--duration-seconds', self.args.duration, '--subscribers', 3,
                              '--output', output / 'quic.json'], env)
        else:
            raise ValueError(f'unknown suite: {suite}')

    def run(self, suites):
        report = {'suites': [], 'complete': False, 'passed': False}
        path = self.output / 'summary.json'
        try:
            for suite in suites:
                started = time.monotonic()
                result = {'suite': suite, 'status': 'FAIL', 'log': f'{suite}.log'}
                report['suites'].append(result)
                print(f'\n=== {suite} ===', flush=True)
                try:
                    with (self.output / result['log']).open('w') as self.log:
                        self.run_suite(suite)
                    result['status'] = 'PASS'
                except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                    result['error'] = str(error)
                    print(f'FAIL {suite}: {error}', flush=True)
                except KeyboardInterrupt:
                    result['error'] = 'interrupted'
                    raise
                finally:
                    result['seconds'] = round(time.monotonic() - started, 3)
                    path.write_text(json.dumps(report, indent=2) + '\n')
            report['complete'] = True
            report['passed'] = all(row['status'] == 'PASS' for row in report['suites'])
        except KeyboardInterrupt:
            print('\nInterrupted; partial results preserved.', flush=True)
        finally:
            path.write_text(json.dumps(report, indent=2) + '\n')
            for row in report['suites']:
                print(f"{row['status']:4} {row['suite']} ({row['seconds']}s)")
            print(f'Report: {path}', flush=True)
        return 0 if report['complete'] and report['passed'] else 1


def main(argv=None):
    cli = parser()
    args = cli.parse_args(argv)
    if min(args.repeats, args.duration) <= 0:
        cli.error('--repeats and --duration must be positive')
    suites = expand_suites(args.suites, args.client)
    print('Suites: ' + ' -> '.join(suites), flush=True)
    if args.dry_run:
        return 0
    try:
        preflight(suites, args)
        if args.output:
            output = args.output.resolve()
            output.mkdir(parents=True, exist_ok=False)
        else:
            (ROOT / '.test').mkdir(exist_ok=True)
            stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
            output = Path(tempfile.mkdtemp(prefix=f'suite-{stamp}-', dir=ROOT / '.test'))
        return Runner(args, output).run(suites)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        cli.exit(1, f'test runner: {error}\n')


if __name__ == '__main__':
    def terminate(signum, frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, terminate)
    sys.exit(main())
