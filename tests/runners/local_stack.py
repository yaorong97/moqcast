"""Local Relay, Signaling and optional browser/proxy processes for media tests."""
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import json
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]


def stop(process, *, interrupt_timeout=5, escalation_timeout=1):
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGKILL):
        if process.poll() is not None:
            return
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            return
        try:
            process.wait(timeout=interrupt_timeout if sig == signal.SIGINT else escalation_timeout)
            return
        except subprocess.TimeoutExpired:
            pass
    raise RuntimeError(f'process {process.pid} did not stop')


def override_config(text, section, key, value):
    """Override a simple table's scalar, preserving unrelated TOML and comments."""
    lines = text.splitlines()
    section_start = next((i for i, line in enumerate(lines)
                          if re.fullmatch(r'\s*\[' + re.escape(section) + r'\]\s*(?:#.*)?', line)), None)
    assignment = f'{key} = {json.dumps(value)}'
    if section_start is None:
        return text + f'\n[{section}]\n{assignment}\n'
    end = next((i for i in range(section_start + 1, len(lines)) if lines[i].lstrip().startswith('[')), len(lines))
    index = next((i for i in range(section_start + 1, end)
                  if re.match(r'\s*' + re.escape(key) + r'\s*=', lines[i])), None)
    if index is None:
        lines.insert(end, assignment)
    else:
        lines[index] = assignment
    return '\n'.join(lines) + '\n'


@contextmanager
def logged_process(command, env, log_path, *, stdin=None):
    with log_path.open('w') as log:
        process = subprocess.Popen(command, cwd=ROOT, env=env, stdin=stdin, stdout=log, stderr=log,
                                   start_new_session=True)
        try:
            yield process
        finally:
            stop(process)
            if process.stdin:
                process.stdin.close()


def stack_environment(output, web, endpoint):
    env = dict(os.environ)
    # The test stack must not inherit production endpoint/auth configuration.
    for key in list(env):
        if key.startswith('MOQCAST_') or key in ('PUBLISH_CONFIG', 'WATCH_CONFIG'):
            del env[key]
    # JSON flow mappings are valid YAML and need no additional Python dependency.
    relay = {'tls': {'cert_pem': str(output / 'relay.cert.pem'),
                     'key_pem': str(output / 'relay.key.pem')},
             'auth': {'stats_token': 'local-dev-stats-token'}}
    signaling = {'relay': {'media_endpoint': endpoint,
                           'stats_token': 'local-dev-stats-token',
                           'certificate_hash_enabled': web,
                           'cert_pem': str(output / 'relay.cert.pem')}}
    for name, config in [('relay', relay), ('signaling', signaling)]:
        (output / f'{name}.yaml').write_text(json.dumps(config, indent=2))
    return env


@contextmanager
def local_stack(output, binaries, env, *, web, proxy=False):
    processes = []
    with ExitStack() as stack:
        services = [
            ('relay', [str(binaries / 'moqcast-relay-node'), '-c', str(output / 'relay.yaml')]),
            ('signaling', [str(binaries / 'moqcast-signaling-server'), '-c', str(output / 'signaling.yaml')]),
        ]
        if proxy:
            services.append(('proxy', [sys.executable, str(ROOT / 'tests/weak-network/udp-impairment-proxy.py')]))
        if web:
            services.append(('web', ['npm', 'run', 'dev', '--workspace', 'apps/web-demo', '--', '--strictPort']))
        for name, command in services:
            if name == 'signaling' and web:
                # Hash advertisement needs the certificate minted by Relay.
                for _ in range(50):
                    if (output / 'relay.cert.pem').exists():
                        break
                    if processes[0].poll() is not None:
                        raise RuntimeError('relay exited before certificate creation')
                    time.sleep(.1)
                else:
                    raise RuntimeError('relay certificate creation timed out')
            processes.append(stack.enter_context(logged_process(command, env, output / f'{name}.log')))
        for _ in range(50):
            if any(p.poll() is not None for p in processes):
                raise RuntimeError('test service exited; inspect service logs')
            try:
                with urllib.request.urlopen('http://127.0.0.1:4444/healthz', timeout=.2):
                    pass
                with socket.create_connection(('127.0.0.1', 8080), timeout=.2):
                    pass
                if proxy:
                    with socket.create_connection(('127.0.0.1', 4446), timeout=.2) as control:
                        control.sendall(b'stats\n')
                        control.recv(4096)
                if web:
                    with urllib.request.urlopen('http://127.0.0.1:5173/', timeout=.2):
                        pass
                break
            except OSError:
                time.sleep(.1)
        else:
            raise RuntimeError('relay startup timeout')
        yield
