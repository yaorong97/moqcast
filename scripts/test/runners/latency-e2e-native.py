#!/usr/bin/env python3
"""Native weak-network runner; no network changes unless explicit hooks are supplied."""
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]


def number(name, default, minimum=0):
    value = int(os.environ.get(name, default))
    if value < minimum:
        raise ValueError(f'{name} must be >= {minimum}')
    return value


def stop(process):
    if process.poll() is not None:
        return
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            return
        try:
            process.wait(timeout=5 if sig == signal.SIGINT else 1)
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


def run():
    if sys.platform != 'linux':
        raise ValueError('this driver requires Linux')
    warmup = number('MOQCAST_NATIVE_WARMUP_S', 5, 1)
    recovery = number('MOQCAST_NATIVE_RECOVERY_S', 5, 1)
    weak_ms = number('MOQCAST_LATENCY_WEAK_DURATION_MS', 0, 1)
    interval = number('MOQCAST_NATIVE_STATS_INTERVAL_S', 1, 1)
    gap_ms = number('MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS', 3000, 1)
    latency_limits = dict(
        max_audio_latency_ms=number('MOQCAST_NATIVE_MAX_AUDIO_LATENCY_MS', 1000, 1),
        max_video_latency_ms=number('MOQCAST_NATIVE_MAX_VIDEO_LATENCY_MS', 2000, 1),
        max_recovery_p95_ms=number('MOQCAST_NATIVE_MAX_RECOVERY_P95_MS', 250, 1),
        recovery_grace_ms=number('MOQCAST_NATIVE_RECOVERY_GRACE_MS', 3000),
    )
    require_audio = os.environ.get('MOQCAST_E2E_REQUIRE_AUDIO', '1') != '0'
    output = Path(os.environ.get('MOQCAST_LATENCY_OUTPUT_DIR', ROOT / '.test/native-latency')).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if (output / 'summary.json').exists():
        raise ValueError(f'refusing to overwrite an existing run: {output}')
    configs = {}
    for kind, env in [('publish', 'PUBLISH_CONFIG'), ('watch', 'WATCH_CONFIG')]:
        text = Path(os.environ.get(env, ROOT / f'scripts/test/runners/native-config/{kind}.toml')).read_text()
        # Mode/room env settings must change the actual config, not just the run label.
        edits = [('session', 'room_id', os.environ.get('MOQCAST_E2E_ROOM_ID'))]
        if kind == 'publish':
            edits += [('transport', 'video_delta_mode', os.environ.get('MOQCAST_VIDEO_DELTA_MODE')),
                      ('rate_control', 'mode', os.environ.get('MOQCAST_RATE_CONTROL_MODE')),
                      ('session', 'user_id', os.environ.get('MOQCAST_E2E_PUBLISHER_ID'))]
        else:
            edits += [('session', 'publisher_id', os.environ.get('MOQCAST_E2E_PUBLISHER_ID'))]
        for section, key, value in edits:
            if value is not None:
                text = override_config(text, section, key, value)
        configs[kind] = output / f'{kind}.toml'
        configs[kind].write_text(text)
    hooks = [os.environ.get(f'MOQCAST_WEAK_{action}_COMMAND', '') for action in ('APPLY', 'CLEAR')]
    if bool(hooks[0]) != bool(hooks[1]):
        raise ValueError('apply and clear hooks must be configured together')
    origin = time.time_ns() // 1_000_000
    anchor = time.monotonic()
    elapsed = lambda: int((time.monotonic() - anchor) * 1000)
    env = {**os.environ, 'MOQCAST_TEST_RUN_EPOCH_MS': str(origin),
           'MOQCAST_WATCH_METRICS_PATH': str(output / 'metrics.jsonl')}
    summary = dict(schema_version=2, client='native', run_epoch_ms=origin,
                   weak_scenario=os.environ.get('MOQCAST_WEAK_SCENARIO_NAME', 'static'),
                   warmup_s=warmup, recovery_s=recovery, weak_duration_ms=weak_ms,
                   max_recovery_gap_ms=gap_ms, latency_limits=latency_limits,
                   weak_start_ms=0, weak_end_ms=0, run_end_ms=0,
                   metrics_path='metrics.jsonl', relay_stats_path='relay-stats.jsonl',
                   timeline_path=os.environ.get('MOQCAST_WEAK_TIMELINE_PATH', ''),
                   git_revision=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
                   git_dirty=bool(subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT)),
                   run_error=None)
    processes = []
    logs = []
    done = threading.Event()
    sampler = None
    applied = False
    (output / 'metrics.jsonl').write_text('')
    (output / 'relay-stats.jsonl').write_text('')

    def sample_stats():
        url = os.environ.get('MOQCAST_E2E_RELAY_STATS_URL', 'http://127.0.0.1:4444/stats')
        token = os.environ.get('MOQCAST_RELAY_STATS_TOKEN', 'local-dev-stats-token')
        with (output / 'relay-stats.jsonl').open('a') as stream, (output / 'relay-stats-errors.log').open('w') as errors:
            while not done.is_set():
                try:
                    request = urllib.request.Request(url, headers={'x-moqcast-stats-token': token})
                    with urllib.request.urlopen(request, timeout=2) as response:
                        stats = json.load(response)
                    if not isinstance(stats, dict) or 'ingested_objects' not in stats:
                        raise ValueError('invalid Relay stats response')
                    t_ms = elapsed()
                    stream.write(json.dumps(dict(t_ms=t_ms, at_epoch_ms=origin + t_ms, stats=stats)) + '\n')
                    stream.flush()
                except Exception as error:
                    errors.write(f't={elapsed()}ms {error}\n')
                    errors.flush()
                done.wait(interval)

    def wait_phase(seconds):
        deadline = time.monotonic() + seconds
        while True:
            for kind, process in processes:
                if process.poll() is not None:
                    raise RuntimeError(f'{kind} exited during test with code {process.returncode}')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(.1, remaining))

    def hook(index):
        if not hooks[index]:
            return
        with (output / ('apply.log' if index == 0 else 'clear.log')).open('a') as log:
            process = subprocess.Popen(hooks[index], shell=True, cwd=ROOT, stdout=log, stderr=log,
                                       start_new_session=True)
            try:
                if process.wait(timeout=30):
                    raise RuntimeError(f'network hook failed: {index}')
            finally:
                stop(process)

    try:
        for kind in ('publish', 'watch'):
            executable = Path(os.environ.get(f'MOQCAST_{kind.upper()}_BIN', ROOT / f'target/debug/moqcast-{kind}')).resolve()
            log = (output / f'{kind}.log').open('w')
            logs.append(log)
            processes.append((kind, subprocess.Popen([str(executable), '--config', str(configs[kind])],
                                                     env=env, stdout=log, stderr=log, start_new_session=True)))
            if kind == 'publish':
                wait_phase(number('MOQCAST_NATIVE_PUBLISHER_STARTUP_S', 0))
        extra_watchers = number('MOQCAST_NATIVE_EXTRA_WATCHERS', 0)
        if extra_watchers > 3:
            raise ValueError('MOQCAST_NATIVE_EXTRA_WATCHERS must be <= 3')
        summary['extra_watch_metrics'] = []
        if extra_watchers:
            wait_phase(1)  # Keep proxy flow ordering deterministic for the primary viewer.
        for index in range(extra_watchers):
            kind = f'watch-extra-{index + 1}'
            config = output / f'{kind}.toml'
            config.write_text(override_config(configs['watch'].read_text(), 'session', 'user_id', f'linux_healthy_{index + 1}'))
            metrics_path = output / f'{kind}-metrics.jsonl'
            summary['extra_watch_metrics'].append(metrics_path.name)
            log = (output / f'{kind}.log').open('w')
            logs.append(log)
            executable = Path(os.environ.get('MOQCAST_WATCH_BIN', ROOT / 'target/debug/moqcast-watch')).resolve()
            processes.append((kind, subprocess.Popen([str(executable), '--config', str(config)],
                env={**env, 'MOQCAST_WATCH_METRICS_PATH': str(metrics_path)}, stdout=log, stderr=log, start_new_session=True)))
        sampler = threading.Thread(target=sample_stats, daemon=True)
        sampler.start()
        print(f'native e2e: warmup={warmup}s weak={weak_ms}ms recovery={recovery}s output={output}', flush=True)
        wait_phase(warmup)
        applied = bool(hooks[0])  # Clear even if apply fails after partially shaping.
        hook(0)
        summary['weak_start_ms'] = elapsed()
        wait_phase(weak_ms / 1000)
        hook(1)
        applied = False
        summary['weak_end_ms'] = elapsed()
        wait_phase(recovery)
    except (Exception, KeyboardInterrupt) as error:
        summary['run_error'] = str(error) or 'interrupted'
    finally:
        summary['run_end_ms'] = elapsed()
        if applied:
            try:
                hook(1)
            except Exception as error:
                summary['run_error'] = f"{summary['run_error'] or ''}; network cleanup failed: {error}"
        done.set()
        for _, process in reversed(processes):
            try:
                stop(process)
            except Exception as error:
                summary['run_error'] = f"{summary['run_error'] or ''}; client cleanup failed: {error}"
        if sampler:
            sampler.join(timeout=3)
        for log in logs:
            log.close()
        (output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    command = [sys.executable, str(ROOT / 'scripts/test/support/analyze-weak.py'), str(output), '--check',
               '--max-recovery-gap-ms', str(gap_ms), '--json-output', str(output / 'analysis.json')]
    if not require_audio:
        command.append('--video-only')
    return subprocess.call(command)


if __name__ == '__main__':
    def terminated(signum, frame):
        raise KeyboardInterrupt(f'signal {signum}')
    signal.signal(signal.SIGTERM, terminated)
    try:
        sys.exit(run())
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f'native e2e: {error}')
