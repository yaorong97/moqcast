#!/usr/bin/env python3
"""Exercise both Web/Linux media directions, including a fresh publication in the same room."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.request

from local_stack import ROOT, local_stack, logged_process, override_config, stack_environment


def poll(label, *processes):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f'{label}: {process.args[0]} exited {process.returncode}')
        yield
        time.sleep(.2)
    raise RuntimeError(f'timed out waiting for {label}')


def wait_for_tracks(room, publisher):
    namespace = f'tenant/demo/room/{room}/publisher/linux_camera'
    pending = {'camera/main/video', 'microphone/main/audio'}
    previous = None
    for _ in poll('Relay audio/video ingress', publisher):
        with urllib.request.urlopen('http://127.0.0.1:4444/stats', timeout=2) as response:
            counts = {row['track']: row['ingested_objects'] for row in json.load(response)['track_stats']
                      if row['namespace'] == namespace}
        # On republish the first snapshot can contain counters from the previous round.
        if previous is not None:
            pending = {track for track in pending if counts.get(track, 0) <= previous.get(track, 0)}
            if not pending:
                return
        previous = counts


def wait_for_playback(directory, metrics, publisher, subscriber):
    windows, kinds, partial = [], set(), b''
    for _ in poll('CLI audio/video playback', publisher, subscriber):
        *lines, partial = (partial + metrics.read()).split(b'\n')
        for line in lines:
            row = json.loads(line)
            if row['type'] == 'object' and windows and row['t_ms'] > windows[-1]['t_ms']:
                kinds.add(row['kind'])
            if row['type'] != 'qoe':
                continue
            if row['decode_errors']:
                raise RuntimeError('CLI reported decode errors')
            if (kinds != {'video', 'audio'} or row['decode_fps'] <= 0 or
                    row['first_frame_ms'] is None or row['audio_playout_latency_ms'] is None):
                windows.clear()
            kinds.clear()
            windows.append(row)
            # Three QoE boundaries enclose two consecutive healthy intervals.
            if len(windows) == 3:
                (directory / 'playback.json').write_text(json.dumps(windows, indent=2) + '\n')
                return


def run_round(direction, directory, binaries, chromium, env):
    directory.mkdir()
    web_publishes = direction == 'web-to-cli'
    cli_role = 'watch' if web_publishes else 'publish'
    room = f'smoke-{direction}'
    config = (ROOT / f'tests/runners/native-config/{cli_role}.toml').read_text()
    config = override_config(config, 'session', 'room_id', room)
    if web_publishes:
        config = override_config(config, 'video', 'codec', 'vp8')
    else:
        config = override_config(config, 'video.encoding', 'codec', 'vp8')
        config = override_config(config, 'video.encoding', 'encoder_factory', 'vp8enc')
    config_path = directory / f'{cli_role}.toml'
    config_path.write_text(config)
    cli_command = [binaries / f'moqcast-{cli_role}', '--config', config_path]
    web_command = ['node', ROOT / 'apps/web-demo/test/e2e/cli-web-peer.mjs',
                   'publish' if web_publishes else 'subscribe', room, directory, chromium]
    cli_env = dict(env, MOQCAST_WATCH_METRICS_PATH=str(directory / 'metrics.jsonl'))
    cli = logged_process(cli_command, cli_env, directory / 'cli.log')
    web = logged_process(web_command, env, directory / 'browser.log',
                         stdin=subprocess.PIPE if web_publishes else None)
    with ExitStack() as stack:
        publisher = stack.enter_context(web if web_publishes else cli)
        wait_for_tracks(room, publisher)
        if web_publishes:
            # Create the reader before the CLI opens the same file in append mode.
            with (directory / 'metrics.jsonl').open('x+b') as metrics:
                subscriber = stack.enter_context(cli)
                wait_for_playback(directory, metrics, publisher, subscriber)
            publisher.stdin.close()
        else:
            subscriber = stack.enter_context(web)
            for _ in poll('Web subscriber playback', publisher):
                if subscriber.poll() is not None:
                    break
            if subscriber.returncode:
                raise RuntimeError(f'Web subscriber exited {subscriber.returncode}; inspect browser.log')
            publisher.send_signal(signal.SIGINT)
        if publisher.wait(timeout=12):
            raise RuntimeError('publisher failed to stop cleanly')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--bin-dir', type=Path, required=True)
    parser.add_argument('--chromium', required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    env = stack_environment(output, web=True, endpoint='https://127.0.0.1:4443/moq')
    results = []
    with local_stack(output, args.bin_dir.resolve(), env, web=True):
        for direction in ('web-to-cli', 'cli-to-web'):
            for stage in ('initial', 'republish'):
                case = f'{direction}-{stage}'
                try:
                    run_round(direction, output / case, args.bin_dir.resolve(), args.chromium, env)
                    result = dict(case=case, passed=True)
                except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as error:
                    result = dict(case=case, passed=False, error=str(error))
                results.append(result)
                print(json.dumps(result), flush=True)
                (output / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
                if not result['passed']:
                    break
    return int(not all(row['passed'] for row in results))


if __name__ == '__main__':
    def terminate(signum, frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, terminate)
    sys.exit(main())
