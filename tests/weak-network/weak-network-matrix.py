#!/usr/bin/env python3
"""Run UDP/netem scenarios serially and preserve every result, including failures."""
import argparse
import json
from pathlib import Path
import signal
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
SCENARIOS = ['clear', 'rate800', 'rate400', 'loss3', 'burst', 'blackout', 'highrtt', 'downlink400']


def write_report(output, report):
    (output / 'matrix.json').write_text(json.dumps(report, indent=2) + '\n')
    lines = ['# Weak-network matrix', '',
             f"Backend: {report['config']['backend']}; native latency is sender timestamp to receipt, web latency is paint/playout.", '',
             '| Client | Mode | Scenario | Repeat | Result | Recovery video P95 ms | Recovery audio P95 ms |',
             '|---|---|---|---|---|---|---|']
    for case in report['cases']:
        lines.append('| ' + ' | '.join(str(case.get(key, 'N/A')) for key in
                     ('client', 'mode', 'scenario', 'repeat', 'status', 'video_p95_ms', 'audio_p95_ms')) + ' |')
    (output / 'matrix.md').write_text('\n'.join(lines) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--scenarios', nargs='+', choices=SCENARIOS, default=SCENARIOS)
    parser.add_argument('--modes', nargs='+', choices=['shadow', 'enforced'], default=['enforced'])
    parser.add_argument('--client', choices=['native', 'web'], default='native')
    parser.add_argument('--backend', choices=['udp', 'netem'], default='udp')
    parser.add_argument('--video-mode', choices=['stream_first', 'datagram_first'], default='stream_first')
    parser.add_argument('--video-file', type=Path)
    parser.add_argument('--bin-dir', type=Path, help='directory containing the built native binaries')
    parser.add_argument('--chromium', help='explicit Chromium executable for Web cases')
    parser.add_argument('--check-uplink', action='store_true')
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--warmup', type=int, default=5)
    parser.add_argument('--weak', type=int, default=10)
    parser.add_argument('--blackout-seconds', type=int, default=2)
    parser.add_argument('--recovery', type=int, default=20)
    args = parser.parse_args()
    if args.check_uplink and args.client != 'web':
        parser.error('--check-uplink requires web')
    if args.chromium and args.client != 'web':
        parser.error('--chromium requires web')
    if min(args.repeats, args.warmup, args.weak, args.blackout_seconds, args.recovery) <= 0:
        parser.error('repeats and phase lengths must be positive')
    if args.client == 'web' and 'downlink400' in args.scenarios and args.backend != 'netem':
        parser.error('web downlink400 requires netem for per-browser endpoint isolation')
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    report = dict(git_revision=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
                  git_dirty=bool(subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT)),
                  config={key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()},
                  complete=False, cases=[])
    write_report(output, report)
    try:
        for mode in args.modes:
            for scenario in args.scenarios:
                for repeat in range(1, args.repeats + 1):
                    name = f'{args.client}-{mode}-{scenario}-{repeat}'
                    case_output = output / name
                    command = [sys.executable, str(ROOT / 'tests/weak-network/udp-weak-network-e2e.py'),
                               '--backend', args.backend,
                               '--client', args.client, '--mode', mode, '--scenario', scenario,
                               '--video-mode', args.video_mode,
                               '--warmup', str(args.warmup), '--weak', str(args.blackout_seconds if scenario == 'blackout' else args.weak),
                               '--recovery', str(args.recovery), '--output', str(case_output)]
                    if args.video_file:
                        command += ['--video-file', str(args.video_file.resolve())]
                    if args.bin_dir:
                        command += ['--bin-dir', str(args.bin_dir.resolve())]
                    if args.chromium:
                        command += ['--chromium', args.chromium]
                    if args.check_uplink and scenario in ('rate400', 'rate800'):
                        command += ['--check-uplink']
                    print(f'START {name}', flush=True)
                    with (output / f'{name}.log').open('w') as log:
                        process = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
                        try:
                            timeout = max(180, (args.warmup + args.weak + args.recovery) * 5 + 90)
                            code = process.wait(timeout=timeout)
                        except (subprocess.TimeoutExpired, KeyboardInterrupt):
                            process.send_signal(signal.SIGINT)
                            try:
                                process.wait(timeout=30)
                            except subprocess.TimeoutExpired:
                                process.kill()
                                process.wait()
                            raise
                    case = dict(client=args.client, mode=mode, scenario=scenario, repeat=repeat,
                                exit_code=code, status='FAIL', output=str(case_output.relative_to(output)))
                    artifact = case_output / 'run' / ('analysis.json' if args.client == 'native' else 'summary.json')
                    if artifact.exists():
                        analysis = json.loads(artifact.read_text())
                        case['errors'] = analysis.get('validation_errors', [])
                        if args.client == 'native':
                            passed = analysis.get('checked') and analysis.get('passed')
                            for row in analysis['phases']:
                                if row['phase'] == 'recovery' and row['kind'] in ('video', 'audio'):
                                    case[row['kind'] + '_p95_ms'] = row['p95']
                        else:
                            passed = not case['errors']
                            phases = analysis['phases'].get('recovery', {})
                            case['video_p95_ms'] = phases.get('paint_latency', {}).get('p95_ms')
                            case['audio_p95_ms'] = phases.get('audio_playout_latency', {}).get('p95_ms')
                        if code == 0 and passed:
                            case['status'] = 'PASS'
                    else:
                        case['errors'] = ['missing result artifact; inspect case log']
                    report['cases'].append(case)
                    write_report(output, report)
                    print(f"{case['status']} {name} errors={case.get('errors', [])}", flush=True)
        report['complete'] = True
    finally:
        write_report(output, report)
    return int(any(case['status'] != 'PASS' for case in report['cases']))


if __name__ == '__main__':
    def terminate(signum, frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, terminate)
    sys.exit(main())
