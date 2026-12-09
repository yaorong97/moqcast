#!/usr/bin/env python3
"""Report native receive freshness and recovery; this does not measure paint QoE."""
import argparse
import json
import math
from pathlib import Path

DEFAULT_LATENCY_LIMITS = dict(max_audio_latency_ms=1000, max_video_latency_ms=2000,
                              max_recovery_p95_ms=250, recovery_grace_ms=3000)


def load_jsonl(path):
    if not path.exists():
        return []
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def pct(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(len(values) * p) - 1)] if values else None


def gap_ms(samples, lo, hi):
    times = [lo] + sorted(x['t_ms'] for x in samples if lo <= x['t_ms'] < hi) + [hi]
    return max(b - a for a, b in zip(times, times[1:]))


def queue_depth(snapshot):
    # Only subscriber gauges measure pending depth.
    subscribers = snapshot.get('subscriber_stats')
    if subscribers is None:
        return None
    if not subscribers and snapshot.get('active_subscribers', 0):
        return None  # Older servers sometimes omitted per-subscriber details.
    counts = [subscriber.get('pending_objects', subscriber.get('queued_objects'))
              for subscriber in subscribers]
    if any(count is None for count in counts):
        return None
    return sum(counts)


def counter_delta(stats, key, lo, hi):
    previous = None
    total = 0
    observed = False
    for sample in sorted(stats, key=lambda x: x['t_ms']):
        if sample['t_ms'] >= hi:
            break
        value = sample['stats'].get(key)
        if value is None:
            previous = None
            continue
        if previous is not None and sample['t_ms'] >= lo:
            total += value - previous if value >= previous else value
            observed = True
        previous = value
    return total if observed else None


def phase_rows(objects, stats, phases):
    rows = []
    for name, lo, hi in phases:
        for kind in ('video', 'audio'):
            samples = [x for x in objects if x['kind'] == kind and lo <= x['t_ms'] < hi]
            latencies = [x['capture_latency_ms'] for x in samples if valid_latency(x.get('capture_latency_ms'))]
            rows.append(dict(phase=name, kind=kind, n=len(samples),
                             p50=pct(latencies, .5), p95=pct(latencies, .95), p99=pct(latencies, .99),
                             max_latency_ms=max(latencies, default=None),
                             kbps=sum(x['payload_bytes'] for x in samples) * 8 / max(hi - lo, 1),
                             max_gap_ms=gap_ms(samples, lo, hi)))
        depths = [queue_depth(x['stats']) for x in stats if lo <= x['t_ms'] < hi]
        rows.append(dict(phase=name, kind='relay',
                         ingested=counter_delta(stats, 'ingested_objects', lo, hi),
                         drops=counter_delta(stats, 'subscriber_queue_dropped_delta', lo, hi),
                         queue_peak=max((x for x in depths if x is not None), default=None)))
    return rows


def validate_run(summary, records, max_gap_ms=3000, require_audio=True, **latency_limits):
    limits = {**DEFAULT_LATENCY_LIMITS, **latency_limits}
    errors = []
    if summary.get('schema_version', 1) < 2:
        return ['legacy run has no shared clock or completion markers; cannot validate']
    if summary.get('run_error'):
        errors.append(summary['run_error'])
    statuses = [x for x in records if x.get('type') == 'metrics_status']
    if not statuses or records[-1].get('type') != 'metrics_status':
        errors.append('metrics writer did not finish cleanly')
    if any(x.get('dropped_records', 0) for x in statuses):
        errors.append('metrics writer dropped samples; run is incomplete')
    lo, hi = summary['weak_end_ms'], summary['run_end_ms']
    if hi <= lo:
        errors.append('no recovery interval')
        return errors
    for kind in ('video', 'audio') if require_audio else ('video',):
        samples = [x for x in records if x.get('type') == 'object' and x.get('kind') == kind
                   and lo <= x['t_ms'] < hi]
        if not samples:
            errors.append(f'no {kind} received during recovery')
        elif gap_ms(samples, lo, hi) > max_gap_ms:
            errors.append(f'{kind} recovery receive gap exceeds {max_gap_ms} ms')
        latencies = [x.get('capture_latency_ms') for x in samples]
        if any(not valid_latency(value) for value in latencies):
            errors.append(f'{kind} recovery has missing or invalid latency timestamps')
        valid = [value for value in latencies if valid_latency(value)]
        ceiling = limits[f'max_{kind}_latency_ms']
        if valid and max(valid) > ceiling:
            errors.append(f'{kind} recovery contains stale media: max {max(valid):.0f} ms exceeds {ceiling} ms')
        settled = [x['capture_latency_ms'] for x in samples
                   if x['t_ms'] >= lo + limits['recovery_grace_ms']
                   and valid_latency(x.get('capture_latency_ms'))]
        if hi - lo > limits['recovery_grace_ms']:
            if not settled:
                errors.append(f'no timed {kind} samples after recovery grace period')
            elif pct(settled, .95) > limits['max_recovery_p95_ms']:
                errors.append(f'{kind} settled recovery P95 {pct(settled, .95):.0f} ms exceeds '
                              f"{limits['max_recovery_p95_ms']} ms")
    return errors


def valid_latency(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0


def analyze(run_dir, check=False, max_gap_ms=None, require_audio=True, json_output=None, **overrides):
    summary = json.loads((run_dir / 'summary.json').read_text())
    records = load_jsonl(run_dir / summary.get('metrics_path', 'metrics.jsonl'))
    stats = load_jsonl(run_dir / summary.get('relay_stats_path', 'relay-stats.jsonl'))
    # Prefer the copied artifact, allowing runs to be moved between machines.
    timeline_path = run_dir / 'netem-timeline.jsonl'
    if not timeline_path.exists() and summary.get('timeline_path'):
        timeline_path = Path(summary['timeline_path'])
        if not timeline_path.is_absolute():
            timeline_path = run_dir / timeline_path
    timeline = load_jsonl(timeline_path)
    origin = summary['run_epoch_ms']
    for record in records + stats:
        if 'at_epoch_ms' in record:
            record['t_ms'] = record['at_epoch_ms'] - origin
    start = min((x['at_epoch_ms'] - origin for x in timeline), default=summary['weak_start_ms'])
    end = summary['weak_end_ms']
    run_end = summary.get('run_end_ms', end + summary['recovery_s'] * 1000)
    phases = [('warmup', 0, start), ('weak', start, end), ('recovery', end, run_end)]
    max_gap_ms = max_gap_ms or summary.get('max_recovery_gap_ms', 3000)
    limits = {**DEFAULT_LATENCY_LIMITS, **summary.get('latency_limits', {}),
              **{key: value for key, value in overrides.items() if value is not None}}
    objects = [x for x in records if x.get('type') == 'object']
    print(f'== {run_dir}\nSender timestamp to receive latency in ms; not full capture/display latency.')
    if summary.get('schema_version', 1) < 2:
        print('WARNING: legacy clocks/phase end are approximate; publisher capture timestamps may omit encoding/queue time.')
    print('phase       kind       n     p50     p95     p99     kbps  max_gap_ms')
    def display(value):
        return 'N/A' if value is None else str(round(value, 1))
    rows = phase_rows(objects, stats, phases)
    for row in rows:
        if row['kind'] == 'relay':
            print(f"  relay {row['phase']}: ingest_delta={display(row['ingested'])} "
                  f"dropped_delta={display(row['drops'])} queue_peak={display(row['queue_peak'])}")
        else:
            print(f"{row['phase']:11} {row['kind']:6} " + ' '.join(
                f'{display(row[key]):>7}' for key in ('n', 'p50', 'p95', 'p99', 'kbps', 'max_gap_ms')))
    for event in timeline:
        print(f"  netem t={event['at_epoch_ms'] - origin}ms {event['direction']} "
              f"delay={event['delay_ms']}ms jitter={event['jitter_ms']}ms loss={event['loss']} rate={event['rate']}")
    errors = validate_run(summary, records, max_gap_ms, require_audio, **limits) if check else []
    extra_rows = {}
    for name in summary.get('extra_watch_metrics', []):
        extra = load_jsonl(run_dir / name)
        for record in extra:
            if 'at_epoch_ms' in record:
                record['t_ms'] = record['at_epoch_ms'] - origin
        extra_objects = [x for x in extra if x.get('type') == 'object']
        extra_rows[name] = phase_rows(extra_objects, [], phases)
        if check:
            errors.extend(f'{name}: {error}' for error in
                          validate_run(summary, extra, max_gap_ms, require_audio, **limits))
            # These are intentionally unshaped viewers. Check them during the
            # weak phase too, otherwise a healthy recovery hides shared harm.
            for kind in ('video', 'audio') if require_audio else ('video',):
                healthy = [x for x in extra_objects if x.get('kind') == kind and start <= x['t_ms'] < end]
                values = [x.get('capture_latency_ms') for x in healthy]
                if not values or any(not valid_latency(value) for value in values):
                    errors.append(f'{name}: no complete timed {kind} samples during weak phase')
                elif pct(values, .95) > limits['max_recovery_p95_ms']:
                    errors.append(f'{name}: healthy {kind} weak-phase P95 exceeds '
                                  f"{limits['max_recovery_p95_ms']} ms")
                if healthy and gap_ms(healthy, start, end) > max_gap_ms:
                    errors.append(f'{name}: healthy {kind} stalled during weak phase')
    for error in errors:
        print(f'FAIL: {error}')
    if json_output:
        Path(json_output).write_text(json.dumps(dict(
            metric='sender_timestamp_to_receive_ms', latency_limits=limits,
            max_recovery_gap_ms=max_gap_ms, phases=rows, extra_viewers=extra_rows,
            validation_errors=errors, checked=check, passed=not errors if check else None,
        ), indent=2) + '\n')
    return 1 if errors else 0


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_dir', type=Path)
    parser.add_argument('--check', action='store_true')
    parser.add_argument('--max-recovery-gap-ms', type=int)
    parser.add_argument('--json-output', type=Path)
    for name in DEFAULT_LATENCY_LIMITS:
        parser.add_argument('--' + name.replace('_', '-'), type=int)
    parser.add_argument('--video-only', action='store_true')
    args = parser.parse_args()
    for key, value in vars(args).items():
        if key.endswith('_ms') and value is not None and value < (0 if key == 'recovery_grace_ms' else 1):
            parser.error(f'{key} is out of range')
    try:
        raise SystemExit(analyze(args.run_dir, args.check, args.max_recovery_gap_ms, not args.video_only,
                                 args.json_output, **{key: getattr(args, key) for key in DEFAULT_LATENCY_LIMITS}))
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f'invalid run artifacts: {error}\n')
