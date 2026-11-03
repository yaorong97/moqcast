#!/usr/bin/env python3
"""Report native receive metrics. --check validates run completeness/recovery, not paint QoE."""
import argparse
import json
import math
from pathlib import Path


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
    # queued_fanout_objects is cumulative; only subscriber gauges measure depth.
    subscribers = snapshot.get('subscriber_stats')
    if subscribers is None:
        return None
    if not subscribers and snapshot.get('active_subscribers', 0):
        return None  # Older servers sometimes omitted per-subscriber details.
    if any('queued_objects' not in subscriber for subscriber in subscribers):
        return None
    return sum(subscriber['queued_objects'] for subscriber in subscribers)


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
            latencies = [x['capture_latency_ms'] for x in samples if x.get('capture_latency_ms') is not None]
            rows.append(dict(phase=name, kind=kind, n=len(samples),
                             p50=pct(latencies, .5), p95=pct(latencies, .95), p99=pct(latencies, .99),
                             kbps=sum(x['payload_bytes'] for x in samples) * 8 / max(hi - lo, 1),
                             max_gap_ms=gap_ms(samples, lo, hi)))
        depths = [queue_depth(x['stats']) for x in stats if lo <= x['t_ms'] < hi]
        rows.append(dict(phase=name, kind='relay',
                         ingested=counter_delta(stats, 'ingested_objects', lo, hi),
                         drops=counter_delta(stats, 'subscriber_queue_dropped_delta', lo, hi),
                         queue_peak=max((x for x in depths if x is not None), default=None)))
    return rows


def validate_run(summary, records, max_gap_ms=3000, require_audio=True):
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
    return errors


def analyze(run_dir, check=False, max_gap_ms=3000, require_audio=True):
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
    objects = [x for x in records if x.get('type') == 'object']
    print(f'== {run_dir}\nSender timestamp to receive latency in ms; not full capture/display latency.')
    if summary.get('schema_version', 1) < 2:
        print('WARNING: legacy clocks/phase end are approximate; publisher capture timestamps may omit encoding/queue time.')
    print('phase       kind       n     p50     p95     p99     kbps  max_gap_ms')
    def display(value):
        return 'N/A' if value is None else str(round(value, 1))
    for row in phase_rows(objects, stats, phases):
        if row['kind'] == 'relay':
            print(f"  relay {row['phase']}: ingest_delta={display(row['ingested'])} "
                  f"dropped_delta={display(row['drops'])} queue_peak={display(row['queue_peak'])}")
        else:
            print(f"{row['phase']:11} {row['kind']:6} " + ' '.join(
                f'{display(row[key]):>7}' for key in ('n', 'p50', 'p95', 'p99', 'kbps', 'max_gap_ms')))
    for event in timeline:
        print(f"  netem t={event['at_epoch_ms'] - origin}ms {event['direction']} "
              f"delay={event['delay_ms']}ms jitter={event['jitter_ms']}ms loss={event['loss']} rate={event['rate']}")
    errors = validate_run(summary, records, max_gap_ms, require_audio) if check else []
    for error in errors:
        print(f'FAIL: {error}')
    return 1 if errors else 0


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_dir', type=Path)
    parser.add_argument('--check', action='store_true')
    parser.add_argument('--max-recovery-gap-ms', type=int, default=3000)
    parser.add_argument('--video-only', action='store_true')
    args = parser.parse_args()
    if args.max_recovery_gap_ms <= 0:
        parser.error('--max-recovery-gap-ms must be positive')
    try:
        raise SystemExit(analyze(args.run_dir, args.check, args.max_recovery_gap_ms, not args.video_only))
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f'invalid run artifacts: {error}\n')
