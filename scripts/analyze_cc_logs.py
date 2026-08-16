#!/usr/bin/env python3
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path


ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
COMPOSE_PREFIX_RE = re.compile(r"^[^|]+\|\s+")
PAIR_RE = re.compile(r"([A-Za-z0-9_.-]+)=([^\s]+)")
TEXT_JSON_RE = re.compile(r"text=(\{.*\})$")


def parse_json_payload(line: str):
    match = TEXT_JSON_RE.search(line)
    if not match:
        return None
    try:
        return json.loads(match.group(1))
    except Exception:
        return None


def parse_line(line: str):
    line = ANSI_RE.sub("", line)
    line = COMPOSE_PREFIX_RE.sub("", line)
    if "publisher.telemetry.report" in line:
        payload = parse_json_payload(line)
        if payload:
            return "telemetry", payload
        return "telemetry", parse_pairs(line)
    if "subscriber.qoe.report" in line:
        payload = parse_json_payload(line)
        if payload:
            return "qoe", payload
        return "qoe", parse_pairs(line)
    if "publisher.adaptation.request" in line:
        return "adaptation", parse_pairs(line)
    if "video.keyframe.request" in line:
        return "keyframe", parse_pairs(line)
    if "cc summary" in line:
        return "summary", parse_pairs(line)
    return None, None


def parse_pairs(line: str):
    data = {}
    for key, raw in PAIR_RE.findall(line):
        value = raw.rstrip(",")
        if value.startswith('"') and value.endswith('"'):
            value = value[1:-1]
        data[key] = value
    return data


def as_float(value, default=0.0):
    try:
        return float(value)
    except Exception:
        return default


def as_int(value, default=0):
    try:
        return int(float(value))
    except Exception:
        return default


def print_section(title):
    print(f"\n{title}")


def main():
    if len(sys.argv) != 2 or sys.argv[1] in {"-h", "--help"}:
        print("usage: analyze_cc_logs.py <log-file>", file=sys.stderr)
        return 0 if len(sys.argv) == 2 else 2

    path = Path(sys.argv[1])
    if not path.exists():
        print(f"missing log file: {path}", file=sys.stderr)
        return 2

    last_telemetry = {}
    qoe_samples = []
    adaptations = Counter()
    adaptations_by_source = Counter()
    keyframes = Counter()
    summaries = []

    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        kind, data = parse_line(raw_line)
        if not kind:
            continue
        if kind == "telemetry":
            last_telemetry = data
        elif kind == "qoe":
            qoe_samples.append(data)
        elif kind == "adaptation":
            adaptations[data.get("reason", "unknown")] += 1
            adaptations_by_source[data.get("source", "unknown")] += 1
        elif kind == "keyframe":
            keyframes[data.get("reason", "unknown")] += 1
        elif kind == "summary":
            summaries.append(data)

    print_section("Latest Telemetry")
    if last_telemetry:
        print(json.dumps(last_telemetry, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print("no telemetry lines found")

    print_section("Adaptations")
    for reason, count in adaptations.most_common():
        print(f"{reason}: {count}")
    if not adaptations:
        print("none")

    print_section("Adaptation Sources")
    for source, count in adaptations_by_source.most_common():
        print(f"{source}: {count}")
    if not adaptations_by_source:
        print("none")

    print_section("QoE")
    if qoe_samples:
        first = qoe_samples[0]
        last = qoe_samples[-1]
        print(f"count: {len(qoe_samples)}")
        print(f"first_qoe_latency_ms: {first.get('latency_ms', 'n/a')}")
        print(f"last_qoe_latency_ms: {last.get('latency_ms', 'n/a')}")
        print(f"last_decode_fps: {last.get('decode_fps', 'n/a')}")
        print(f"last_paint_fps: {last.get('paint_fps', 'n/a')}")
    else:
        print("none")

    print_section("Keyframes")
    for reason, count in keyframes.most_common():
        print(f"{reason}: {count}")
    if not keyframes:
        print("none")

    print_section("Summaries")
    if summaries:
        print(json.dumps(summaries[-5:], ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print("none")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
