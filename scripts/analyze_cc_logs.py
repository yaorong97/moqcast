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


def as_bool(value, default=False):
    if value is None:
        return default
    value = str(value).strip().lower()
    if value in {"1", "true", "yes", "y"}:
        return True
    if value in {"0", "false", "no", "n"}:
        return False
    return default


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


def percentile(values, quantile):
    if not values:
        return None
    sorted_values = sorted(values)
    index = min(len(sorted_values) - 1, int((len(sorted_values) - 1) * quantile))
    return sorted_values[index]


def new_session_stats(session_id):
    return {
        "session_id": session_id,
        "telemetry": 0,
        "qoe": 0,
        "adaptations": 0,
        "keyframes": 0,
        "modes": Counter(),
        "states": Counter(),
        "latency_ms": [],
        "first_frame_ms": [],
        "decode_fps": [],
        "paint_fps": [],
        "playback_gap_reports": 0,
        "playback_gap_max_ms": 0.0,
        "last_telemetry": {},
    }


def record_session_qoe(stats, data):
    stats["qoe"] += 1
    if data.get("latency_ms") is not None:
        stats["latency_ms"].append(as_float(data.get("latency_ms")))
    if data.get("first_frame_ms") is not None:
        stats["first_frame_ms"].append(as_float(data.get("first_frame_ms")))
    if data.get("decode_fps") is not None:
        stats["decode_fps"].append(as_float(data.get("decode_fps")))
    if data.get("paint_fps") is not None:
        stats["paint_fps"].append(as_float(data.get("paint_fps")))
    if data.get("video_decode_gap_count") is not None:
        stats["playback_gap_reports"] += 1
        stats["playback_gap_max_ms"] = max(
            stats["playback_gap_max_ms"],
            as_float(data.get("video_decode_max_gap_ms")),
        )


def print_session_stats(session_index, stats):
    print(
        f"session#{session_index} {stats['session_id']}: "
        f"telemetry={stats['telemetry']} qoe={stats['qoe']} "
        f"adaptations={stats['adaptations']} keyframes={stats['keyframes']}"
    )
    print(f"  modes={dict(stats['modes'])} states={dict(stats['states'])}")
    if stats["latency_ms"]:
        print(
            "  latency_ms="
            f"first:{stats['latency_ms'][0]:.0f} "
            f"last:{stats['latency_ms'][-1]:.0f} "
            f"p50:{percentile(stats['latency_ms'], 0.50):.0f} "
            f"p95:{percentile(stats['latency_ms'], 0.95):.0f} "
            f"max:{max(stats['latency_ms']):.0f}"
        )
    if stats["first_frame_ms"]:
        print(
            "  first_frame_ms="
            f"p50:{percentile(stats['first_frame_ms'], 0.50):.0f} "
            f"p95:{percentile(stats['first_frame_ms'], 0.95):.0f}"
        )
    if stats["decode_fps"]:
        print(
            "  decode_fps="
            f"last:{stats['decode_fps'][-1]:.1f} "
            f"p50:{percentile(stats['decode_fps'], 0.50):.1f} "
            f"p95:{percentile(stats['decode_fps'], 0.95):.1f}"
        )
    if stats["paint_fps"]:
        print(
            "  paint_fps="
            f"last:{stats['paint_fps'][-1]:.1f} "
            f"p50:{percentile(stats['paint_fps'], 0.50):.1f} "
            f"p95:{percentile(stats['paint_fps'], 0.95):.1f}"
        )
    print(
        f"  playback_gap_reports={stats['playback_gap_reports']} "
        f"playback_gap_max_ms={stats['playback_gap_max_ms']:.0f}"
    )
    last = stats["last_telemetry"]
    if last:
        print(
            "  sender="
            f"dropped:{last.get('dropped_objects', 'n/a')} "
            f"dropped_delta:{last.get('dropped_video_delta_objects', 'n/a')} "
            f"drop_pending:{last.get('drop_reason_pending_limit', 'n/a')} "
            f"drop_slow:{last.get('drop_reason_writer_slow', 'n/a')} "
            f"drop_dependency:{last.get('drop_reason_dependency', 'n/a')} "
            f"dgram:{last.get('datagram_preferred_objects', 'n/a')} "
            f"fallback:{last.get('datagram_fallback_objects', 'n/a')} "
            f"stream:{last.get('stream_sent_objects', 'n/a')} "
            f"write_p95_ms:{last.get('write_p95_ms', 'n/a')}"
        )


def signature(kind, data):
    if kind == "telemetry":
        keys = (
            "session_id",
            "publisher_id",
            "track",
            "video_delta_transport_mode",
            "mode",
            "congestion_state",
            "state",
            "send_kbps",
            "stream_sent_objects",
            "datagram_preferred_objects",
            "datagram_fallback_objects",
            "dropped_objects",
            "congestion_transition_count",
        )
    elif kind == "qoe":
        keys = (
            "session_id",
            "publisher_id",
            "track",
            "first_frame_ms",
            "latency_ms",
            "receive_latency_ms",
            "decode_fps",
            "paint_fps",
            "video_decode_gap_count",
            "video_decode_max_gap_ms",
        )
    elif kind == "keyframe":
        keys = ("session_id", "publisher_id", "track", "reason", "requested_by")
    else:
        keys = tuple(sorted(data.keys()))
    return (kind, tuple((key, str(data.get(key, ""))) for key in keys))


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
    adaptation_max_scores = []
    adaptation_avg_scores = []
    keyframes = Counter()
    summaries = []
    first_frame_samples = []
    qoe_gap_samples = []
    congestion_states = Counter()
    congestion_transitions = Counter()
    last_congestion_transition_count = None
    profile_transitions = Counter()
    last_profile_transition_count = None
    current_mode = "unknown"
    current_session_id = None
    session_order = []
    sessions = {}
    seen_events = set()
    experiment = defaultdict(lambda: {
        "telemetry": 0,
        "qoe": 0,
        "adaptations": 0,
        "first_frame_ms": [],
        "playback_gap_reports": 0,
        "playback_gap_max_ms": 0.0,
        "datagram_fallback_ratio": [],
        "healthy_recovery_score": [],
        "states": Counter(),
    })

    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        kind, data = parse_line(raw_line)
        if not kind:
            continue
        event_signature = signature(kind, data)
        if event_signature in seen_events:
            continue
        seen_events.add(event_signature)
        if kind == "telemetry":
            last_telemetry = data
            session_id = data.get("session_id") or "unknown"
            if session_id != current_session_id:
                current_session_id = session_id
                if session_id not in sessions:
                    sessions[session_id] = new_session_stats(session_id)
                    session_order.append(session_id)
            session_stats = sessions[current_session_id]
            session_stats["telemetry"] += 1
            session_stats["last_telemetry"] = data
            current_mode = data.get("video_delta_transport_mode") or data.get("mode") or current_mode
            session_stats["modes"][current_mode] += 1
            session_stats["states"][
                data.get("congestion_state") or data.get("state") or "unknown"
            ] += 1
            experiment[current_mode]["telemetry"] += 1
            experiment[current_mode]["states"][
                data.get("congestion_state") or data.get("state") or "unknown"
            ] += 1
            if data.get("datagram_fallback_ratio") is not None:
                experiment[current_mode]["datagram_fallback_ratio"].append(
                    as_float(data.get("datagram_fallback_ratio"))
                )
            if data.get("healthy_recovery_score") is not None:
                experiment[current_mode]["healthy_recovery_score"].append(
                    as_float(data.get("healthy_recovery_score"))
                )
        elif kind == "qoe":
            qoe_samples.append(data)
            if current_session_id in sessions:
                record_session_qoe(sessions[current_session_id], data)
            experiment[current_mode]["qoe"] += 1
            if data.get("first_frame_ms") is not None:
                first_frame_ms = as_float(data.get("first_frame_ms"))
                first_frame_samples.append(first_frame_ms)
                experiment[current_mode]["first_frame_ms"].append(first_frame_ms)
            if data.get("video_decode_gap_count") is not None:
                gap_max_ms = as_float(data.get("video_decode_max_gap_ms"))
                qoe_gap_samples.append(
                    {
                        "count": as_int(data.get("video_decode_gap_count")),
                        "max_gap_ms": gap_max_ms,
                    }
                )
                experiment[current_mode]["playback_gap_reports"] += 1
                experiment[current_mode]["playback_gap_max_ms"] = max(
                    experiment[current_mode]["playback_gap_max_ms"],
                    gap_max_ms,
                )
        elif kind == "adaptation":
            adaptations[data.get("reason", "unknown")] += 1
            adaptations_by_source[data.get("source", "unknown")] += 1
            if current_session_id in sessions:
                sessions[current_session_id]["adaptations"] += 1
            if data.get("max_score") is not None:
                adaptation_max_scores.append(as_float(data.get("max_score")))
            if data.get("avg_score") is not None:
                adaptation_avg_scores.append(as_float(data.get("avg_score")))
            experiment[current_mode]["adaptations"] += 1
        elif kind == "keyframe":
            keyframes[data.get("reason", "unknown")] += 1
            if current_session_id in sessions:
                sessions[current_session_id]["keyframes"] += 1
        elif kind == "summary":
            summaries.append(data)
        if kind == "telemetry":
            congestion_states[
                data.get("congestion_state")
                or data.get("state")
                or "unknown"
            ] += 1
            transition_count = as_int(data.get("profile_transition_count"), default=-1)
            if transition_count >= 0:
                if last_profile_transition_count is not None and transition_count > last_profile_transition_count:
                    transition_from = data.get("last_profile_transition_from", "unknown")
                    transition_to = data.get("last_profile_transition_to", "unknown")
                    profile_transitions[f"{transition_from}->{transition_to}"] += transition_count - last_profile_transition_count
                last_profile_transition_count = transition_count
            cc_transition_count = as_int(data.get("congestion_transition_count"), default=-1)
            if cc_transition_count >= 0:
                if last_congestion_transition_count is not None and cc_transition_count > last_congestion_transition_count:
                    transition_from = data.get("last_congestion_transition_from", "unknown")
                    transition_to = data.get("last_congestion_transition_to", "unknown")
                    congestion_transitions[f"{transition_from}->{transition_to}"] += cc_transition_count - last_congestion_transition_count
                last_congestion_transition_count = cc_transition_count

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

    print_section("Adaptation Scores")
    if adaptation_max_scores:
        print(f"max_score_p50: {percentile(adaptation_max_scores, 0.50):.0f}")
        print(f"max_score_p95: {percentile(adaptation_max_scores, 0.95):.0f}")
    if adaptation_avg_scores:
        print(f"avg_score_p50: {percentile(adaptation_avg_scores, 0.50):.0f}")
        print(f"avg_score_p95: {percentile(adaptation_avg_scores, 0.95):.0f}")
    if not adaptation_max_scores and not adaptation_avg_scores:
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
        if first_frame_samples:
            print(f"first_frame_p50_ms: {percentile(first_frame_samples, 0.50):.0f}")
            print(f"first_frame_p95_ms: {percentile(first_frame_samples, 0.95):.0f}")
        if qoe_gap_samples:
            print(f"playback_gap_reports: {len(qoe_gap_samples)}")
            print(f"playback_gap_max_ms: {max(item['max_gap_ms'] for item in qoe_gap_samples):.0f}")
    else:
        print("none")

    print_section("Congestion States")
    for state, count in congestion_states.most_common():
        print(f"{state}: {count}")
    if not congestion_states:
        print("none")

    print_section("Congestion Transitions")
    for transition, count in congestion_transitions.most_common():
        print(f"{transition}: {count}")
    if not congestion_transitions:
        print("none")

    print_section("Profile Transitions")
    for transition, count in profile_transitions.most_common():
        print(f"{transition}: {count}")
    if not profile_transitions:
        print("none")

    print_section("Experiment")
    if experiment:
        for mode, values in sorted(experiment.items()):
            print(
                f"{mode}: telemetry={values['telemetry']} "
                f"qoe={values['qoe']} adaptations={values['adaptations']}"
            )
            if values["first_frame_ms"]:
                print(
                    f"  first_frame_p50_ms={percentile(values['first_frame_ms'], 0.50):.0f} "
                    f"first_frame_p95_ms={percentile(values['first_frame_ms'], 0.95):.0f}"
                )
            if values["datagram_fallback_ratio"]:
                print(
                    f"  fallback_ratio_p95={percentile(values['datagram_fallback_ratio'], 0.95):.3f}"
                )
            if values["healthy_recovery_score"]:
                print(f"  healthy_recovery_score_max={max(values['healthy_recovery_score']):.0f}")
            print(
                f"  playback_gap_reports={values['playback_gap_reports']} "
                f"playback_gap_max_ms={values['playback_gap_max_ms']:.0f}"
            )
            print(f"  states={dict(values['states'])}")
    else:
        print("none")

    print_section("Publisher Sessions")
    if session_order:
        for index, session_id in enumerate(session_order, start=1):
            print_session_stats(index, sessions[session_id])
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
