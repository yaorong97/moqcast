use crate::signaling::ws_protocol::SubscriberQoeReport;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum QoePressure {
    Normal,
    Congested,
    Severe,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PressureSignal {
    pub(crate) pressure: QoePressure,
    pub(crate) source: &'static str,
    pub(crate) reason: &'static str,
    pub(crate) score: u32,
}

pub(crate) fn relay_pressure_signal(pressure: QoePressure) -> PressureSignal {
    PressureSignal {
        pressure,
        source: "relay_pressure",
        reason: match pressure {
            QoePressure::Severe => "relay_pressure_severe",
            QoePressure::Congested => "relay_pressure_congested",
            QoePressure::Normal => "relay_pressure_normal",
        },
        score: match pressure {
            QoePressure::Severe => 90,
            QoePressure::Congested => 55,
            QoePressure::Normal => 0,
        },
    }
}

pub(crate) fn qoe_pressure_signal(report: &SubscriberQoeReport) -> PressureSignal {
    let receive_latency_ms = report
        .video
        .receive_latency_ms
        .or(report.video.latency_ms)
        .unwrap_or_default();
    let decode_latency_ms = report.video.decode_latency_ms.unwrap_or_default();
    let paint_latency_ms = report.video.paint_latency_ms.unwrap_or_default();
    let audio_playout_queue_ms = report.audio.audio_playout_queue_ms.unwrap_or_default();
    let audio_playout_latency_ms = report.audio.audio_playout_latency_ms.unwrap_or_default();
    let av_sync_skew_ms = report
        .audio
        .av_sync_skew_ms
        .unwrap_or_default()
        .unsigned_abs();
    let av_sync_corrections = report.audio.av_sync_corrections.unwrap_or_default();
    let audio_jitter_underflow_frames = report
        .audio
        .audio_jitter_underflow_frames
        .unwrap_or_default();
    let audio_jitter_dropped_frames = report.audio.audio_jitter_dropped_frames.unwrap_or_default();
    let relay_queued_objects = report
        .relay
        .relay_subscriber_queued_objects
        .unwrap_or_default();
    let relay_queued_bytes = report
        .relay
        .relay_subscriber_queued_bytes
        .unwrap_or_default();
    let relay_slow_strikes = report
        .relay
        .relay_subscriber_slow_strikes
        .unwrap_or_default();
    let relay_track_dropped_delta = report.relay.relay_track_dropped_delta.unwrap_or_default();
    let relay_track_slow_subscribers = report
        .relay
        .relay_track_slow_subscribers
        .unwrap_or_default();
    if report.video.waiting_for_keyframe && report.video.decode_errors > 0 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "waiting_for_keyframe",
        );
    }
    if report.video.decode_errors >= 3 {
        return pressure_signal(QoePressure::Severe, "subscriber_qoe", "decode_errors");
    }
    if receive_latency_ms >= 1200 || decode_latency_ms >= 1400 || paint_latency_ms >= 1500 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "media_latency_severe",
        );
    }
    if audio_playout_latency_ms >= 1500 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "audio_playout_latency_severe",
        );
    }
    if av_sync_skew_ms >= 400 {
        return pressure_signal(QoePressure::Severe, "subscriber_qoe", "av_sync_severe");
    }
    if audio_jitter_underflow_frames >= 4_800 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_qoe",
            "audio_jitter_underflow_severe",
        );
    }
    if relay_slow_strikes >= 8 || relay_queued_objects >= 48 || relay_queued_bytes >= 786_432 {
        return pressure_signal(
            QoePressure::Severe,
            "subscriber_relay_queue",
            "relay_queue_severe",
        );
    }
    if report.video.video_decode_gap_count.unwrap_or_default() >= 2
        && report.video.video_decode_max_gap_ms.unwrap_or_default() >= 500
    {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "continuous_playback_gap",
        );
    }
    if report.video.paint_fps > 0.0 && report.video.paint_fps < 12.0 {
        return pressure_signal(QoePressure::Congested, "subscriber_qoe", "paint_fps_low");
    }
    if report.video.decode_fps > 0.0 && report.video.decode_fps < 12.0 {
        return pressure_signal(QoePressure::Congested, "subscriber_qoe", "decode_fps_low");
    }
    if receive_latency_ms >= 700 || decode_latency_ms >= 850 || paint_latency_ms >= 950 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "media_latency_congested",
        );
    }
    if audio_playout_latency_ms >= 950 || audio_playout_queue_ms >= 140 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "audio_playout_congested",
        );
    }
    if av_sync_skew_ms >= 180 || (av_sync_corrections >= 3 && av_sync_skew_ms >= 120) {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "av_sync_congested",
        );
    }
    if audio_jitter_underflow_frames >= 960 || audio_jitter_dropped_frames >= 960 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "audio_jitter_congested",
        );
    }
    if report.video.receive_kbps > 0.0 && report.video.receive_kbps < 250.0 {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_qoe",
            "receive_bitrate_low",
        );
    }
    if relay_track_dropped_delta > 0
        || relay_track_slow_subscribers > 0
        || relay_slow_strikes > 0
        || relay_queued_objects >= 16
        || relay_queued_bytes >= 262_144
    {
        return pressure_signal(
            QoePressure::Congested,
            "subscriber_relay_queue",
            "relay_queue_congested",
        );
    }
    pressure_signal(QoePressure::Normal, "subscriber_qoe", "healthy")
}

fn pressure_signal(
    pressure: QoePressure,
    source: &'static str,
    reason: &'static str,
) -> PressureSignal {
    PressureSignal {
        pressure,
        source,
        reason,
        score: pressure_score(pressure, reason),
    }
}

fn pressure_score(pressure: QoePressure, reason: &str) -> u32 {
    match pressure {
        QoePressure::Normal => 0,
        QoePressure::Congested => match reason {
            "media_latency_congested" => 65,
            "continuous_playback_gap" => 62,
            "paint_fps_low" | "decode_fps_low" => 58,
            "audio_playout_congested" | "audio_jitter_congested" => 55,
            "relay_queue_congested" => 55,
            "receive_bitrate_low" | "av_sync_congested" => 50,
            _ => 45,
        },
        QoePressure::Severe => match reason {
            "decode_errors" | "waiting_for_keyframe" => 100,
            "relay_queue_severe" => 95,
            "media_latency_severe" => 90,
            "audio_playout_latency_severe" | "audio_jitter_underflow_severe" => 85,
            "av_sync_severe" => 80,
            _ => 75,
        },
    }
}
