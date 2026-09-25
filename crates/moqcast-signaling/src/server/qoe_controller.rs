use super::{room_registry::RoomKey, ws_events::SubscriberQoeReport};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

pub(super) const QOE_SAMPLE_TTL: Duration = Duration::from_secs(8);
const QOE_ADAPTATION_MIN_INTERVAL: Duration = Duration::from_secs(6);

#[derive(Default)]
pub(super) struct QoeController {
    pub(super) tracks: HashMap<QoeTrackKey, TrackQoeWindow>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct QoeTrackKey {
    pub(super) room: RoomKey,
    pub(super) publisher_id: String,
    pub(super) track: String,
}

#[derive(Default)]
pub(super) struct TrackQoeWindow {
    pub(super) samples: HashMap<String, QoeSample>,
    pub(super) last_adaptation_at: Option<Instant>,
}

pub(super) struct QoeSample {
    pub(super) reported_at: Instant,
    pub(super) pressure: QoePressure,
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) score: u32,
    pub(super) consecutive_bad_reports: u32,
    pub(super) consecutive_severe_reports: u32,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum QoePressure {
    Normal,
    Congested,
    Severe,
}

pub(super) struct QoeSuggestion {
    pub(super) room: RoomKey,
    pub(super) publisher_id: String,
    pub(super) track: String,
    pub(super) target_state: &'static str,
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) sample_count: usize,
    pub(super) bad_sample_count: usize,
    pub(super) severe_sample_count: usize,
    pub(super) max_score: u32,
    pub(super) avg_score: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PressureSignal {
    pub(super) pressure: QoePressure,
    pub(super) source: &'static str,
    pub(super) reason: &'static str,
    pub(super) score: u32,
}

impl QoeController {
    pub(super) fn prune_stale(&mut self, now: Instant, max_age: Duration) {
        self.tracks.retain(|_, window| {
            window
                .samples
                .retain(|_, sample| now.duration_since(sample.reported_at) <= max_age);
            !window.samples.is_empty()
        });
    }

    pub(super) fn observe_report(
        &mut self,
        room: RoomKey,
        report: SubscriberQoeReport,
    ) -> Option<QoeSuggestion> {
        let now = Instant::now();
        let signal = qoe_pressure_signal(&report);
        let track = report.context.track.clone();
        let publisher_id = report
            .context
            .publisher_id
            .clone()
            .unwrap_or_else(|| "unknown".to_string());
        let track_key = QoeTrackKey {
            room: room.clone(),
            publisher_id: publisher_id.clone(),
            track: track.clone(),
        };
        let subscriber = report
            .context
            .session_id
            .unwrap_or_else(|| format!("anonymous:{}", report.context.track));
        let window = self.tracks.entry(track_key).or_default();
        let previous = window
            .samples
            .get(&subscriber)
            .filter(|sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);
        let consecutive_bad_reports = if signal.pressure >= QoePressure::Congested {
            previous
                .filter(|sample| sample.pressure >= QoePressure::Congested)
                .map_or(1, |sample| sample.consecutive_bad_reports.saturating_add(1))
        } else {
            0
        };
        let consecutive_severe_reports = if signal.pressure == QoePressure::Severe {
            previous
                .filter(|sample| sample.pressure == QoePressure::Severe)
                .map_or(1, |sample| {
                    sample.consecutive_severe_reports.saturating_add(1)
                })
        } else {
            0
        };
        window.samples.insert(
            subscriber,
            QoeSample {
                reported_at: now,
                pressure: signal.pressure,
                source: signal.source,
                reason: signal.reason,
                score: signal.score,
                consecutive_bad_reports,
                consecutive_severe_reports,
            },
        );
        window
            .samples
            .retain(|_, sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);

        if window
            .last_adaptation_at
            .is_some_and(|last| now.duration_since(last) < QOE_ADAPTATION_MIN_INTERVAL)
        {
            return None;
        }

        let sample_count = window.samples.len();
        if sample_count == 0 {
            return None;
        }
        let subscriber_sample_count = window
            .samples
            .keys()
            .filter(|session_id| !session_id.starts_with("relay:"))
            .count();
        let is_single_subscriber = subscriber_sample_count == 1;
        let severe_sample_count = window
            .samples
            .values()
            .filter(|sample| sample.pressure == QoePressure::Severe)
            .count();
        let bad_sample_count = window
            .samples
            .values()
            .filter(|sample| sample.pressure >= QoePressure::Congested)
            .count();
        let max_score = window
            .samples
            .values()
            .map(|sample| sample.score)
            .max()
            .unwrap_or_default();
        let avg_score = average_qoe_score(&window.samples);
        let bad_threshold = sample_count.div_ceil(2).max(2);

        let dominant_signal =
            dominant_signal(&window.samples, QoePressure::Congested).unwrap_or(PressureSignal {
                pressure: QoePressure::Congested,
                source: "subscriber_qoe",
                reason: "subscriber_qoe_aggregate",
                score: 45,
            });
        let (target_state, source, reason) = if (is_single_subscriber
            && consecutive_severe_reports >= 2)
            || should_trigger_severe(window, sample_count, severe_sample_count)
        {
            ("severe", dominant_signal.source, dominant_signal.reason)
        } else if (is_single_subscriber && consecutive_bad_reports >= 2)
            || bad_sample_count >= bad_threshold
        {
            ("congested", dominant_signal.source, dominant_signal.reason)
        } else {
            return None;
        };

        window.last_adaptation_at = Some(now);
        Some(QoeSuggestion {
            room,
            publisher_id,
            track,
            target_state,
            source,
            reason,
            sample_count,
            bad_sample_count,
            severe_sample_count,
            max_score,
            avg_score,
        })
    }

    pub(super) fn observe_relay_pressure(
        &mut self,
        room: RoomKey,
        publisher_id: String,
        track: String,
        pressure: QoePressure,
    ) -> Option<QoeSuggestion> {
        let now = Instant::now();
        let track_key = QoeTrackKey {
            room: room.clone(),
            publisher_id: publisher_id.clone(),
            track: track.clone(),
        };
        let window = self.tracks.entry(track_key).or_default();
        let sample_key = format!("relay:{track}");
        let previous = window
            .samples
            .get(&sample_key)
            .filter(|sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);
        let consecutive_bad_reports = if pressure >= QoePressure::Congested {
            previous
                .filter(|sample| sample.pressure >= QoePressure::Congested)
                .map_or(1, |sample| sample.consecutive_bad_reports.saturating_add(1))
        } else {
            0
        };
        let consecutive_severe_reports = if pressure == QoePressure::Severe {
            previous
                .filter(|sample| sample.pressure == QoePressure::Severe)
                .map_or(1, |sample| {
                    sample.consecutive_severe_reports.saturating_add(1)
                })
        } else {
            0
        };
        window.samples.insert(
            sample_key,
            QoeSample {
                reported_at: now,
                pressure,
                source: "relay_pressure",
                reason: relay_pressure_reason(pressure),
                score: relay_pressure_score(pressure),
                consecutive_bad_reports,
                consecutive_severe_reports,
            },
        );
        window
            .samples
            .retain(|_, sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);

        if window
            .last_adaptation_at
            .is_some_and(|last| now.duration_since(last) < QOE_ADAPTATION_MIN_INTERVAL)
        {
            return None;
        }

        let sample_count = window.samples.len();
        if sample_count == 0 {
            return None;
        }
        let severe_sample_count = window
            .samples
            .values()
            .filter(|sample| sample.pressure == QoePressure::Severe)
            .count();
        let bad_sample_count = window
            .samples
            .values()
            .filter(|sample| sample.pressure >= QoePressure::Congested)
            .count();
        let max_score = window
            .samples
            .values()
            .map(|sample| sample.score)
            .max()
            .unwrap_or_default();
        let avg_score = average_qoe_score(&window.samples);
        let bad_threshold = sample_count.div_ceil(2).max(2);

        let dominant_signal =
            dominant_signal(&window.samples, QoePressure::Congested).unwrap_or(PressureSignal {
                pressure: QoePressure::Congested,
                source: "relay_pressure",
                reason: relay_pressure_reason(QoePressure::Congested),
                score: relay_pressure_score(QoePressure::Congested),
            });
        let (target_state, source, reason) = if consecutive_severe_reports >= 2
            || should_trigger_severe(window, sample_count, severe_sample_count)
        {
            ("severe", dominant_signal.source, dominant_signal.reason)
        } else if consecutive_bad_reports >= 2 || bad_sample_count >= bad_threshold {
            ("congested", dominant_signal.source, dominant_signal.reason)
        } else {
            return None;
        };

        window.last_adaptation_at = Some(now);
        Some(QoeSuggestion {
            room,
            publisher_id,
            track,
            target_state,
            source,
            reason,
            sample_count,
            bad_sample_count,
            severe_sample_count,
            max_score,
            avg_score,
        })
    }
}

fn average_qoe_score(samples: &HashMap<String, QoeSample>) -> u32 {
    if samples.is_empty() {
        return 0;
    }
    let total: u32 = samples.values().map(|sample| sample.score).sum();
    total / samples.len() as u32
}

fn should_trigger_severe(
    window: &TrackQoeWindow,
    sample_count: usize,
    severe_sample_count: usize,
) -> bool {
    let severe_threshold = sample_count.div_ceil(2).max(2);
    let hard_severe = window.samples.values().any(|sample| {
        sample.pressure == QoePressure::Severe
            && matches!(sample.reason, "decode_errors" | "relay_queue_severe")
    });
    hard_severe || severe_sample_count >= severe_threshold
}

fn dominant_signal(
    samples: &HashMap<String, QoeSample>,
    minimum_pressure: QoePressure,
) -> Option<PressureSignal> {
    samples
        .values()
        .filter(|sample| sample.pressure >= minimum_pressure)
        .max_by(|left, right| {
            left.pressure
                .cmp(&right.pressure)
                .then_with(|| left.reported_at.cmp(&right.reported_at))
        })
        .map(|sample| PressureSignal {
            pressure: sample.pressure,
            source: sample.source,
            reason: sample.reason,
            score: sample.score,
        })
}

fn relay_pressure_reason(pressure: QoePressure) -> &'static str {
    match pressure {
        QoePressure::Severe => "relay_pressure_severe",
        QoePressure::Congested => "relay_pressure_congested",
        QoePressure::Normal => "relay_pressure_normal",
    }
}

fn relay_pressure_score(pressure: QoePressure) -> u32 {
    match pressure {
        QoePressure::Severe => 90,
        QoePressure::Congested => 55,
        QoePressure::Normal => 0,
    }
}

fn qoe_pressure_signal(report: &SubscriberQoeReport) -> PressureSignal {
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
