use super::qoe_signal::{qoe_pressure_signal, relay_pressure_signal, PressureSignal, QoePressure};
use crate::room::RoomKey;
use moqcast_core::{protocol::SubscriberQoeReport, MediaCongestionState};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

const QOE_SAMPLE_TTL: Duration = Duration::from_secs(8);
const QOE_ADAPTATION_MIN_INTERVAL: Duration = Duration::from_secs(6);

#[derive(Default)]
pub(crate) struct QoeController {
    tracks: HashMap<QoeTrackKey, TrackQoeWindow>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct QoeTrackKey {
    room: RoomKey,
    publisher_id: String,
    track: String,
}

#[derive(Default)]
struct TrackQoeWindow {
    samples: HashMap<String, QoeSample>,
    last_adaptation_at: Option<Instant>,
}

struct QoeSample {
    reported_at: Instant,
    pressure: QoePressure,
    source: &'static str,
    reason: &'static str,
    score: u32,
    consecutive_bad_reports: u32,
    consecutive_severe_reports: u32,
    counters: Option<QoeCounters>,
}

#[derive(Clone, Copy, Default)]
struct QoeCounters {
    decode_errors: u64,
    decode_gaps: u64,
    av_sync_corrections: u64,
    underflow_frames: u64,
    dropped_frames: u64,
    track_dropped_delta: Option<u64>,
    track_slow_subscribers: Option<u64>,
}

impl QoeCounters {
    fn apply_deltas(&mut self, report: &mut SubscriberQoeReport) {
        // A lower reading indicates a reset. Missing readings leave the baseline intact.
        fn delta(current: u64, previous: u64) -> u64 {
            current.checked_sub(previous).unwrap_or(current)
        }

        fn viewer_delta(current: u64, previous: &mut u64) -> u64 {
            delta(current, std::mem::replace(previous, current))
        }

        // Track totals can predate the viewer. The first value of each
        // counter only establishes its baseline, even if it arrives late.
        fn track_delta(reading: Option<u64>, previous: &mut Option<u64>) -> Option<u64> {
            let current = reading?;
            let baseline = previous.replace(current)?;
            Some(delta(current, baseline))
        }

        let video = &mut report.video;
        video.decode_errors = viewer_delta(video.decode_errors, &mut self.decode_errors);
        video.video_decode_gap_count = video
            .video_decode_gap_count
            .map(|n| viewer_delta(n, &mut self.decode_gaps));

        let audio = &mut report.audio;
        audio.av_sync_corrections = audio
            .av_sync_corrections
            .map(|n| viewer_delta(n, &mut self.av_sync_corrections));
        audio.audio_jitter_underflow_frames = audio
            .audio_jitter_underflow_frames
            .map(|n| viewer_delta(n, &mut self.underflow_frames));
        audio.audio_jitter_dropped_frames = audio
            .audio_jitter_dropped_frames
            .map(|n| viewer_delta(n, &mut self.dropped_frames));

        let relay = &mut report.relay;
        relay.relay_track_dropped_delta = track_delta(
            relay.relay_track_dropped_delta,
            &mut self.track_dropped_delta,
        );
        relay.relay_track_slow_subscribers = track_delta(
            relay.relay_track_slow_subscribers,
            &mut self.track_slow_subscribers,
        );
    }
}

pub(crate) struct QoeSuggestion {
    pub(crate) room: RoomKey,
    pub(crate) publisher_id: String,
    pub(crate) track: String,
    pub(crate) target_state: MediaCongestionState,
    pub(crate) source: &'static str,
    pub(crate) reason: &'static str,
    pub(crate) sample_count: usize,
    pub(crate) bad_sample_count: usize,
    pub(crate) severe_sample_count: usize,
    pub(crate) max_score: u32,
    pub(crate) avg_score: u32,
}

struct WindowObservation {
    consecutive_bad_reports: u32,
    consecutive_severe_reports: u32,
    sample_count: usize,
    subscriber_sample_count: usize,
    bad_sample_count: usize,
    severe_sample_count: usize,
    max_score: u32,
    avg_score: u32,
    has_hard_severe: bool,
    dominant_signal: Option<PressureSignal>,
}

impl QoeController {
    pub(super) fn track_window_count(&self) -> usize {
        self.tracks.len()
    }

    pub(super) fn prune_stale(&mut self, now: Instant) {
        self.tracks.retain(|_, window| {
            window
                .samples
                .retain(|_, sample| now.duration_since(sample.reported_at) <= QOE_SAMPLE_TTL);
            !window.samples.is_empty()
        });
    }

    pub(super) fn observe_report(
        &mut self,
        room: RoomKey,
        mut report: SubscriberQoeReport,
    ) -> Option<QoeSuggestion> {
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
            .clone()
            .unwrap_or_else(|| format!("anonymous:{}", report.context.track));
        let mut counters = self
            .tracks
            .get(&track_key)
            .and_then(|window| window.samples.get(&subscriber))
            .filter(|sample| sample.reported_at.elapsed() <= QOE_SAMPLE_TTL)
            .and_then(|sample| sample.counters)
            .unwrap_or_default();
        counters.apply_deltas(&mut report);
        let signal = qoe_pressure_signal(&report);
        let observation = self.observe_signal(&track_key, subscriber, signal, Some(counters))?;
        let is_single_subscriber = observation.subscriber_sample_count == 1;
        let bad_threshold = (observation.sample_count / 2 + 1).max(2);
        let dominant_signal = observation.dominant_signal.unwrap_or(PressureSignal {
            pressure: QoePressure::Congested,
            source: "subscriber_qoe",
            reason: "subscriber_qoe_aggregate",
            score: 45,
        });
        let (target_state, source, reason) = if (is_single_subscriber
            && (observation.consecutive_severe_reports >= 2 || observation.has_hard_severe))
            || observation.severe_sample_count >= (observation.sample_count / 2 + 1).max(2)
        {
            (
                MediaCongestionState::Severe,
                dominant_signal.source,
                dominant_signal.reason,
            )
        } else if (is_single_subscriber && observation.consecutive_bad_reports >= 2)
            || observation.bad_sample_count >= bad_threshold
        {
            (
                MediaCongestionState::Congested,
                dominant_signal.source,
                dominant_signal.reason,
            )
        } else {
            return None;
        };

        self.mark_adaptation(&track_key);
        Some(QoeSuggestion {
            room,
            publisher_id,
            track,
            target_state,
            source,
            reason,
            sample_count: observation.sample_count,
            bad_sample_count: observation.bad_sample_count,
            severe_sample_count: observation.severe_sample_count,
            max_score: observation.max_score,
            avg_score: observation.avg_score,
        })
    }

    pub(crate) fn observe_relay_pressure(
        &mut self,
        room: RoomKey,
        publisher_id: String,
        track: String,
        pressure: QoePressure,
    ) -> Option<QoeSuggestion> {
        let track_key = QoeTrackKey {
            room: room.clone(),
            publisher_id: publisher_id.clone(),
            track: track.clone(),
        };
        let sample_key = format!("relay:{track}");
        let observation = self.observe_signal(
            &track_key,
            sample_key,
            relay_pressure_signal(pressure),
            None,
        )?;
        let bad_threshold = (observation.sample_count / 2 + 1).max(2);
        let dominant_signal = observation.dominant_signal.unwrap_or(PressureSignal {
            pressure: QoePressure::Congested,
            source: "relay_pressure",
            reason: relay_pressure_signal(QoePressure::Congested).reason,
            score: relay_pressure_signal(QoePressure::Congested).score,
        });
        let (target_state, source, reason) = if observation.consecutive_severe_reports >= 2
            || observation.has_hard_severe
            || observation.severe_sample_count >= (observation.sample_count / 2 + 1).max(2)
        {
            (
                MediaCongestionState::Severe,
                dominant_signal.source,
                dominant_signal.reason,
            )
        } else if observation.consecutive_bad_reports >= 2
            || observation.bad_sample_count >= bad_threshold
        {
            (
                MediaCongestionState::Congested,
                dominant_signal.source,
                dominant_signal.reason,
            )
        } else {
            return None;
        };

        self.mark_adaptation(&track_key);
        Some(QoeSuggestion {
            room,
            publisher_id,
            track,
            target_state,
            source,
            reason,
            sample_count: observation.sample_count,
            bad_sample_count: observation.bad_sample_count,
            severe_sample_count: observation.severe_sample_count,
            max_score: observation.max_score,
            avg_score: observation.avg_score,
        })
    }

    fn observe_signal(
        &mut self,
        track_key: &QoeTrackKey,
        sample_key: String,
        signal: PressureSignal,
        counters: Option<QoeCounters>,
    ) -> Option<WindowObservation> {
        let now = Instant::now();
        let window = self.tracks.entry(track_key.clone()).or_default();
        let previous = window
            .samples
            .get(&sample_key)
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
            sample_key,
            QoeSample {
                counters,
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
        (sample_count > 0).then(|| WindowObservation {
            consecutive_bad_reports,
            consecutive_severe_reports,
            subscriber_sample_count: window
                .samples
                .keys()
                .filter(|key| !key.starts_with("relay:"))
                .count(),
            bad_sample_count: window
                .samples
                .values()
                .filter(|sample| sample.pressure >= QoePressure::Congested)
                .count(),
            severe_sample_count: window
                .samples
                .values()
                .filter(|sample| sample.pressure == QoePressure::Severe)
                .count(),
            max_score: window
                .samples
                .values()
                .map(|sample| sample.score)
                .max()
                .unwrap_or_default(),
            avg_score: average_qoe_score(&window.samples),
            has_hard_severe: window.samples.values().any(|sample| {
                sample.pressure == QoePressure::Severe
                    && matches!(sample.reason, "decode_errors" | "relay_queue_severe")
            }),
            dominant_signal: dominant_signal(&window.samples, QoePressure::Congested),
            sample_count,
        })
    }

    fn mark_adaptation(&mut self, track_key: &QoeTrackKey) {
        if let Some(window) = self.tracks.get_mut(track_key) {
            window.last_adaptation_at = Some(Instant::now());
        }
    }
}

fn average_qoe_score(samples: &HashMap<String, QoeSample>) -> u32 {
    if samples.is_empty() {
        return 0;
    }
    let total: u32 = samples.values().map(|sample| sample.score).sum();
    total / samples.len() as u32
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{report, room};

    #[test]
    fn healthy_qoe_does_not_trigger_adaptation() {
        let mut controller = QoeController::default();

        assert!(controller
            .observe_report(
                room("live_123"),
                report("subscriber-1", "camera/main/video")
            )
            .is_none());
    }

    #[test]
    fn congested_majority_triggers_adaptation() {
        let mut controller = QoeController::default();
        let mut first = report("subscriber-1", "camera/main/video");
        first.video.paint_fps = 8.0;
        let mut congested = first.clone();
        congested.context.session_id = Some("subscriber-2".into());

        assert!(controller.observe_report(room("live_123"), first).is_none());
        let suggestion = controller
            .observe_report(room("live_123"), congested)
            .expect("confirmed active subscribers are congested");

        assert_eq!(suggestion.target_state, MediaCongestionState::Congested);
        assert_eq!(suggestion.source, "subscriber_qoe");
        assert_eq!(suggestion.reason, "paint_fps_low");
        assert_eq!(suggestion.sample_count, 2);
        assert_eq!(suggestion.bad_sample_count, 2);
        assert_eq!(suggestion.severe_sample_count, 0);
    }

    #[test]
    fn one_decoder_failure_does_not_downshift_other_viewers() {
        let mut controller = QoeController::default();
        for viewer in ["healthy-1", "healthy-2"] {
            assert!(controller
                .observe_report(room("live_123"), report(viewer, "camera/main/video"))
                .is_none());
        }
        let mut broken = report("broken", "camera/main/video");
        broken.video.decode_errors = 3;
        assert!(controller
            .observe_report(room("live_123"), broken)
            .is_none());
    }

    #[test]
    fn hard_decode_error_triggers_severe_immediately() {
        let mut controller = QoeController::default();
        let mut severe = report("subscriber-1", "camera/main/video");
        severe.video.decode_errors = 3;

        let suggestion = controller
            .observe_report(room("live_123"), severe)
            .expect("decode errors should trigger immediately");

        assert_eq!(suggestion.target_state, MediaCongestionState::Severe);
        assert_eq!(suggestion.source, "subscriber_qoe");
        assert_eq!(suggestion.reason, "decode_errors");
        assert_eq!(suggestion.sample_count, 1);
        assert_eq!(suggestion.bad_sample_count, 1);
        assert_eq!(suggestion.severe_sample_count, 1);
    }

    #[test]
    fn single_subscriber_pressure_requires_consecutive_reports() {
        for (state, reason) in [
            (MediaCongestionState::Severe, "media_latency_severe"),
            (MediaCongestionState::Congested, "paint_fps_low"),
        ] {
            let mut controller = QoeController::default();
            let mut sample = report("subscriber-1", "camera/main/video");
            if state == MediaCongestionState::Severe {
                sample.video.paint_latency_ms = Some(1_500);
            } else {
                sample.video.paint_fps = 8.0;
            }

            assert!(
                controller
                    .observe_report(room("live_123"), sample.clone())
                    .is_none(),
                "{reason}"
            );
            let suggestion = controller
                .observe_report(room("live_123"), sample)
                .expect(reason);
            assert_eq!(suggestion.target_state, state, "{reason}");
            assert_eq!(suggestion.reason, reason);
            assert_eq!(suggestion.sample_count, 1);
        }
    }

    #[test]
    fn one_bad_subscriber_does_not_override_a_healthy_peer() {
        let mut controller = QoeController::default();
        assert!(controller
            .observe_report(
                room("live_123"),
                report("subscriber-2", "camera/main/video")
            )
            .is_none());

        let mut first = report("subscriber-1", "camera/main/video");
        first.video.paint_fps = 8.0;
        let second = first.clone();

        assert!(controller.observe_report(room("live_123"), first).is_none());
        assert!(controller
            .observe_report(room("live_123"), second)
            .is_none());
    }

    #[test]
    fn healthy_report_resets_single_subscriber_pressure_streak() {
        let mut controller = QoeController::default();
        let mut severe = report("subscriber-1", "camera/main/video");
        severe.video.paint_latency_ms = Some(1_500);

        assert!(controller
            .observe_report(room("live_123"), severe)
            .is_none());
        assert!(controller
            .observe_report(
                room("live_123"),
                report("subscriber-1", "camera/main/video")
            )
            .is_none());

        let mut severe_again = report("subscriber-1", "camera/main/video");
        severe_again.video.paint_latency_ms = Some(1_500);
        assert!(controller
            .observe_report(room("live_123"), severe_again)
            .is_none());
    }

    #[test]
    fn stage_latency_is_compatible_with_legacy_latency_and_can_trigger_adaptation() {
        let mut controller = QoeController::default();
        let mut first = report("subscriber-1", "camera/main/video");
        first.video.latency_ms = None;
        first.video.paint_latency_ms = Some(1_500);
        let mut second = first.clone();
        second.context.session_id = Some("subscriber-2".into());

        assert!(controller.observe_report(room("live_123"), first).is_none());
        let suggestion = controller
            .observe_report(room("live_123"), second)
            .expect("confirmed stage latency should trigger severe adaptation");

        assert_eq!(suggestion.target_state, MediaCongestionState::Severe);
    }

    #[test]
    fn audio_jitter_underflow_triggers_congested_adaptation() {
        let mut controller = QoeController::default();
        let mut first = report("subscriber-1", "camera/main/video");
        first.audio.audio_jitter_underflow_frames = Some(960);
        let mut second = first.clone();
        second.context.session_id = Some("subscriber-2".into());

        assert!(controller.observe_report(room("live_123"), first).is_none());
        let suggestion = controller
            .observe_report(room("live_123"), second)
            .expect("confirmed audio underflow should trigger adaptation");

        assert_eq!(suggestion.target_state, MediaCongestionState::Congested);

        // A missing reading preserves the baseline. An actual reset starts at zero.
        let mut controller = QoeController::default();
        for frames in [Some(960), None, Some(961), Some(1921)] {
            let mut sample = report("subscriber-1", "camera/main/video");
            sample.audio.audio_jitter_underflow_frames = frames;
            assert!(controller
                .observe_report(room("live_123"), sample)
                .is_none());
        }
        let mut reset = report("subscriber-1", "camera/main/video");
        reset.audio.audio_jitter_underflow_frames = Some(960);
        let suggestion = controller
            .observe_report(room("live_123"), reset)
            .expect("two consecutive underflows across a counter reset");
        assert_eq!(suggestion.reason, "audio_jitter_congested");
    }

    #[test]
    fn adaptation_is_throttled_per_track() {
        let mut controller = QoeController::default();
        let mut first = report("subscriber-1", "camera/main/video");
        first.video.latency_ms = Some(1400);
        let mut second = report("subscriber-2", "camera/main/video");
        second.video.latency_ms = Some(1400);
        let mut third = report("subscriber-3", "camera/main/video");
        third.video.latency_ms = Some(1400);

        assert!(controller.observe_report(room("live_123"), first).is_none());
        assert!(controller
            .observe_report(room("live_123"), second)
            .is_some());
        assert!(controller.observe_report(room("live_123"), third).is_none());
    }

    #[test]
    fn adaptation_throttle_is_isolated_per_publisher() {
        let mut controller = QoeController::default();
        let mut first = report("subscriber-1", "camera/main/video");
        first.video.latency_ms = Some(1400);
        let mut first_confirm = report("subscriber-2", "camera/main/video");
        first_confirm.video.latency_ms = Some(1400);
        let mut second = report("subscriber-3", "camera/main/video");
        second.context.publisher_id = Some("publisher-2".to_string());
        second.video.latency_ms = Some(1400);
        let mut second_confirm = report("subscriber-4", "camera/main/video");
        second_confirm.context.publisher_id = Some("publisher-2".to_string());
        second_confirm.video.latency_ms = Some(1400);

        assert!(controller.observe_report(room("live_123"), first).is_none());
        let first_suggestion = controller
            .observe_report(room("live_123"), first_confirm)
            .expect("first publisher should trigger");
        assert!(controller
            .observe_report(room("live_123"), second)
            .is_none());
        let second_suggestion = controller
            .observe_report(room("live_123"), second_confirm)
            .expect("second publisher should have an independent window");

        assert_eq!(first_suggestion.publisher_id, "publisher-1");
        assert_eq!(second_suggestion.publisher_id, "publisher-2");
    }

    #[test]
    fn qoe_controller_prunes_inactive_track_windows() {
        let mut controller = QoeController::default();
        assert!(controller
            .observe_report(
                room("live_123"),
                report("subscriber-1", "camera/main/video"),
            )
            .is_none());
        assert_eq!(controller.tracks.len(), 1);

        controller.prune_stale(Instant::now() + QOE_SAMPLE_TTL + Duration::from_millis(1));
        assert!(controller.tracks.is_empty());
    }
}
#[cfg(test)]
mod relay_pressure_tests {
    use super::*;
    use crate::tests::{report, room};

    #[test]
    fn relay_queue_pressure_requires_confirmation_unless_hard_severe() {
        let mut controller = QoeController::default();
        let mut sample = report("subscriber-1", "camera/main/video");
        // Each track total can first appear late or be omitted between reports.
        for (total, expected) in [
            (None, QoePressure::Normal),
            (Some(100), QoePressure::Normal),
            (None, QoePressure::Normal),
            (Some(100), QoePressure::Normal),
            (Some(101), QoePressure::Congested),
            (Some(101), QoePressure::Normal),
        ] {
            sample.relay.relay_track_slow_subscribers = total;
            assert!(controller
                .observe_report(room("live_123"), sample.clone())
                .is_none());
            let window = controller.tracks.values().next().unwrap();
            assert_eq!(window.samples["subscriber-1"].pressure, expected);
        }
        sample.relay.relay_subscriber_slow_strikes = Some(1);
        assert!(controller
            .observe_report(room("live_123"), sample.clone())
            .is_none());
        let suggestion = controller
            .observe_report(room("live_123"), sample)
            .expect("unchanged slow_strikes still indicates live pressure");
        assert_eq!(suggestion.target_state, MediaCongestionState::Congested);

        for (hard_severe, state, reason) in [
            (
                false,
                MediaCongestionState::Congested,
                "relay_queue_congested",
            ),
            (true, MediaCongestionState::Severe, "relay_queue_severe"),
        ] {
            let mut controller = QoeController::default();
            let mut sample = report("subscriber-1", "camera/main/video");
            if hard_severe {
                sample.relay.relay_subscriber_slow_strikes = Some(8);
            } else {
                sample.relay.relay_subscriber_queued_objects = Some(16);
            }
            let first = controller.observe_report(room("live_123"), sample.clone());
            assert_eq!(first.is_some(), hard_severe, "{reason}");
            let suggestion = if hard_severe {
                first.unwrap()
            } else {
                sample.context.session_id = Some("subscriber-2".into());
                controller
                    .observe_report(room("live_123"), sample)
                    .expect(reason)
            };
            assert_eq!(suggestion.target_state, state);
            assert_eq!(suggestion.source, "subscriber_relay_queue");
            assert_eq!(suggestion.reason, reason);
        }
    }
}
