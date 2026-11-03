//! Backend-independent publisher telemetry aggregation.
//!
//! Callers supply the elapsed time of the complete send operation. These samples
//! remain separate from the transport's internal write timings used for congestion
//! control. Reports retain the caller's session lifetime and sampling boundaries.

use crate::{
    NativeDropReason, NativeObjectTransport, NativePendingMedia, NativePublishOutcome,
    NativePublisherTelemetryReport,
};
use std::time::Instant;

/// Publisher counters accumulated over the caller's reporting lifetime.
#[derive(Default)]
pub struct NativePublisherMetrics {
    sent_bytes: u64,
    dropped_objects: u64,
    dropped_video_delta_objects: u64,
    dropped_pending_limit_objects: u64,
    dropped_severe_congestion_objects: u64,
    dropped_dependency_objects: u64,
    datagram_preferred_objects: u64,
    datagram_fallback_objects: u64,
    stream_sent_objects: u64,
    write_samples_ms: Vec<u64>,
    max_object_age_ms: u64,
    max_pending_objects: usize,
    last_object_age_ms: Option<u64>,
    adaptation_requests_received: u64,
}

impl NativePublisherMetrics {
    /// Record the complete send operation; only sent objects contribute a timing sample.
    pub fn record(&mut self, outcome: NativePublishOutcome, object_age_ms: u64, write_ms: u64) {
        self.last_object_age_ms = Some(object_age_ms);
        self.max_object_age_ms = self.max_object_age_ms.max(object_age_ms);
        match outcome {
            NativePublishOutcome::Sent {
                transport,
                wire_bytes,
                ..
            } => {
                self.sent_bytes = self.sent_bytes.saturating_add(wire_bytes as u64);
                self.write_samples_ms.push(write_ms);
                if self.write_samples_ms.len() > 64 {
                    self.write_samples_ms.remove(0);
                }
                match transport {
                    NativeObjectTransport::Datagram => {
                        self.datagram_preferred_objects =
                            self.datagram_preferred_objects.saturating_add(1);
                    }
                    NativeObjectTransport::Stream { datagram_fallback } => {
                        self.stream_sent_objects = self.stream_sent_objects.saturating_add(1);
                        if datagram_fallback {
                            self.datagram_preferred_objects =
                                self.datagram_preferred_objects.saturating_add(1);
                            self.datagram_fallback_objects =
                                self.datagram_fallback_objects.saturating_add(1);
                        }
                    }
                }
            }
            NativePublishOutcome::DroppedMedia {
                reason, congestion, ..
            }
            | NativePublishOutcome::DroppedVideoDelta {
                reason, congestion, ..
            } => {
                self.dropped_objects = self.dropped_objects.saturating_add(1);
                if matches!(
                    outcome,
                    NativePublishOutcome::DroppedVideoDelta { .. }
                        | NativePublishOutcome::DroppedMedia {
                            priority: moqcast_core::ObjectPriority::VideoDelta,
                            ..
                        }
                ) {
                    self.dropped_video_delta_objects =
                        self.dropped_video_delta_objects.saturating_add(1);
                }
                match reason {
                    NativeDropReason::ObjectAge => {}
                    NativeDropReason::PendingLimit => {
                        self.dropped_pending_limit_objects =
                            self.dropped_pending_limit_objects.saturating_add(1);
                    }
                    NativeDropReason::Dependency => {
                        // A Dependency drop arrives either because the SDK
                        // promoted to Severe (the shed action) or because
                        // the next delta arrived while the gate is still
                        // armed. The current congestion state disambiguates
                        // them so the Web-equivalent telemetry counters
                        // stay split: `drop_reason_severe_congestion`
                        // counts the shed action, `drop_reason_dependency`
                        // counts the waiting-for-keyframe drops that
                        // follow.
                        if congestion.state == moqcast_core::MediaCongestionState::Severe {
                            self.dropped_severe_congestion_objects =
                                self.dropped_severe_congestion_objects.saturating_add(1);
                        } else {
                            self.dropped_dependency_objects =
                                self.dropped_dependency_objects.saturating_add(1);
                        }
                    }
                }
            }
        }
    }

    pub fn observe_pending(&mut self, objects: usize) {
        self.max_pending_objects = self.max_pending_objects.max(objects);
    }

    pub fn telemetry_report(
        &self,
        track: String,
        video_delta_transport_mode: String,
        congestion_state: String,
        video_profile: String,
        started_at: Instant,
        pending: NativePendingMedia,
    ) -> NativePublisherTelemetryReport {
        let elapsed_seconds = started_at.elapsed().as_secs_f64().max(0.001);
        let mut samples = self.write_samples_ms.clone();
        samples.sort_unstable();
        NativePublisherTelemetryReport {
            track,
            video_delta_transport_mode,
            congestion_state,
            video_profile,
            send_kbps: (self.sent_bytes as f64 * 8.0 / 1_000.0) / elapsed_seconds,
            pending_objects: pending.objects,
            pending_bytes: pending.bytes,
            max_pending_objects: self.max_pending_objects,
            last_write_ms: self.write_samples_ms.last().map(|value| *value as f64),
            write_p50_ms: crate::sender::sorted_percentile_ms(&samples, 0.50) as f64,
            write_p95_ms: crate::sender::sorted_percentile_ms(&samples, 0.95) as f64,
            max_write_ms: samples.last().copied().unwrap_or_default() as f64,
            last_object_age_ms: self.last_object_age_ms.map(|value| value as f64),
            max_object_age_ms: self.max_object_age_ms as f64,
            dropped_objects: self.dropped_objects,
            dropped_video_delta_objects: self.dropped_video_delta_objects,
            drop_reason_writer_missing: 0,
            drop_reason_pending_limit: self.dropped_pending_limit_objects,
            drop_reason_object_age: self
                .dropped_video_delta_objects
                .saturating_sub(self.dropped_pending_limit_objects)
                .saturating_sub(self.dropped_severe_congestion_objects)
                .saturating_sub(self.dropped_dependency_objects),
            drop_reason_writer_slow: 0,
            drop_reason_severe_congestion: self.dropped_severe_congestion_objects,
            drop_reason_dependency: self.dropped_dependency_objects,
            datagram_preferred_objects: self.datagram_preferred_objects,
            datagram_fallback_objects: self.datagram_fallback_objects,
            stream_sent_objects: self.stream_sent_objects,
            qoe_reports_sent: 0,
            qoe_reports_received: 0,
            qoe_adaptation_requests_received: self.adaptation_requests_received,
        }
    }

    pub fn record_adaptation_request(&mut self) {
        self.adaptation_requests_received = self.adaptation_requests_received.saturating_add(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{MediaCongestionPolicy, MediaCongestionState};

    fn report(metrics: &NativePublisherMetrics) -> NativePublisherTelemetryReport {
        metrics.telemetry_report(
            "camera/main/video".into(),
            "stream_first".into(),
            "normal".into(),
            "h264 1280x720@30 1000000bps".into(),
            Instant::now(),
            NativePendingMedia {
                objects: 2,
                bytes: 123,
                oldest_age_ms: 0,
            },
        )
    }

    fn sent(transport: NativeObjectTransport) -> NativePublishOutcome {
        NativePublishOutcome::Sent {
            transport,
            wire_bytes: 100,
            congestion: MediaCongestionPolicy::default()
                .decision_for_state(MediaCongestionState::Normal),
        }
    }

    #[test]
    fn preserves_transport_and_drop_reason_accounting() {
        let mut metrics = NativePublisherMetrics::default();
        for transport in [
            NativeObjectTransport::Datagram,
            NativeObjectTransport::Stream {
                datagram_fallback: false,
            },
            NativeObjectTransport::Stream {
                datagram_fallback: true,
            },
        ] {
            metrics.record(sent(transport), 10, 5);
        }
        for (reason, state) in [
            (NativeDropReason::ObjectAge, MediaCongestionState::Normal),
            (
                NativeDropReason::PendingLimit,
                MediaCongestionState::Guarded,
            ),
            (NativeDropReason::Dependency, MediaCongestionState::Severe),
            (NativeDropReason::Dependency, MediaCongestionState::Guarded),
        ] {
            metrics.record(
                NativePublishOutcome::DroppedVideoDelta {
                    age_ms: 20,
                    reason,
                    congestion: MediaCongestionPolicy::default().decision_for_state(state),
                },
                20,
                999,
            );
        }
        metrics.observe_pending(5);
        metrics.observe_pending(2);
        metrics.record_adaptation_request();
        let report = report(&metrics);
        assert_eq!(report.datagram_preferred_objects, 2);
        assert_eq!(report.datagram_fallback_objects, 1);
        assert_eq!(report.stream_sent_objects, 2);
        assert_eq!(report.dropped_objects, 4);
        assert_eq!(report.dropped_video_delta_objects, 4);
        assert_eq!(report.drop_reason_object_age, 1);
        assert_eq!(report.drop_reason_pending_limit, 1);
        assert_eq!(report.drop_reason_severe_congestion, 1);
        assert_eq!(report.drop_reason_dependency, 1);
        assert_eq!(report.pending_objects, 2);
        assert_eq!(report.pending_bytes, 123);
        assert_eq!(report.max_pending_objects, 5);
        assert_eq!(report.last_object_age_ms, Some(20.0));
        assert_eq!(report.max_object_age_ms, 20.0);
        assert_eq!(report.write_p95_ms, 5.0);
        assert_eq!(report.qoe_adaptation_requests_received, 1);
    }

    #[test]
    fn write_quantiles_use_the_latest_64_successful_send_samples() {
        let mut metrics = NativePublisherMetrics::default();
        let empty = report(&metrics);
        assert_eq!(empty.last_write_ms, None);
        assert_eq!(empty.write_p50_ms, 0.0);
        assert_eq!(empty.write_p95_ms, 0.0);
        assert_eq!(empty.max_write_ms, 0.0);
        let transport = NativeObjectTransport::Stream {
            datagram_fallback: false,
        };
        metrics.record(sent(transport), 0, 999);
        for write_ms in 1..=64 {
            metrics.record(sent(transport), 0, write_ms);
        }
        let report = report(&metrics);
        assert_eq!(report.last_write_ms, Some(64.0));
        assert_eq!(report.write_p50_ms, 32.0);
        assert_eq!(report.write_p95_ms, 61.0);
        assert_eq!(report.max_write_ms, 64.0);
        assert_eq!(report.stream_sent_objects, 65);
    }
}
