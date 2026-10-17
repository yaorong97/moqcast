use moqcast_client::{
    NativeDropReason, NativeObjectTransport, NativePendingMedia, NativePublishOutcome,
    NativePublisherTelemetryReport,
};
use std::time::Instant;

#[derive(Default)]
pub(crate) struct PublisherMetrics {
    sent_bytes: u64,
    sent_objects: u64,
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
    pub(crate) last_report_at: Option<Instant>,
}

impl PublisherMetrics {
    pub(crate) fn record(
        &mut self,
        outcome: NativePublishOutcome,
        object_age_ms: u64,
        write_ms: u64,
    ) {
        self.last_object_age_ms = Some(object_age_ms);
        self.max_object_age_ms = self.max_object_age_ms.max(object_age_ms);
        match outcome {
            NativePublishOutcome::Sent {
                transport,
                wire_bytes,
                ..
            } => {
                self.sent_objects = self.sent_objects.saturating_add(1);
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
            NativePublishOutcome::DroppedVideoDelta {
                reason, congestion, ..
            } => {
                self.dropped_objects = self.dropped_objects.saturating_add(1);
                self.dropped_video_delta_objects =
                    self.dropped_video_delta_objects.saturating_add(1);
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

    pub(crate) fn observe_pending(&mut self, objects: usize) {
        self.max_pending_objects = self.max_pending_objects.max(objects);
    }

    pub(crate) fn telemetry_report(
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
        let percentile = |quantile: f64| -> f64 {
            if samples.is_empty() {
                return 0.0;
            }
            let index = ((samples.len() as f64 * quantile).ceil() as usize)
                .saturating_sub(1)
                .min(samples.len() - 1);
            samples[index] as f64
        };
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
            write_p50_ms: percentile(0.50),
            write_p95_ms: percentile(0.95),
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

    pub(crate) fn record_adaptation_request(&mut self) {
        self.adaptation_requests_received = self.adaptation_requests_received.saturating_add(1);
    }
}
