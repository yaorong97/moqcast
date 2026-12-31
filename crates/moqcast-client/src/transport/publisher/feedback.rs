//! QUIC sampling, congestion tracking and media rate control.
use super::Publisher;
use crate::{
    packet_loss_per_mille, percentile_ms, NativePendingMedia, NativeSenderController,
    NativeTransportFeedback, NativeTransportMetrics,
};
use moqcast_core::{
    MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState,
    MediaCongestionTracker, MediaCongestionUpdate, MediaRateControlMode, MediaRateController,
    MediaRateEstimate, MediaRateObservation, MediaRatePolicy,
};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
use wtransport::Connection;

pub(super) struct TransportSampler {
    packet_baseline: Option<(u64, u64)>,
    rtt_samples: VecDeque<(Instant, u64)>,
    rate_baseline: Option<(Instant, u64)>,
    sampled_at: Option<Instant>,
    latest: NativeTransportMetrics,
    feedback: NativeTransportFeedback,
    media_acked_bytes: u64,
    media_ack_sample_at: Instant,
    media_goodput_kbps: Option<u32>,
}

impl TransportSampler {
    pub(super) fn new() -> Self {
        Self {
            packet_baseline: None,
            rtt_samples: VecDeque::new(),
            rate_baseline: None,
            sampled_at: None,
            latest: NativeTransportMetrics::default(),
            feedback: NativeTransportFeedback::default(),
            media_acked_bytes: 0,
            media_ack_sample_at: Instant::now(),
            media_goodput_kbps: None,
        }
    }

    pub(super) fn smoothed_rtt_ms(&self) -> u64 {
        self.latest.smoothed_rtt_ms.unwrap_or(0)
    }

    pub(super) fn record_acknowledged(&mut self, bytes: u64) {
        self.media_acked_bytes += bytes;
        let elapsed_ms = self.media_ack_sample_at.elapsed().as_millis() as u64;
        if elapsed_ms >= 1_000 {
            self.media_goodput_kbps =
                Some((self.media_acked_bytes.saturating_mul(8) / elapsed_ms) as u32);
            self.media_acked_bytes = 0;
            self.media_ack_sample_at = Instant::now();
        }
    }

    fn sample(&mut self, connection: &Connection) -> NativeTransportMetrics {
        let now = Instant::now();
        if self
            .sampled_at
            .is_some_and(|sampled_at| now.duration_since(sampled_at) < Duration::from_secs(1))
        {
            return self.latest;
        }
        let stats = connection.quic_connection().stats();
        let sent = stats.path.sent_packets;
        let lost = stats.path.lost_packets;
        let packet_loss_per_mille = packet_loss_per_mille(self.packet_baseline, sent, lost);
        self.packet_baseline = Some((sent, lost));
        let rtt_ms = stats.path.rtt.as_millis() as u64;
        self.rtt_samples.push_back((now, rtt_ms));
        while self
            .rtt_samples
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= Duration::from_secs(10))
        {
            self.rtt_samples.pop_front();
        }
        let min_rtt_ms = self.rtt_samples.iter().map(|(_, rtt)| *rtt).min();
        let send_rate_kbps = self
            .rate_baseline
            .and_then(|(previous_at, previous_bytes)| {
                let elapsed_ms = now.duration_since(previous_at).as_millis() as u64;
                let delta_bytes = stats.udp_tx.bytes.saturating_sub(previous_bytes);
                (elapsed_ms > 0)
                    .then(|| ((delta_bytes.saturating_mul(8_000)) / elapsed_ms / 1_000) as u32)
            });
        self.rate_baseline = Some((now, stats.udp_tx.bytes));
        let metrics = NativeTransportMetrics {
            smoothed_rtt_ms: Some(rtt_ms),
            min_rtt_ms,
            queue_delay_ms: min_rtt_ms.map(|min| rtt_ms.saturating_sub(min)),
            packet_loss_per_mille,
            congestion_window_bytes: Some(stats.path.cwnd),
            congestion_events: Some(stats.path.congestion_events),
            send_rate_kbps,
            acknowledged_goodput_kbps: self
                .feedback
                .acknowledged_goodput_kbps
                .or(self.media_goodput_kbps),
            at_send_capacity: self.feedback.at_send_capacity,
            pto_count: self.feedback.pto_count,
        };
        self.sampled_at = Some(now);
        self.latest = metrics;
        metrics
    }
}

pub(super) struct Adaptation {
    congestion_tracker: MediaCongestionTracker,
    // Both controllers use the same monotonic clock.
    congestion_clock: Instant,
    write_samples_ms: Vec<u64>,
    media_rate_controller: MediaRateController,
    media_rate_control_mode: MediaRateControlMode,
    current_video_bitrate_bps: u32,
    last_estimate: Option<(Instant, MediaRateEstimate)>,
    recovery_healthy: bool,
}

impl Adaptation {
    pub(super) fn new(congestion_policy: MediaCongestionPolicy) -> Self {
        let policy = MediaRatePolicy::default();
        Self {
            congestion_tracker: MediaCongestionTracker::new(0),
            congestion_clock: Instant::now(),
            write_samples_ms: Vec::new(),
            media_rate_controller: MediaRateController::new(policy, congestion_policy),
            media_rate_control_mode: MediaRateControlMode::Shadow,
            current_video_bitrate_bps: policy.max_bitrate_bps,
            last_estimate: None,
            recovery_healthy: false,
        }
    }

    // Congestion is updated for every object. Rate estimates use a one-second cadence.
    pub(super) fn observe(
        &mut self,
        controller: &NativeSenderController,
        transport: NativeTransportMetrics,
        pending: NativePendingMedia,
        age_ms: u64,
    ) -> MediaCongestionUpdate {
        let now = Instant::now();
        let now_ms = now.duration_since(self.congestion_clock).as_millis() as u64;
        let congestion = MediaCongestionSignals {
            write_p95_ms: percentile_ms(&self.write_samples_ms, 0.95),
            pending_objects: pending.objects,
            oldest_object_age_ms: pending.oldest_age_ms.max(age_ms),
        };
        let mut policy = controller.policy();
        if self.media_rate_control_mode == MediaRateControlMode::Enforced {
            policy.timing.recovery_hold_ms = policy.timing.recovery_hold_ms.min(5_000);
        }
        let update = self.congestion_tracker.observe(
            &policy,
            now_ms,
            congestion,
            transport.congestion_signals(),
        );
        // Count clean samples while the latched state is still recovering.
        self.recovery_healthy = update.desired_state == MediaCongestionState::Normal
            && congestion.pending_objects <= 2
            && u128::from(congestion.write_p95_ms) * 5
                < u128::from(policy.thresholds.guarded_write_p95_ms) * 3
            && u128::from(congestion.oldest_object_age_ms) * 2
                < u128::from(policy.thresholds.guarded_object_age_ms)
            && transport.queue_delay_ms.unwrap_or_default() < 50
            && transport.pto_count.unwrap_or_default() == 0;
        if self.media_rate_control_mode != MediaRateControlMode::Off
            && self
                .last_estimate
                .as_ref()
                .is_none_or(|(at, _)| now.duration_since(*at) >= Duration::from_secs(1))
        {
            let estimate = self.media_rate_controller.observe(MediaRateObservation {
                now_ms,
                current_bitrate_bps: self.current_video_bitrate_bps,
                congestion,
                transport: transport.rate_signals(),
            });
            self.last_estimate = Some((now, estimate));
        }
        update
    }

    pub(super) fn promote_severe(
        &mut self,
        policy: &MediaCongestionPolicy,
    ) -> MediaCongestionUpdate {
        self.recovery_healthy = false;
        let now_ms = self.congestion_clock.elapsed().as_millis() as u64;
        self.congestion_tracker
            .promote_immediately(policy, now_ms, MediaCongestionState::Severe)
    }
}

impl Publisher {
    /// Returns normalized QUIC path metrics available from wtransport/quinn.
    /// Packet loss is calculated over the interval since the previous sample.
    pub fn transport_metrics(&mut self) -> NativeTransportMetrics {
        self.transport.sample(&self.connection)
    }

    pub fn transport_signals(&mut self) -> moqcast_core::MediaTransportSignals {
        self.transport_metrics().congestion_signals()
    }

    pub fn set_current_video_bitrate_bps(&mut self, bitrate_bps: u32) {
        if self.adaptation.media_rate_control_mode == MediaRateControlMode::Enforced
            && bitrate_bps < self.adaptation.current_video_bitrate_bps
        {
            self.adaptation
                .media_rate_controller
                .note_profile_downshift();
        }
        self.adaptation.current_video_bitrate_bps = bitrate_bps.max(1);
    }

    pub fn set_transport_feedback(&mut self, feedback: NativeTransportFeedback) {
        self.transport.feedback = feedback;
        self.transport.sampled_at = None;
    }

    pub fn set_media_rate_control_mode(&mut self, mode: MediaRateControlMode) {
        self.adaptation.media_rate_control_mode = mode;
        if mode == MediaRateControlMode::Off {
            self.adaptation.last_estimate = None;
        }
    }

    pub fn set_media_rate_policy(&mut self, policy: MediaRatePolicy) {
        self.adaptation.current_video_bitrate_bps = self
            .adaptation
            .current_video_bitrate_bps
            .clamp(policy.min_bitrate_bps, policy.max_bitrate_bps);
        self.adaptation.media_rate_controller =
            MediaRateController::new(policy, self.controller.policy());
        self.adaptation.last_estimate = None;
    }

    pub fn media_rate_estimate(&self) -> Option<&MediaRateEstimate> {
        self.adaptation
            .last_estimate
            .as_ref()
            .map(|(_, estimate)| estimate)
    }

    /// Latest unlatched queue and path health, for timing encoder recovery.
    pub fn recovery_healthy(&self) -> bool {
        self.adaptation.recovery_healthy
    }

    pub fn congestion_state(&self) -> MediaCongestionState {
        self.adaptation.congestion_tracker.state()
    }

    pub fn congestion_decision(&self) -> MediaCongestionDecision {
        self.congestion_decision_for_state(self.congestion_state())
    }

    pub fn congestion_decision_for_state(
        &self,
        state: MediaCongestionState,
    ) -> MediaCongestionDecision {
        self.controller.policy().decision_for_state(state)
    }

    pub fn congestion_policy(&self) -> MediaCongestionPolicy {
        self.controller.policy()
    }

    pub(super) fn record_write_sample(&mut self, elapsed: Duration) {
        let sample_ms = elapsed.as_millis() as u64;
        self.adaptation.write_samples_ms.push(sample_ms);
        const WRITE_SAMPLE_WINDOW: usize = 64;
        if self.adaptation.write_samples_ms.len() > WRITE_SAMPLE_WINDOW {
            self.adaptation.write_samples_ms.remove(0);
        }
        // A single stalled write bypasses the congestion promotion hold time.
        let severe_p95 = self.controller.policy().thresholds.severe_write_p95_ms;
        if sample_ms >= severe_p95 && self.congestion_state() != MediaCongestionState::Severe {
            self.promote_severe_after_writer_stall();
        }
    }
}
