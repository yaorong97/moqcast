//! Native sending decisions, backpressure observations, and transport feedback.

use moqcast_core::{
    MediaCongestionDecision, MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState,
    MediaCongestionTracker, MediaRateTransportSignals, MediaTransportSignals, ObjectPriority,
    PayloadKind,
};
use std::time::{SystemTime, UNIX_EPOCH};

/// Wall-clock age (in ms) of a media object whose capture timestamp is given
/// in Unix-epoch microseconds. A zero capture timestamp (the codec's
/// "unknown" marker) is reported as 0 ms instead of wrapping to a huge
/// duration, which would otherwise block the congestion tracker.
pub(crate) fn object_age_ms(capture_timestamp_us: u64) -> u64 {
    if capture_timestamp_us == 0 {
        return 0;
    }
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_micros() as u64)
        .unwrap_or(capture_timestamp_us);
    now_us.saturating_sub(capture_timestamp_us) / 1_000
}

pub(crate) fn packet_loss_per_mille(
    previous: Option<(u64, u64)>,
    sent: u64,
    lost: u64,
) -> Option<u16> {
    previous.and_then(|(previous_sent, previous_lost)| {
        let sent_delta = sent.saturating_sub(previous_sent);
        let lost_delta = lost.saturating_sub(previous_lost);
        (sent_delta > 0).then(|| (lost_delta.saturating_mul(1_000) / sent_delta).min(1_000) as u16)
    })
}

/// Quantile (0..=1) over a slice of millisecond samples, using ceil-indexing
/// so the result is a value that actually appears in the input. Used to feed
/// `write_p95_ms` into the congestion tracker; an empty window yields 0.
pub(crate) fn percentile_ms(values: &[u64], quantile: f64) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted_percentile_ms(&sorted, quantile)
}

/// The input must be sorted in ascending order.
pub(crate) fn sorted_percentile_ms(sorted: &[u64], quantile: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() as f64 * quantile).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[index]
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VideoDeltaTransportMode {
    #[default]
    StreamFirst,
    DatagramFirst,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeSenderControllerConfig {
    pub video_delta_transport_mode: VideoDeltaTransportMode,
}

impl Default for NativeSenderControllerConfig {
    fn default() -> Self {
        Self {
            video_delta_transport_mode: VideoDeltaTransportMode::StreamFirst,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeSenderControllerDecision {
    pub prefer_datagram: bool,
    pub fallback_to_stream: bool,
    pub congestion: MediaCongestionDecision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeSenderController {
    config: NativeSenderControllerConfig,
    policy: MediaCongestionPolicy,
}

impl NativeSenderController {
    pub fn new(config: NativeSenderControllerConfig) -> Self {
        Self::with_policy(config, MediaCongestionPolicy::default())
    }

    /// Uses the policy negotiated by Signaling so native applications do not
    /// copy media congestion thresholds into every platform shell.
    pub fn with_policy(
        config: NativeSenderControllerConfig,
        policy: MediaCongestionPolicy,
    ) -> Self {
        Self { config, policy }
    }

    pub fn decide(
        &self,
        priority: ObjectPriority,
        payload_kind: PayloadKind,
        payload_bytes: usize,
        max_datagram_size: usize,
    ) -> NativeSenderControllerDecision {
        self.decide_with_congestion(
            priority,
            payload_kind,
            payload_bytes,
            max_datagram_size,
            MediaCongestionSignals {
                write_p95_ms: 0,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
        )
    }

    pub fn decide_with_congestion(
        &self,
        priority: ObjectPriority,
        payload_kind: PayloadKind,
        payload_bytes: usize,
        max_datagram_size: usize,
        signals: MediaCongestionSignals,
    ) -> NativeSenderControllerDecision {
        let congestion = self.policy.decide(signals);
        let prefer_datagram = self.prefers_datagram(priority, payload_kind);
        NativeSenderControllerDecision {
            prefer_datagram,
            fallback_to_stream: prefer_datagram && payload_bytes > max_datagram_size,
            congestion,
        }
    }

    pub(crate) fn prefers_datagram(
        &self,
        priority: ObjectPriority,
        payload_kind: PayloadKind,
    ) -> bool {
        payload_kind == PayloadKind::EncodedAudioBatch
            || (priority == ObjectPriority::VideoDelta
                && self.config.video_delta_transport_mode == VideoDeltaTransportMode::DatagramFirst)
    }

    pub fn congestion_decision(&self, signals: MediaCongestionSignals) -> MediaCongestionDecision {
        self.policy.decide(signals)
    }

    pub fn congestion_decision_with_transport(
        &self,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> MediaCongestionDecision {
        self.policy.decide_with_transport(signals, transport)
    }

    pub fn policy(&self) -> MediaCongestionPolicy {
        self.policy
    }

    pub fn video_delta_transport_mode(&self) -> VideoDeltaTransportMode {
        self.config.video_delta_transport_mode
    }

    /// Mirrors the Web sender's pre-send drop rules for an independent video
    /// delta: an expired object, an object count at the state's pending limit,
    /// or a pending byte budget that this object would exceed. Audio and
    /// keyframes are never dropped by this rule.
    pub fn video_delta_drop_reason(
        &self,
        decision: &MediaCongestionDecision,
        object_age_ms: u64,
        pending: NativePendingMedia,
        payload_bytes: usize,
    ) -> Option<NativeDropReason> {
        if decision
            .video_delta_max_age_ms
            .is_some_and(|max_age_ms| object_age_ms >= max_age_ms)
        {
            return Some(NativeDropReason::ObjectAge);
        }
        let pending_limit = decision.pending_limit.min(
            self.policy
                .queue_limits
                .max_pending_objects
                .saturating_sub(1),
        );
        if pending.objects >= pending_limit
            || pending.bytes.saturating_add(payload_bytes) > MAX_PENDING_MEDIA_BYTES
        {
            return Some(NativeDropReason::PendingLimit);
        }
        None
    }

    pub fn observe_congestion(
        &self,
        tracker: &mut MediaCongestionTracker,
        now_ms: u64,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> moqcast_core::MediaCongestionUpdate {
        tracker.observe(&self.policy, now_ms, signals, transport)
    }
}

pub type NativeCongestionState = MediaCongestionState;
pub type NativeCongestionTracker = MediaCongestionTracker;

/// Upper bound on media bytes waiting to be written, matching the Web sender.
pub const MAX_PENDING_MEDIA_BYTES: usize = 2 * 1024 * 1024;

/// Why the SDK declined to send a video delta. Matches the Web drop reasons
/// reported in publisher telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeDropReason {
    /// The delta is older than the current state's `video_delta_max_age_ms`.
    ObjectAge,
    /// Pending objects or bytes reached the current state's limit.
    PendingLimit,
    /// An earlier delta in the group was dropped, or severe congestion cut
    /// the group; the track waits for the next keyframe.
    Dependency,
}

impl NativeDropReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ObjectAge => "object_age",
            Self::PendingLimit => "pending_limit",
            Self::Dependency => "dependency",
        }
    }
}

/// Outcome of publishing one media object, including transport and congestion decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativePublishOutcome {
    /// Accepted for delivery; a stream may subsequently expire before ACK.
    Sent {
        transport: NativeObjectTransport,
        wire_bytes: usize,
        congestion: MediaCongestionDecision,
    },
    DroppedMedia {
        priority: ObjectPriority,
        age_ms: u64,
        reason: NativeDropReason,
        congestion: MediaCongestionDecision,
    },
    /// The delta was not sent and later deltas of the track are dropped until
    /// a keyframe is published. The platform shell should ask its encoder for
    /// a keyframe, as the Web sender does.
    DroppedVideoDelta {
        age_ms: u64,
        reason: NativeDropReason,
        congestion: MediaCongestionDecision,
    },
}

impl NativePublishOutcome {
    pub const fn congestion(&self) -> MediaCongestionDecision {
        match self {
            Self::Sent { congestion, .. }
            | Self::DroppedVideoDelta { congestion, .. }
            | Self::DroppedMedia { congestion, .. } => *congestion,
        }
    }

    /// `true` when the shell must request a keyframe to resume the track.
    pub const fn requires_keyframe(&self) -> bool {
        matches!(
            self,
            Self::DroppedVideoDelta { .. }
                | Self::DroppedMedia {
                    priority: ObjectPriority::VideoDelta | ObjectPriority::VideoKeyframe,
                    ..
                }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeObjectTransport {
    Datagram,
    Stream { datagram_fallback: bool },
}

/// Native QUIC metrics normalized for platform shells. Quinn 0.11 exposes
/// RTT, cwnd, congestion events and sent/lost packet counters. It does not
/// expose ACK goodput, pacing rate or PTO counters, so those are intentionally
/// absent from this SDK surface rather than reported as zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NativeTransportMetrics {
    pub smoothed_rtt_ms: Option<u64>,
    pub min_rtt_ms: Option<u64>,
    pub queue_delay_ms: Option<u64>,
    pub packet_loss_per_mille: Option<u16>,
    pub congestion_window_bytes: Option<u64>,
    pub congestion_events: Option<u64>,
    /// Estimated bytes sent per second from Quinn UDP counters. This is a
    /// throughput observation, not a capacity estimate or ACK goodput.
    pub send_rate_kbps: Option<u32>,
    pub acknowledged_goodput_kbps: Option<u32>,
    pub at_send_capacity: Option<bool>,
    pub pto_count: Option<u32>,
}

impl NativeTransportMetrics {
    pub(crate) fn congestion_signals(self) -> MediaTransportSignals {
        MediaTransportSignals {
            smoothed_rtt_ms: self.smoothed_rtt_ms,
            queue_delay_ms: self.queue_delay_ms,
            packet_loss_per_mille: self.packet_loss_per_mille,
            estimated_send_rate_kbps: None,
            pto_count: self.pto_count.unwrap_or_default(),
        }
    }

    /// Broader transport surface for the rate controller. The QUIC counters
    /// are reused; `estimated_send_rate_kbps` is only reported when the
    /// transport has explicitly signalled `at_send_capacity = true`, so
    /// the controller never mistakes raw send throughput for capacity.
    pub(crate) fn rate_signals(self) -> MediaRateTransportSignals {
        MediaRateTransportSignals {
            packet_loss_per_mille: self.packet_loss_per_mille,
            queue_delay_ms: self.queue_delay_ms,
            pto_count: self.pto_count,
            acknowledged_goodput_kbps: self.acknowledged_goodput_kbps,
            at_send_capacity: self.at_send_capacity,
            estimated_send_rate_kbps: None,
            congestion_window_bytes: self.congestion_window_bytes,
            congestion_events: self.congestion_events,
            ..MediaRateTransportSignals::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NativeTransportFeedback {
    pub acknowledged_goodput_kbps: Option<u32>,
    pub at_send_capacity: Option<bool>,
    pub pto_count: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NativePendingMedia {
    pub objects: usize,
    pub bytes: usize,
    pub oldest_age_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_packet_loss_signal_uses_sampling_delta() {
        assert_eq!(packet_loss_per_mille(None, 100, 20), None);
        assert_eq!(packet_loss_per_mille(Some((100, 20)), 200, 30), Some(100));
        assert_eq!(packet_loss_per_mille(Some((200, 30)), 200, 30), None);
    }

    #[test]
    fn native_sender_controller_defaults_video_delta_to_stream_first() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());

        let decision = controller.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
        );

        assert!(!decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_can_enable_datagram_first_for_video_delta() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let decision = controller.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
        );

        assert!(decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_falls_back_when_datagram_is_too_large() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let decision = controller.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            2000,
            1200,
        );

        assert!(decision.prefer_datagram);
        assert!(decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_prefers_datagram_for_audio_batches() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());

        let decision = controller.decide(
            ObjectPriority::Audio,
            PayloadKind::EncodedAudioBatch,
            200,
            1200,
        );

        assert!(decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_keeps_keyframes_on_stream() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let decision = controller.decide(
            ObjectPriority::VideoKeyframe,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
        );

        assert!(!decision.prefer_datagram);
        assert!(!decision.fallback_to_stream);
    }

    #[test]
    fn native_sender_controller_exposes_the_shared_congestion_policy_decision() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
        let decision = controller.decide_with_congestion(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1200,
            MediaCongestionSignals {
                write_p95_ms: 140,
                pending_objects: 0,
                oldest_object_age_ms: 0,
            },
        );

        assert_eq!(decision.congestion.state, MediaCongestionState::Congested);
        assert_eq!(decision.congestion.video_delta_max_age_ms, Some(120));
    }

    #[test]
    fn native_sender_controller_matches_web_datagram_priority_policy() {
        let stream_first = NativeSenderController::new(NativeSenderControllerConfig::default());
        let datagram_first = NativeSenderController::new(NativeSenderControllerConfig {
            video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
        });

        let audio = stream_first.decide(
            ObjectPriority::Audio,
            PayloadKind::EncodedAudioBatch,
            400,
            1_200,
        );
        let keyframe = datagram_first.decide(
            ObjectPriority::VideoKeyframe,
            PayloadKind::EncodedVideoChunk,
            400,
            1_200,
        );
        let delta = datagram_first.decide(
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            400,
            1_200,
        );

        assert!(audio.prefer_datagram);
        assert!(!keyframe.prefer_datagram);
        assert!(delta.prefer_datagram);
    }

    fn decision_for_state(state: MediaCongestionState) -> MediaCongestionDecision {
        MediaCongestionPolicy::default().decision_for_state(state)
    }

    #[test]
    fn video_delta_drop_reason_triggers_on_age() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
        let decision = decision_for_state(MediaCongestionState::Guarded);
        let pending = NativePendingMedia {
            objects: 0,
            bytes: 0,
            oldest_age_ms: 0,
        };

        assert_eq!(
            controller.video_delta_drop_reason(&decision, 1_000, pending, 1_000),
            Some(NativeDropReason::ObjectAge),
        );
    }

    #[test]
    fn video_delta_drop_reason_enforces_pending_count_and_bytes() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
        let decision = decision_for_state(MediaCongestionState::Congested);
        let pending = NativePendingMedia {
            objects: decision.pending_limit,
            bytes: 0,
            oldest_age_ms: 0,
        };
        assert_eq!(
            controller.video_delta_drop_reason(&decision, 10, pending, 1),
            Some(NativeDropReason::PendingLimit),
        );

        let byte_budget = NativePendingMedia {
            objects: 0,
            bytes: MAX_PENDING_MEDIA_BYTES,
            oldest_age_ms: 0,
        };
        assert_eq!(
            controller.video_delta_drop_reason(&decision, 0, byte_budget, 1),
            Some(NativeDropReason::PendingLimit),
        );
    }

    #[test]
    fn video_delta_drop_reason_caps_pending_objects_below_state_limit() {
        let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
        // Severe caps objects at 1; max-pending - 1 is also 7. The effective
        // limit must be the smaller of the two, not max-pending-1.
        let decision = decision_for_state(MediaCongestionState::Severe);
        let pending = NativePendingMedia {
            objects: decision.pending_limit,
            bytes: 0,
            oldest_age_ms: 0,
        };
        assert_eq!(
            controller.video_delta_drop_reason(&decision, 0, pending, 1),
            Some(NativeDropReason::PendingLimit),
        );
    }
}
