use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Shared application-level congestion policy. QUIC remains responsible for
/// transport congestion control; this policy maps its observable symptoms to
/// media-aware actions that every MoqCast client can apply consistently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MediaCongestionPolicy {
    #[serde(flatten)]
    pub thresholds: CongestionThresholds,
    #[serde(flatten)]
    pub queue_limits: CongestionQueueLimits,
    #[serde(flatten)]
    pub profile_actions: CongestionProfileActions,
    #[serde(flatten)]
    pub timing: CongestionTiming,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionThresholds {
    pub write_sample_window: u32,
    pub guarded_write_p95_ms: u64,
    pub congested_write_p95_ms: u64,
    pub severe_write_p95_ms: u64,
    pub guarded_rtt_ms: u64,
    pub congested_rtt_ms: u64,
    pub severe_rtt_ms: u64,
    pub guarded_loss_per_mille: u16,
    pub congested_loss_per_mille: u16,
    pub severe_loss_per_mille: u16,
    pub severe_pto_count: u32,
    /// Queueing delay thresholds used by the media rate controller. These are
    /// separate from RTT thresholds because min-RTT subtraction is optional.
    pub guarded_queue_delay_ms: u64,
    pub congested_queue_delay_ms: u64,
    pub severe_queue_delay_ms: u64,
    pub rate_congested_pto_count: u32,
    pub rate_severe_pto_count: u32,
    pub send_rate_safety_margin_per_mille: u16,
    pub guarded_pending_objects: usize,
    pub congested_pending_objects: usize,
    pub severe_pending_objects: usize,
    pub guarded_object_age_ms: u64,
    pub congested_object_age_ms: u64,
    pub severe_object_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionQueueLimits {
    pub max_pending_objects: usize,
    pub guarded_pending_limit: usize,
    pub congested_pending_limit: usize,
    pub severe_pending_limit: usize,
    pub normal_delta_max_age_ms: u64,
    pub guarded_delta_max_age_ms: u64,
    pub congested_delta_max_age_ms: u64,
    pub severe_delta_max_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionProfileActions {
    pub guarded_video_profile_downshift_steps: u8,
    pub congested_video_profile_downshift_steps: u8,
    pub severe_video_profile_downshift_steps: u8,
    pub guarded_video_fps_scale_per_mille: u16,
    pub congested_video_fps_scale_per_mille: u16,
    pub severe_video_fps_scale_per_mille: u16,
    pub guarded_video_bitrate_scale_per_mille: u16,
    pub congested_video_bitrate_scale_per_mille: u16,
    pub severe_video_bitrate_scale_per_mille: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CongestionTiming {
    pub promote_hold_ms: u64,
    pub recovery_hold_ms: u64,
    pub profile_min_switch_interval_ms: u64,
    pub profile_downgrade_hold_ms: u64,
    pub profile_upgrade_hold_ms: u64,
}

impl Default for MediaCongestionPolicy {
    fn default() -> Self {
        Self {
            thresholds: CongestionThresholds {
                write_sample_window: 64,
                guarded_write_p95_ms: 60,
                congested_write_p95_ms: 120,
                severe_write_p95_ms: 250,
                guarded_rtt_ms: 250,
                congested_rtt_ms: 500,
                severe_rtt_ms: 1_000,
                guarded_loss_per_mille: 10,
                congested_loss_per_mille: 30,
                severe_loss_per_mille: 100,
                severe_pto_count: 3,
                guarded_queue_delay_ms: 50,
                congested_queue_delay_ms: 100,
                severe_queue_delay_ms: 200,
                rate_congested_pto_count: 1,
                rate_severe_pto_count: 2,
                send_rate_safety_margin_per_mille: 800,
                guarded_pending_objects: 4,
                congested_pending_objects: 6,
                severe_pending_objects: 8,
                guarded_object_age_ms: 300,
                congested_object_age_ms: 600,
                severe_object_age_ms: 1_000,
            },
            queue_limits: CongestionQueueLimits {
                max_pending_objects: 8,
                guarded_pending_limit: 6,
                congested_pending_limit: 4,
                severe_pending_limit: 1,
                normal_delta_max_age_ms: 250,
                guarded_delta_max_age_ms: 180,
                congested_delta_max_age_ms: 120,
                severe_delta_max_age_ms: 80,
            },
            profile_actions: CongestionProfileActions {
                guarded_video_profile_downshift_steps: 1,
                congested_video_profile_downshift_steps: 2,
                severe_video_profile_downshift_steps: 3,
                guarded_video_fps_scale_per_mille: 1_000,
                congested_video_fps_scale_per_mille: 800,
                severe_video_fps_scale_per_mille: 500,
                guarded_video_bitrate_scale_per_mille: 800,
                congested_video_bitrate_scale_per_mille: 600,
                severe_video_bitrate_scale_per_mille: 400,
            },
            timing: CongestionTiming {
                promote_hold_ms: 500,
                recovery_hold_ms: 15_000,
                profile_min_switch_interval_ms: 1_000,
                profile_downgrade_hold_ms: 500,
                profile_upgrade_hold_ms: 45_000,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaCongestionState {
    Normal,
    Guarded,
    Congested,
    Severe,
}

impl MediaCongestionState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Guarded => "guarded",
            Self::Congested => "congested",
            Self::Severe => "severe",
        }
    }

    pub const fn rank(self) -> u8 {
        match self {
            Self::Normal => 0,
            Self::Guarded => 1,
            Self::Congested => 2,
            Self::Severe => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionSignals {
    pub write_p95_ms: u64,
    pub pending_objects: usize,
    pub oldest_object_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MediaTransportSignals {
    pub smoothed_rtt_ms: Option<u64>,
    pub packet_loss_per_mille: Option<u16>,
    pub estimated_send_rate_kbps: Option<u32>,
    pub pto_count: u32,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionDecision {
    pub state: MediaCongestionState,
    pub pending_limit: usize,
    /// `None` means a video delta does not expire solely because of age.
    pub video_delta_max_age_ms: Option<u64>,
    /// Relative to the application's nominal video profile.
    pub video_profile_downshift_steps: u8,
    pub video_fps_scale_per_mille: u16,
    /// Relative to the application's nominal video bitrate.
    pub video_bitrate_scale_per_mille: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionUpdate {
    pub previous_state: MediaCongestionState,
    pub desired_state: MediaCongestionState,
    pub decision: MediaCongestionDecision,
    pub changed: bool,
    pub dwell_ms: u64,
    pub candidate_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaCongestionTracker {
    state: MediaCongestionState,
    state_since_ms: u64,
    candidate_state: Option<MediaCongestionState>,
    candidate_since_ms: u64,
}

impl MediaCongestionTracker {
    pub const fn new(now_ms: u64) -> Self {
        Self {
            state: MediaCongestionState::Normal,
            state_since_ms: now_ms,
            candidate_state: None,
            candidate_since_ms: now_ms,
        }
    }

    pub const fn state(&self) -> MediaCongestionState {
        self.state
    }

    pub const fn state_since_ms(&self) -> u64 {
        self.state_since_ms
    }

    pub fn observe(
        &mut self,
        policy: &MediaCongestionPolicy,
        now_ms: u64,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> MediaCongestionUpdate {
        let previous_state = self.state;
        let desired_state = policy.decide_with_transport(signals, transport).state;
        let dwell_ms = now_ms.saturating_sub(self.state_since_ms);
        let mut candidate_age_ms = 0;

        if desired_state == self.state {
            self.candidate_state = None;
        } else {
            if self.candidate_state != Some(desired_state) {
                self.candidate_state = Some(desired_state);
                self.candidate_since_ms = now_ms;
            }
            candidate_age_ms = now_ms.saturating_sub(self.candidate_since_ms);
            let required_hold_ms = if desired_state.rank() < self.state.rank() {
                policy.timing.recovery_hold_ms
            } else {
                policy.timing.promote_hold_ms
            };
            if candidate_age_ms >= required_hold_ms {
                self.state = desired_state;
                self.state_since_ms = now_ms;
                self.candidate_state = None;
            }
        }

        MediaCongestionUpdate {
            previous_state,
            desired_state,
            decision: policy.decision_for_state(self.state),
            changed: self.state != previous_state,
            dwell_ms,
            candidate_age_ms,
        }
    }

    /// Promotes without waiting for `promote_hold_ms`. Reserved for a single
    /// unambiguous sample, such as one write exceeding the severe p95
    /// threshold. Never lowers the state; recovery keeps its normal hold.
    pub fn promote_immediately(
        &mut self,
        policy: &MediaCongestionPolicy,
        now_ms: u64,
        target: MediaCongestionState,
    ) -> MediaCongestionUpdate {
        let previous_state = self.state;
        let dwell_ms = now_ms.saturating_sub(self.state_since_ms);
        let changed = target.rank() > self.state.rank();
        if changed {
            self.state = target;
            self.state_since_ms = now_ms;
            self.candidate_state = None;
        }
        MediaCongestionUpdate {
            previous_state,
            desired_state: target,
            decision: policy.decision_for_state(self.state),
            changed,
            dwell_ms,
            candidate_age_ms: 0,
        }
    }
}

impl MediaCongestionPolicy {
    pub fn decide(&self, signals: MediaCongestionSignals) -> MediaCongestionDecision {
        self.decide_with_transport(signals, MediaTransportSignals::default())
    }

    pub fn decide_with_transport(
        &self,
        signals: MediaCongestionSignals,
        transport: MediaTransportSignals,
    ) -> MediaCongestionDecision {
        let queue_state = if signals.write_p95_ms >= self.thresholds.severe_write_p95_ms
            || signals.pending_objects >= self.thresholds.severe_pending_objects
            || signals.oldest_object_age_ms >= self.thresholds.severe_object_age_ms
        {
            MediaCongestionState::Severe
        } else if signals.write_p95_ms >= self.thresholds.congested_write_p95_ms
            || signals.pending_objects >= self.thresholds.congested_pending_objects
            || signals.oldest_object_age_ms >= self.thresholds.congested_object_age_ms
        {
            MediaCongestionState::Congested
        } else if signals.write_p95_ms >= self.thresholds.guarded_write_p95_ms
            || signals.pending_objects >= self.thresholds.guarded_pending_objects
            || signals.oldest_object_age_ms >= self.thresholds.guarded_object_age_ms
        {
            MediaCongestionState::Guarded
        } else {
            MediaCongestionState::Normal
        };
        let transport_state = if transport.pto_count >= self.thresholds.severe_pto_count
            || transport
                .smoothed_rtt_ms
                .is_some_and(|value| value >= self.thresholds.severe_rtt_ms)
            || transport
                .packet_loss_per_mille
                .is_some_and(|value| value >= self.thresholds.severe_loss_per_mille)
        {
            MediaCongestionState::Severe
        } else if transport
            .smoothed_rtt_ms
            .is_some_and(|value| value >= self.thresholds.congested_rtt_ms)
            || transport
                .packet_loss_per_mille
                .is_some_and(|value| value >= self.thresholds.congested_loss_per_mille)
        {
            MediaCongestionState::Congested
        } else if transport
            .smoothed_rtt_ms
            .is_some_and(|value| value >= self.thresholds.guarded_rtt_ms)
            || transport
                .packet_loss_per_mille
                .is_some_and(|value| value >= self.thresholds.guarded_loss_per_mille)
        {
            MediaCongestionState::Guarded
        } else {
            MediaCongestionState::Normal
        };
        let state = if queue_state.rank() >= transport_state.rank() {
            queue_state
        } else {
            transport_state
        };
        self.decision_for_state(state)
    }

    pub fn decision_for_state(&self, state: MediaCongestionState) -> MediaCongestionDecision {
        let (
            pending_limit,
            video_delta_max_age_ms,
            video_profile_downshift_steps,
            video_fps_scale_per_mille,
            video_bitrate_scale_per_mille,
        ) = match state {
            MediaCongestionState::Normal => (
                self.queue_limits.max_pending_objects,
                Some(self.queue_limits.normal_delta_max_age_ms),
                0,
                1_000,
                1_000,
            ),
            MediaCongestionState::Guarded => (
                self.queue_limits.guarded_pending_limit,
                Some(self.queue_limits.guarded_delta_max_age_ms),
                self.profile_actions.guarded_video_profile_downshift_steps,
                self.profile_actions.guarded_video_fps_scale_per_mille,
                self.profile_actions.guarded_video_bitrate_scale_per_mille,
            ),
            MediaCongestionState::Congested => (
                self.queue_limits.congested_pending_limit,
                Some(self.queue_limits.congested_delta_max_age_ms),
                self.profile_actions.congested_video_profile_downshift_steps,
                self.profile_actions.congested_video_fps_scale_per_mille,
                self.profile_actions.congested_video_bitrate_scale_per_mille,
            ),
            MediaCongestionState::Severe => (
                self.queue_limits.severe_pending_limit,
                Some(self.queue_limits.severe_delta_max_age_ms),
                self.profile_actions.severe_video_profile_downshift_steps,
                self.profile_actions.severe_video_fps_scale_per_mille,
                self.profile_actions.severe_video_bitrate_scale_per_mille,
            ),
        };
        MediaCongestionDecision {
            state,
            pending_limit,
            video_delta_max_age_ms,
            video_profile_downshift_steps,
            video_fps_scale_per_mille,
            video_bitrate_scale_per_mille,
        }
    }
}
