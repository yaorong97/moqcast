//! Pure bitrate, frame-rate, and resolution adaptation state machine for the native video publisher.
//!
//! Kept independent of GStreamer so profile ladder snapping, remote congestion holds,
//! and recovery cooldowns can be reasoned about and unit-tested deterministically.

use moqcast_core::{
    MediaCongestionDecision, MediaCongestionPolicy, MediaRateControlMode, MediaRateEstimate,
};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct VideoProfileTier {
    bitrate_bps: u32,
    max_height: u32,
    fps: u32,
}

// Mirrors Web Demo's discrete VIDEO_PROFILES ladder (apps/web-demo/src/media/video-profiles.ts):
// p720_high -> p720_mid -> p720_low -> p720_floor -> p360_low -> p180_floor -> p180_low -> p180_emergency.
const VIDEO_PROFILE_LADDER: [VideoProfileTier; 8] = [
    VideoProfileTier {
        bitrate_bps: 1_200_000,
        max_height: 720,
        fps: 30,
    },
    VideoProfileTier {
        bitrate_bps: 1_000_000,
        max_height: 720,
        fps: 30,
    },
    VideoProfileTier {
        bitrate_bps: 700_000,
        max_height: 720,
        fps: 24,
    },
    VideoProfileTier {
        bitrate_bps: 400_000,
        max_height: 720,
        fps: 15,
    },
    VideoProfileTier {
        bitrate_bps: 350_000,
        max_height: 360,
        fps: 15,
    },
    VideoProfileTier {
        bitrate_bps: 300_000,
        max_height: 180,
        fps: 15,
    },
    VideoProfileTier {
        bitrate_bps: 180_000,
        max_height: 180,
        fps: 12,
    },
    VideoProfileTier {
        bitrate_bps: 100_000,
        max_height: 180,
        fps: 15,
    },
];

const NOMINAL_720P_BITRATE_BPS: u32 = VIDEO_PROFILE_LADDER[1].bitrate_bps;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VideoEncoderCapabilities {
    pub bitrate: bool,
    pub fps: bool,
    pub profile: bool,
}

impl VideoEncoderCapabilities {
    pub(crate) fn for_factory(factory: &str, supports_live_bitrate_property: bool) -> Self {
        let is_x264 = factory == "x264enc";
        Self {
            bitrate: is_x264 || supports_live_bitrate_property,
            // videorate limits the frame rate before the encoder.
            fps: true,
            // x264 supports resolution changes through videoscale and capsfilter.
            profile: is_x264,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VideoAdaptationChanges {
    pub new_size: Option<(u32, u32)>,
    pub new_bitrate_bps: Option<u32>,
    pub new_fps: Option<u32>,
    pub request_keyframe: bool,
    pub effective_decision: Option<MediaCongestionDecision>,
}

pub(crate) struct VideoAdaptation {
    capabilities: VideoEncoderCapabilities,
    nominal_size: (u32, u32),
    applied_size: (u32, u32),
    last_resize: Option<Instant>,
    applied_bitrate_bps: u32,
    nominal_fps: u32,
    applied_fps: u32,
    last_profile_change: Option<Instant>,
    healthy_since: Option<Instant>,
    consecutive_upgrades: u8,
    last_slow_video_write: Option<Instant>,
    video_stalled: bool,
    recovering_from_stall: bool,
    ladder: Vec<u32>,
    tier: usize,
    timing: moqcast_core::CongestionTiming,
    probe: Option<(usize, Instant)>,
    retry_limit: Option<(usize, Instant)>,
    remote_decision: Option<(MediaCongestionDecision, Instant)>,
}

impl VideoAdaptation {
    pub(crate) fn new(
        nominal_size: (u32, u32),
        nominal_fps: u32,
        nominal_bitrate_bps: u32,
        capabilities: VideoEncoderCapabilities,
    ) -> Self {
        Self {
            capabilities,
            nominal_size,
            applied_size: nominal_size,
            last_resize: None,
            applied_bitrate_bps: nominal_bitrate_bps,
            nominal_fps,
            applied_fps: nominal_fps,
            last_profile_change: None,
            healthy_since: None,
            consecutive_upgrades: 0,
            last_slow_video_write: None,
            video_stalled: false,
            recovering_from_stall: false,
            ladder: std::iter::once(nominal_bitrate_bps)
                .chain(
                    VIDEO_PROFILE_LADDER
                        .iter()
                        .map(|tier| tier.bitrate_bps)
                        .filter(|&bps| bps < nominal_bitrate_bps),
                )
                .collect(),
            tier: 0,
            timing: MediaCongestionPolicy::default().timing,
            probe: None,
            retry_limit: None,
            remote_decision: None,
        }
    }

    pub(crate) fn applied_bitrate_bps(&self) -> u32 {
        self.applied_bitrate_bps
    }

    #[cfg(test)]
    pub(crate) fn applied_fps(&self) -> u32 {
        self.applied_fps
    }

    #[cfg(test)]
    pub(crate) fn applied_size(&self) -> (u32, u32) {
        self.applied_size
    }

    pub(crate) fn begin_session(&mut self, policy: MediaCongestionPolicy) -> u32 {
        self.timing = policy.timing;
        self.consecutive_upgrades = 0;
        self.last_slow_video_write = None;
        self.video_stalled = false;
        self.recovering_from_stall = false;
        self.healthy_since = None;
        self.probe = None;
        self.retry_limit = None;
        self.remote_decision = None;
        self.applied_bitrate_bps
    }

    fn state_tier(&self, decision: MediaCongestionDecision) -> usize {
        usize::from(decision.video_profile_downshift_steps).min(self.ladder.len() - 1)
    }

    pub(crate) fn suggest(&mut self, decision: MediaCongestionDecision, now: Instant) -> bool {
        if self.state_tier(decision) <= self.tier {
            return false;
        }
        let expires = now + Duration::from_millis(self.timing.recovery_hold_ms);
        self.remote_decision = Some((decision, expires));
        true
    }

    pub(crate) fn on_keyframe_request(&mut self, reason: Option<&str>, now: Instant) {
        let Some((previous, expires)) = self.probe else {
            return;
        };
        if self.recovering_from_stall
            && now < expires
            && matches!(
                reason,
                Some(
                    "sequence_gap"
                        | "video_dependency_gap"
                        | "waiting_for_keyframe"
                        | "no_video_progress"
                        | "stale_media"
                )
            )
        {
            self.retry_limit = Some((
                previous,
                now + Duration::from_millis(self.timing.recovery_hold_ms),
            ));
        }
    }

    pub(crate) fn record_video_write(
        &mut self,
        elapsed_ms: u64,
        policy: MediaCongestionPolicy,
        now: Instant,
    ) {
        if elapsed_ms >= policy.thresholds.guarded_write_p95_ms {
            let repeated = self.last_slow_video_write.is_some_and(|at| {
                now.saturating_duration_since(at)
                    <= Duration::from_millis(policy.timing.promote_hold_ms)
            });
            self.video_stalled = repeated || elapsed_ms >= policy.thresholds.severe_write_p95_ms;
            self.last_slow_video_write = Some(now);
        }
    }

    pub(crate) fn apply_rate_control(
        &mut self,
        local: MediaCongestionDecision,
        rate: Option<&MediaRateEstimate>,
        mode: MediaRateControlMode,
        path_healthy: bool,
        now: Instant,
    ) -> (u32, VideoAdaptationChanges) {
        let stalled = std::mem::take(&mut self.video_stalled);
        if mode != MediaRateControlMode::Enforced {
            return (self.applied_bitrate_bps, VideoAdaptationChanges::default());
        }
        let decision = self.effective_congestion_decision(local, now);
        let budget = rate.map_or(self.ladder[0], |r| r.target_bitrate_bps);
        let budget_tier = self
            .ladder
            .iter()
            .position(|&bps| bps <= budget)
            .unwrap_or(self.ladder.len() - 1);
        let mut target = self.state_tier(decision).max(budget_tier);
        if let Some((tier, expires)) = self.retry_limit {
            if now < expires {
                target = target.max(tier);
            } else {
                self.retry_limit = None;
            }
        }
        if stalled {
            self.recovering_from_stall = true;
            target = self.ladder.len() - 1;
        }
        let healthy = !stalled && path_healthy && rate.is_some_and(|r| r.state.rank() == 0);
        if healthy {
            self.healthy_since.get_or_insert(now);
        } else {
            self.healthy_since = None;
            self.consecutive_upgrades = 0;
        }
        let hold = self.probe_window();
        if let Some((previous, expires)) = self.probe {
            if !healthy && now < expires {
                target = target.max(previous);
            }
            if !healthy || now >= expires {
                self.probe = None;
            }
        }
        let upgrade_allowed = decision.state.rank() == 0 && self.profile_upgrade_allowed(now);
        if target < self.tier {
            target = if upgrade_allowed {
                self.tier - 1
            } else {
                self.tier
            };
        }
        if target != self.tier {
            self.probe = (target < self.tier).then_some((self.tier, now + hold));
            self.consecutive_upgrades = if target < self.tier {
                self.consecutive_upgrades.saturating_add(1)
            } else {
                0
            };
            self.tier = target;
            if target == 0 {
                self.recovering_from_stall = false;
            }
            self.healthy_since = healthy.then_some(now);
            self.last_profile_change = Some(now);
        }

        let mut changes = VideoAdaptationChanges {
            effective_decision: Some(decision),
            ..Default::default()
        };
        let bitrate = self.ladder[self.tier];
        self.update_resolution(bitrate, upgrade_allowed, now, &mut changes);
        if bitrate != self.applied_bitrate_bps && self.capabilities.bitrate {
            self.applied_bitrate_bps = bitrate;
            changes.new_bitrate_bps = Some(bitrate);
        }
        let fps = profile_fps_for_bitrate(self.nominal_fps, bitrate);
        if self.capabilities.fps && fps != self.applied_fps {
            self.applied_fps = fps;
            changes.new_fps = Some(fps);
        }
        (self.applied_bitrate_bps, changes)
    }

    #[cfg(test)]
    pub(crate) fn plan_resolution_limit(
        &mut self,
        bitrate_bps: u32,
        now: Instant,
    ) -> VideoAdaptationChanges {
        let upgrade_allowed = self.profile_upgrade_allowed(now);
        let mut changes = VideoAdaptationChanges::default();
        self.update_resolution(bitrate_bps, upgrade_allowed, now, &mut changes);
        changes
    }

    #[cfg(test)]
    pub(crate) fn clear_resize_cooldown_for_test(&mut self) {
        self.last_resize = None;
    }

    #[cfg(test)]
    pub(crate) fn expire_profile_hold_for_test(&mut self, now: Instant) {
        self.last_profile_change = Some(now - self.recovery_hold());
        self.healthy_since = self.last_profile_change;
    }

    fn effective_congestion_decision(
        &mut self,
        mut decision: MediaCongestionDecision,
        now: Instant,
    ) -> MediaCongestionDecision {
        if let Some((remote_decision, expires_at)) = self.remote_decision {
            if now >= expires_at {
                self.remote_decision = None;
            } else if remote_decision.state.rank() > decision.state.rank() {
                decision = remote_decision;
            }
        }
        decision
    }

    fn update_resolution(
        &mut self,
        bitrate_bps: u32,
        upgrade_allowed: bool,
        now: Instant,
        changes: &mut VideoAdaptationChanges,
    ) {
        if !self.capabilities.profile {
            return;
        }
        let max_height = max_height_for_bitrate(self.nominal_size.1, bitrate_bps);
        let height = self.nominal_size.1.min(max_height).max(2) / 2 * 2;
        let width = ((u64::from(self.nominal_size.0) * u64::from(height)
            / u64::from(self.nominal_size.1)) as u32)
            .max(2)
            / 2
            * 2;
        let target = (width, height);
        if target == self.applied_size {
            return;
        }
        if height > self.applied_size.1 && !upgrade_allowed {
            return;
        }
        // Enforced mode also gates recovery on a healthy rate estimate.
        let hold = if height > self.applied_size.1 {
            self.recovery_hold()
        } else {
            Duration::from_secs(1)
        };
        if self
            .last_resize
            .is_some_and(|at| now.saturating_duration_since(at) < hold)
        {
            return;
        }
        self.applied_size = target;
        self.last_resize = Some(now);
        self.last_profile_change = Some(now);
        changes.new_size = Some(target);
        changes.request_keyframe = true;
    }

    fn probe_window(&self) -> Duration {
        Duration::from_millis(self.timing.profile_upgrade_hold_ms.min(5_000))
    }

    fn recovery_hold(&self) -> Duration {
        // Only accelerate uninterrupted climbs. Keep rollback armed for the
        // full probe window, including when the next tier is over budget.
        if self.consecutive_upgrades >= 2 {
            self.probe_window().min(Duration::from_secs(2))
        } else {
            self.probe_window()
        }
    }

    fn profile_upgrade_allowed(&self, now: Instant) -> bool {
        let hold = self.recovery_hold();
        self.last_profile_change
            .is_none_or(|at| now.saturating_duration_since(at) >= hold)
            && self
                .healthy_since
                .is_some_and(|at| now.saturating_duration_since(at) >= hold)
    }
}

fn max_height_for_bitrate(nominal_height: u32, bitrate_bps: u32) -> u32 {
    VIDEO_PROFILE_LADDER
        .iter()
        .rev()
        .find(|tier| bitrate_bps <= tier.bitrate_bps)
        .map_or(nominal_height, |tier| tier.max_height)
}

pub(crate) fn profile_fps_for_bitrate(nominal_fps: u32, bitrate_bps: u32) -> u32 {
    let profile_fps = if bitrate_bps >= NOMINAL_720P_BITRATE_BPS {
        nominal_fps
    } else {
        VIDEO_PROFILE_LADDER
            .iter()
            .find(|tier| tier.bitrate_bps <= bitrate_bps)
            .map_or(
                VIDEO_PROFILE_LADDER[VIDEO_PROFILE_LADDER.len() - 1].fps,
                |tier| tier.fps,
            )
    };
    profile_fps.min(nominal_fps.max(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{MediaCongestionPolicy, MediaCongestionState};

    fn full_capabilities() -> VideoEncoderCapabilities {
        VideoEncoderCapabilities {
            bitrate: true,
            fps: true,
            profile: true,
        }
    }

    #[test]
    fn observation_modes_do_not_reconfigure_the_encoder_under_pressure() {
        let now = Instant::now();
        let mut adaptation = VideoAdaptation::new((1280, 720), 30, 1_000_000, full_capabilities());
        let decision =
            MediaCongestionPolicy::default().decision_for_state(MediaCongestionState::Severe);
        adaptation.suggest(decision, now);
        for mode in [MediaRateControlMode::Off, MediaRateControlMode::Shadow] {
            adaptation.record_video_write(250, MediaCongestionPolicy::default(), now);
            let (bitrate, changes) =
                adaptation.apply_rate_control(decision, None, mode, false, now);
            assert_eq!(bitrate, 1_000_000);
            assert_eq!(changes, VideoAdaptationChanges::default());
            assert_eq!(adaptation.applied_fps(), 30);
            assert_eq!(adaptation.applied_size(), (1280, 720));
        }
    }

    #[test]
    fn native_profile_fps_tiers_match_web_profiles() {
        assert_eq!(profile_fps_for_bitrate(30, 100_000), 15);
        assert_eq!(profile_fps_for_bitrate(30, 180_000), 12);
        assert_eq!(profile_fps_for_bitrate(30, 300_000), 15);
        assert_eq!(profile_fps_for_bitrate(30, 400_000), 15);
        assert_eq!(profile_fps_for_bitrate(30, 700_000), 24);
        assert_eq!(profile_fps_for_bitrate(30, 1_000_000), 30);
        assert_eq!(profile_fps_for_bitrate(15, 1_000_000), 15);
    }

    #[test]
    fn remote_severe_updates_encoder_together_and_does_not_renew() {
        let now = Instant::now();
        let mut adaptation = VideoAdaptation::new((1280, 720), 30, 1_000_000, full_capabilities());
        let policy = MediaCongestionPolicy::default();
        let severe = policy.decision_for_state(MediaCongestionState::Severe);
        let normal = policy.decision_for_state(MediaCongestionState::Normal);
        assert!(adaptation.suggest(severe, now));
        let (bps, changes) =
            adaptation.apply_rate_control(normal, None, MediaRateControlMode::Enforced, true, now);
        assert_eq!(bps, 350_000);
        assert_eq!(changes.new_size, Some((640, 360)));
        assert_eq!(changes.new_fps, Some(15));
        assert!(changes.request_keyframe);
        assert!(!adaptation.suggest(severe, now + Duration::from_secs(10)));
        assert_eq!(
            adaptation.effective_congestion_decision(normal, now + Duration::from_secs(15)),
            normal
        );
    }

    #[test]
    fn remote_only_pressure_recovers_without_transport_stats() {
        use moqcast_core::{
            MediaCongestionSignals, MediaRateController, MediaRateObservation, MediaRatePolicy,
        };

        let policy = MediaCongestionPolicy::default();
        let mut estimator = MediaRateController::new(
            MediaRatePolicy {
                healthy_samples_before_increase: 3,
                increase_factor: 1.5,
                ..MediaRatePolicy::for_nominal_bitrate(1_000_000)
            },
            policy,
        );
        let mut video = VideoAdaptation::new((1280, 720), 30, 1_000_000, full_capabilities());
        let start = Instant::now();
        assert!(video.suggest(
            policy.decision_for_state(MediaCongestionState::Congested),
            start
        ));
        for second in 0..=20 {
            let current = video.applied_bitrate_bps();
            let rate = estimator.observe(MediaRateObservation {
                now_ms: second * 1_000,
                current_bitrate_bps: current,
                congestion: MediaCongestionSignals {
                    pending_objects: 0,
                    oldest_object_age_ms: 0,
                    write_p95_ms: 0,
                },
                transport: Default::default(),
            });
            let (bps, _) = video.apply_rate_control(
                policy.decision_for_state(MediaCongestionState::Normal),
                Some(&rate),
                MediaRateControlMode::Enforced,
                true,
                start + Duration::from_secs(second),
            );
            if bps < current {
                estimator.note_profile_downshift();
            }
            assert_eq!(
                bps,
                match second {
                    0..=14 => 400_000,
                    15..=19 => 700_000,
                    _ => 1_000_000,
                }
            );
        }
    }

    #[test]
    fn shared_profile_decisions() {
        use moqcast_core::{MediaRateConfidence, MediaRateSource};
        use serde::Deserialize;

        #[derive(Deserialize)]
        struct Case {
            name: String,
            nominal: u32,
            events: Vec<Event>,
        }
        #[derive(Deserialize)]
        struct Event {
            ms: u64,
            local: Option<MediaCongestionState>,
            remote: Option<MediaCongestionState>,
            rate: Option<MediaCongestionState>,
            budget: Option<u32>,
            recovering: Option<bool>,
            drop: Option<bool>,
            video_write_ms: Option<u64>,
            keyframe_reason: Option<String>,
            expected: u32,
        }
        let cases: Vec<Case> = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/video-adaptation.json"
        ))
        .expect("shared adaptation cases");
        let policy = MediaCongestionPolicy::default();
        let start = Instant::now();
        for case in cases {
            let mut video =
                VideoAdaptation::new((1280, 720), 30, case.nominal, full_capabilities());
            for event in case.events {
                let now = start + Duration::from_millis(event.ms);
                if let Some(reason) = event.keyframe_reason.as_deref() {
                    video.on_keyframe_request(Some(reason), now);
                }
                if let Some(elapsed) = event.video_write_ms {
                    video.record_video_write(elapsed, policy, now);
                }
                if let Some(remote) = event.remote {
                    video.suggest(policy.decision_for_state(remote), now);
                }
                let local = event.local.unwrap_or(MediaCongestionState::Normal);
                let rate = MediaRateEstimate {
                    observed_at_ms: event.ms,
                    target_bitrate_bps: event.budget.unwrap_or(case.nominal),
                    capacity_bps: None,
                    state: event.rate.unwrap_or(MediaCongestionState::Normal),
                    confidence: MediaRateConfidence::Low,
                    source: MediaRateSource::CurrentBitrate,
                    reasons: Vec::new(),
                };
                let healthy = (local == MediaCongestionState::Normal
                    || event.recovering.unwrap_or(false))
                    && !event.drop.unwrap_or(false);
                let (bps, _) = video.apply_rate_control(
                    policy.decision_for_state(local),
                    Some(&rate),
                    MediaRateControlMode::Enforced,
                    healthy,
                    now,
                );
                assert_eq!(bps, event.expected, "{} at {}ms", case.name, event.ms);
            }
        }
    }
}
