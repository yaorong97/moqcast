//! Pure bitrate, frame-rate, and resolution adaptation state machine for the native video publisher.
//!
//! Kept independent of GStreamer so profile ladder snapping, remote congestion holds,
//! and recovery cooldowns can be reasoned about and unit-tested deterministically.

use moqcast_core::{MediaCongestionDecision, MediaRateControlMode, MediaRateEstimate};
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
const HIGH_720P_CEILING_BPS: u32 = VIDEO_PROFILE_LADDER[0].bitrate_bps;
const EMERGENCY_FLOOR_BPS: u32 = VIDEO_PROFILE_LADDER[VIDEO_PROFILE_LADDER.len() - 1].bitrate_bps;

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
    enforced_recovery: bool,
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
            enforced_recovery: false,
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

    pub(crate) fn set_remote_congestion_decision(
        &mut self,
        decision: MediaCongestionDecision,
        recovery_hold_ms: u64,
        now: Instant,
    ) {
        self.remote_decision = Some((decision, now + Duration::from_millis(recovery_hold_ms)));
    }

    pub(crate) fn congestion_suggestion_satisfied(
        &self,
        decision: MediaCongestionDecision,
        nominal_bitrate_bps: u32,
    ) -> bool {
        !congestion_suggestion_reduces_bitrate(
            decision,
            nominal_bitrate_bps,
            self.applied_bitrate_bps,
        )
    }

    pub(crate) fn apply_congestion_decision(
        &mut self,
        decision: MediaCongestionDecision,
        nominal_bitrate_bps: u32,
        now: Instant,
    ) -> (u32, VideoAdaptationChanges) {
        let decision = self.effective_congestion_decision(decision, now);
        let upgrade_allowed = self.profile_upgrade_allowed(now);
        let mut changes = VideoAdaptationChanges {
            effective_decision: Some(decision),
            ..Default::default()
        };
        let target_bitrate_bps = self.plan_bitrate_and_resolution(
            decision,
            None,
            nominal_bitrate_bps,
            upgrade_allowed,
            now,
            &mut changes,
        );
        self.plan_fps_limit(
            decision,
            target_bitrate_bps,
            upgrade_allowed,
            now,
            &mut changes,
        );
        (target_bitrate_bps, changes)
    }

    pub(crate) fn apply_rate_control(
        &mut self,
        decision: MediaCongestionDecision,
        rate: Option<&MediaRateEstimate>,
        mode: MediaRateControlMode,
        nominal_bitrate_bps: u32,
        now: Instant,
    ) -> (u32, VideoAdaptationChanges) {
        if mode != MediaRateControlMode::Enforced {
            return (self.applied_bitrate_bps, VideoAdaptationChanges::default());
        }
        let rate_limit_bps = rate.map(|estimate| estimate.target_bitrate_bps);
        let decision = self.effective_congestion_decision(decision, now);
        self.enforced_recovery = true;
        if decision.state.rank() == 0 && rate.is_some_and(|rate| rate.state.rank() == 0) {
            self.healthy_since.get_or_insert(now);
        } else {
            self.healthy_since = None;
        }
        let upgrade_allowed = self.profile_upgrade_allowed(now);
        let mut changes = VideoAdaptationChanges {
            effective_decision: Some(decision),
            ..Default::default()
        };
        let target_bitrate_bps = self.plan_bitrate_and_resolution(
            decision,
            rate_limit_bps,
            nominal_bitrate_bps,
            upgrade_allowed,
            now,
            &mut changes,
        );
        self.plan_fps_limit(
            decision,
            target_bitrate_bps,
            upgrade_allowed,
            now,
            &mut changes,
        );
        (target_bitrate_bps, changes)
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
        self.last_profile_change = Some(now - Duration::from_secs(46));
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

    fn plan_bitrate_and_resolution(
        &mut self,
        decision: MediaCongestionDecision,
        rate_limit_bps: Option<u32>,
        nominal_bitrate_bps: u32,
        upgrade_allowed: bool,
        now: Instant,
        changes: &mut VideoAdaptationChanges,
    ) -> u32 {
        let scaled_bps = nominal_bitrate_bps
            .saturating_mul(u32::from(decision.video_bitrate_scale_per_mille))
            / 1_000;
        let mut target_bitrate_bps = rate_limit_bps
            .map(|limit| scaled_bps.min(limit))
            .unwrap_or(scaled_bps);
        target_bitrate_bps = profile_bitrate_for_target(
            nominal_bitrate_bps,
            target_bitrate_bps,
            decision.video_profile_downshift_steps,
        );
        if target_bitrate_bps > self.applied_bitrate_bps && !upgrade_allowed {
            target_bitrate_bps = self.applied_bitrate_bps;
        }
        self.update_resolution(target_bitrate_bps, upgrade_allowed, now, changes);
        if target_bitrate_bps != self.applied_bitrate_bps && self.capabilities.bitrate {
            self.last_profile_change = Some(now);
            self.applied_bitrate_bps = target_bitrate_bps;
            changes.new_bitrate_bps = Some(target_bitrate_bps);
        }
        self.applied_bitrate_bps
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
        let hold_secs = if height > self.applied_size.1 {
            self.recovery_hold_secs()
        } else {
            1
        };
        if self
            .last_resize
            .is_some_and(|at| now.saturating_duration_since(at) < Duration::from_secs(hold_secs))
        {
            return;
        }
        self.applied_size = target;
        self.last_resize = Some(now);
        self.last_profile_change = Some(now);
        changes.new_size = Some(target);
        changes.request_keyframe = true;
    }

    fn plan_fps_limit(
        &mut self,
        decision: MediaCongestionDecision,
        target_bitrate_bps: u32,
        upgrade_allowed: bool,
        now: Instant,
        changes: &mut VideoAdaptationChanges,
    ) {
        if !self.capabilities.fps {
            return;
        }
        let congestion_fps = self
            .nominal_fps
            .saturating_mul(u32::from(decision.video_fps_scale_per_mille))
            .saturating_div(1_000)
            .max(1);
        // Keep the native shell on the same discrete FPS tiers as the Web
        // publisher. The bitrate controller may produce an arbitrary target,
        // so map it to the highest supported profile tier below that target.
        let profile_fps = profile_fps_for_bitrate(self.nominal_fps, target_bitrate_bps);
        let mut target_fps = congestion_fps.min(profile_fps).max(1);
        if target_fps > self.applied_fps && !upgrade_allowed {
            target_fps = self.applied_fps;
        }
        if target_fps == self.applied_fps {
            return;
        }
        self.last_profile_change = Some(now);
        self.applied_fps = target_fps;
        changes.new_fps = Some(target_fps);
    }

    fn recovery_hold_secs(&self) -> u64 {
        if self.enforced_recovery {
            5
        } else {
            45
        }
    }

    fn profile_upgrade_allowed(&self, now: Instant) -> bool {
        let hold = Duration::from_secs(self.recovery_hold_secs());
        self.last_profile_change
            .is_none_or(|at| now.saturating_duration_since(at) >= hold)
            && (!self.enforced_recovery
                || self
                    .healthy_since
                    .is_some_and(|at| now.saturating_duration_since(at) >= hold))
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

pub(crate) fn congestion_suggestion_reduces_bitrate(
    decision: MediaCongestionDecision,
    nominal_bitrate_bps: u32,
    applied_bitrate_bps: u32,
) -> bool {
    let budget = nominal_bitrate_bps
        .saturating_mul(u32::from(decision.video_bitrate_scale_per_mille))
        / 1_000;
    profile_bitrate_for_target(
        nominal_bitrate_bps,
        budget,
        decision.video_profile_downshift_steps,
    ) < applied_bitrate_bps
}

pub(crate) fn profile_bitrate_for_target(
    nominal_bitrate_bps: u32,
    target_bitrate_bps: u32,
    downshift_steps: u8,
) -> u32 {
    if target_bitrate_bps >= nominal_bitrate_bps {
        return nominal_bitrate_bps;
    }
    let snapped = VIDEO_PROFILE_LADDER
        .iter()
        .map(|tier| tier.bitrate_bps)
        .find(|&profile_bps| profile_bps <= target_bitrate_bps)
        .unwrap_or(EMERGENCY_FLOOR_BPS);
    // The shared policy expresses a direct profile downshift for the common
    // 720p/1Mbps CLI profile. Preserve custom high-resolution ceilings while
    // still applying the same rate estimate and emergency floor.
    if nominal_bitrate_bps <= HIGH_720P_CEILING_BPS {
        let step = usize::from(downshift_steps.min(6));
        let congestion_cap = if step == 0 {
            nominal_bitrate_bps
        } else {
            VIDEO_PROFILE_LADDER[step + 1].bitrate_bps
        };
        snapped.min(congestion_cap)
    } else {
        snapped
    }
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
        adaptation.set_remote_congestion_decision(decision, 10_000, now);
        for mode in [MediaRateControlMode::Off, MediaRateControlMode::Shadow] {
            let (bitrate, changes) =
                adaptation.apply_rate_control(decision, None, mode, 1_000_000, now);
            assert_eq!(bitrate, 1_000_000);
            assert_eq!(changes, VideoAdaptationChanges::default());
            assert_eq!(adaptation.applied_fps(), 30);
            assert_eq!(adaptation.applied_size(), (1280, 720));
        }
    }

    #[test]
    fn satisfied_remote_suggestions_do_not_renew_recovery_holds() {
        let decision =
            MediaCongestionPolicy::default().decision_for_state(MediaCongestionState::Congested);
        assert!(congestion_suggestion_reduces_bitrate(
            decision, 1_000_000, 1_000_000
        ));
        assert!(!congestion_suggestion_reduces_bitrate(
            decision, 1_000_000, 100_000
        ));
        assert!(!congestion_suggestion_reduces_bitrate(
            decision, 1_000_000, 400_000
        ));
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
    fn native_profile_bitrates_use_the_shared_discrete_ladder() {
        assert_eq!(profile_bitrate_for_target(1_000_000, 900_000, 1), 700_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 900_000, 2), 400_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 400_000, 3), 350_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 200_000, 0), 180_000);
        assert_eq!(profile_bitrate_for_target(1_000_000, 99_000, 0), 100_000);
        assert_eq!(
            profile_bitrate_for_target(3_000_000, 2_000_000, 1),
            1_200_000
        );
    }

    #[test]
    fn downshift_and_recovery_respect_cooldown_and_remote_hold_expiry() {
        let t0 = Instant::now();
        let mut adaptation = VideoAdaptation::new((1280, 720), 30, 1_000_000, full_capabilities());
        let policy = MediaCongestionPolicy::default();
        let severe = policy.decision_for_state(MediaCongestionState::Severe);
        let normal = policy.decision_for_state(MediaCongestionState::Normal);

        adaptation.set_remote_congestion_decision(severe, 2_000, t0);
        let (applied, downshift) = adaptation.apply_congestion_decision(normal, 1_000_000, t0);
        assert_eq!(applied, 350_000);
        assert_eq!(downshift.new_size, Some((640, 360)));
        assert_eq!(downshift.new_fps, Some(15));
        assert!(downshift.request_keyframe);

        // Remote hold expired at +3s, but 45s non-enforced upgrade hold still blocks recovery.
        let (_, blocked) =
            adaptation.apply_congestion_decision(normal, 1_000_000, t0 + Duration::from_secs(3));
        assert_eq!(blocked.new_bitrate_bps, None);
        assert_eq!(blocked.new_size, None);

        // After 46s, full recovery back to 720p30 @ 1Mbps is permitted.
        let (recovered_bps, upgrade) =
            adaptation.apply_congestion_decision(normal, 1_000_000, t0 + Duration::from_secs(46));
        assert_eq!(recovered_bps, 1_000_000);
        assert_eq!(upgrade.new_bitrate_bps, Some(1_000_000));
        assert_eq!(upgrade.new_size, Some((1280, 720)));
        assert_eq!(upgrade.new_fps, Some(30));
        assert!(upgrade.request_keyframe);
    }
}
