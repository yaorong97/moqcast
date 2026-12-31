import {
  videoProfileById,
  videoProfileIsAllowed,
  type VideoProfile,
  type VideoProfileId,
} from "../video-profiles";
import {
  calculateCongestionState,
  congestionAction,
  profileLadder,
  congestionLabel,
  congestionRank,
  desiredVideoProfile,
  senderControllerDecision,
  type CongestionRank,
  type CongestionState,
  type DropReason,
  type SenderControllerInput,
  type SenderControllerDecision,
} from "../publisher-congestion-policy";
import type { PublisherSendControllerOptions } from "./types";

type PublisherAdaptationOptions = Pick<
  PublisherSendControllerOptions,
  | "state"
  | "congestionPolicy"
  | "currentVideoProfile"
  | "hasVideoEncoder"
  | "configureVideoEncoder"
  | "log"
> & {
  noteProfileDownshift: () => void;
  shedSevereCongestion: (reason: string) => void;
  requireFreshVideoKeyframe: (track: string, reason: string, restart?: boolean) => void;
  discardQueuedVideoDeltas: (reason: DropReason, requireKeyframe: boolean) => void;
};

/** Applies congestion holds and profile recovery without owning the send queue. */
export class PublisherAdaptationController {
  private lastHealthCounters?: readonly number[];

  constructor(private readonly options: PublisherAdaptationOptions) {}

  updateCongestionState(videoWriteMs?: number) {
    const state = this.options.state();
    const policy = this.options.congestionPolicy();
    const now = performance.now();
    const { write, pending } = state.publisherSend;
    const age = write.videoStartedAt === undefined ? 0 : now - write.videoStartedAt;
    let stalled =
      age >= policy.severe_write_p95_ms ||
      (age >= policy.congested_write_p95_ms && pending.objects >= policy.guarded_pending_objects);
    if (videoWriteMs !== undefined && videoWriteMs >= policy.guarded_write_p95_ms) {
      stalled ||=
        videoWriteMs >= policy.severe_write_p95_ms ||
        (write.lastSlowVideoWriteAt !== undefined &&
          now - write.lastSlowVideoWriteAt <= policy.promote_hold_ms);
      write.lastSlowVideoWriteAt = now;
    }
    const previous = state.adaptation.congestion.current;
    const next = calculateCongestionState(
      {
        transport: state.transport.media.stats,
        writeP95Ms: Math.max(write.p95Ms, age),
        pendingObjects: state.publisherSend.pending.objects,
        lastObjectAgeMs: state.adaptation.congestion.lastObjectAgeMs,
      },
      policy,
    );
    if (next !== previous) {
      if (state.adaptation.congestion.candidateState !== next) {
        state.adaptation.congestion.candidateState = next;
        state.adaptation.congestion.candidateSince = now;
      }
      const candidateAgeMs = now - state.adaptation.congestion.candidateSince;
      const previousRank = congestionRank(previous);
      const nextRank = congestionRank(next);
      const dwellMs = now - state.adaptation.congestion.since;
      const requiredHoldMs =
        nextRank < previousRank
          ? this.recoveryHoldMs(policy.recovery_hold_ms)
          : policy.promote_hold_ms;
      if (candidateAgeMs >= requiredHoldMs) {
        state.adaptation.congestion.current = next;
        state.adaptation.congestion.since = now;
        state.adaptation.congestion.transitionCount += 1;
        state.adaptation.congestion.lastTransitionFrom = previous;
        state.adaptation.congestion.lastTransitionTo = next;
        state.adaptation.congestion.lastTransitionAt = now;
        state.adaptation.congestion.lastTransitionDwellMs = dwellMs;
        state.adaptation.congestion.candidateState = undefined;
        this.options.log(
          `Congestion state changed: ${congestionLabel(previous)} -> ${congestionLabel(next)} ` +
            `(dwell=${Math.round(dwellMs)}ms, transitions=${state.adaptation.congestion.transitionCount})`,
        );
        if (next === "severe") {
          this.options.shedSevereCongestion("local severe congestion");
        }
      }
    } else {
      state.adaptation.congestion.candidateState = undefined;
    }
    this.maybeAdaptVideoProfile(stalled);
  }

  promoteCongestionImmediately(target: CongestionState, reason: string) {
    const state = this.options.state();
    if (congestionRank(target) <= congestionRank(state.adaptation.congestion.current)) return;
    const previous = state.adaptation.congestion.current;
    const now = performance.now();
    const dwellMs = now - state.adaptation.congestion.since;
    state.adaptation.congestion.current = target;
    state.adaptation.congestion.since = now;
    state.adaptation.congestion.transitionCount += 1;
    state.adaptation.congestion.lastTransitionFrom = previous;
    state.adaptation.congestion.lastTransitionTo = target;
    state.adaptation.congestion.lastTransitionAt = now;
    state.adaptation.congestion.lastTransitionDwellMs = dwellMs;
    state.adaptation.congestion.candidateState = undefined;
    this.options.log(
      `Immediate congestion response: ${congestionLabel(previous)} -> ${congestionLabel(target)} (${reason})`,
    );
    if (target === "severe") {
      this.options.shedSevereCongestion(reason);
    }
    this.maybeAdaptVideoProfile();
  }

  congestionRank(value: CongestionState): CongestionRank {
    return congestionRank(value);
  }

  private ladder() {
    const state = this.options.state();
    const profile = state.adaptation.profile;
    const initial = profile.negotiatedInitial ?? videoProfileById(profile.initial);
    const limits = state.session.response?.selected?.allowed_video_profiles;
    return profileLadder(initial, limits && ((tier) => videoProfileIsAllowed(tier, limits)));
  }

  private target(state: CongestionState, ladder: VideoProfile[]) {
    const { adaptation, transport } = this.options.state();
    const budget =
      adaptation.rateControl.mode === "enforced"
        ? adaptation.rateControl.estimate?.targetBitrateBps
        : undefined;
    return desiredVideoProfile(
      state,
      transport.media.stats,
      this.options.congestionPolicy(),
      ladder,
      budget,
    );
  }

  desiredProfileForCongestion(state: CongestionState): VideoProfileId {
    return this.target(state, this.ladder()).id;
  }

  private currentTier(ladder: VideoProfile[]) {
    const profile = this.options.state().adaptation.profile;
    // A custom initial profile can share an ID with a lower standard tier.
    if (profile.useConfiguredSettings && profile.current === ladder[0].id) return 0;
    return Math.max(
      0,
      ladder.findIndex((tier, index) => index > 0 && tier.id === profile.current),
    );
  }

  onKeyframeRequest(reason?: string) {
    const { profile, recovery, rateControl } = this.options.state().adaptation;
    const now = performance.now();
    // A join or an isolated decoder error must not change the publisher rate.
    if (
      rateControl.mode !== "enforced" ||
      !recovery.recoveringFromStall ||
      !profile.probe ||
      now >= profile.probe.expires ||
      ![
        "sequence_gap",
        "video_dependency_gap",
        "waiting_for_keyframe",
        "no_video_progress",
        "stale_media",
      ].includes(reason ?? "")
    )
      return;
    profile.retryLimit = {
      tier: profile.probe.previousTier,
      expires: now + this.options.congestionPolicy().recovery_hold_ms,
    };
    this.maybeAdaptVideoProfile();
  }

  suggest(target: CongestionState): boolean {
    const { adaptation, session } = this.options.state();
    if (
      adaptation.rateControl.mode !== "enforced" ||
      session.clientState !== "publishing" ||
      !this.options.hasVideoEncoder()
    )
      return false;
    const policy = this.options.congestionPolicy();
    const ladder = this.ladder();
    const steps = congestionAction(policy, target).profileDownshiftSteps;
    if (Math.min(steps, ladder.length - 1) <= this.currentTier(ladder)) return false;
    adaptation.profile.remote = {
      state: target,
      expires: performance.now() + policy.recovery_hold_ms,
    };
    if (target === "severe") this.options.shedSevereCongestion("remote severe congestion");
    this.maybeAdaptVideoProfile();
    return true;
  }

  applyVideoProfile(profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") {
    const state = this.options.state();
    if (reason !== "initial" && state.adaptation.rateControl.mode !== "enforced") return;
    const selected = state.session.response?.selected;
    if (selected && !videoProfileIsAllowed(profile, selected.allowed_video_profiles)) return;
    try {
      const previousProfile = this.options.currentVideoProfile();
      const now = performance.now();
      if (!this.options.configureVideoEncoder(profile, reason !== "initial")) return;
      if (reason === "downgrade") this.options.noteProfileDownshift();
      state.adaptation.profile.current = profile.id;
      state.adaptation.profile.useConfiguredSettings =
        profile === state.adaptation.profile.negotiatedInitial;
      state.adaptation.profile.since = now;
      state.adaptation.video.forceNextKeyframe = true;
      if (reason !== "initial") {
        this.options.requireFreshVideoKeyframe("camera/main/video", "video profile changed", true);
        this.options.discardQueuedVideoDeltas("dependency", false);
      }
      state.adaptation.recovery.healthySince = undefined;
      state.adaptation.recovery.healthyScore = 0;
      state.adaptation.profile.lastChangeDrops = state.publisherSend.drops.objects;
      state.adaptation.profile.lastChangePlaybackGaps = state.adaptation.video.decodeGapCount;
      state.adaptation.profile.lastChangeRemoteAdaptations =
        state.telemetry.qoe.adaptationRequestsReceived;
      if (reason !== "initial") {
        state.adaptation.profile.transitionCount += 1;
        state.adaptation.profile.lastTransitionFrom = previousProfile.id;
        state.adaptation.profile.lastTransitionTo = profile.id;
        state.adaptation.profile.lastTransitionReason = reason;
        state.adaptation.profile.lastTransitionAt = now;
        state.adaptation.profile.lastTransitionDwellMs = now - state.adaptation.congestion.since;
        this.options.log(`Video profile ${reason}: ${previousProfile.label} -> ${profile.label}`);
      }
      return true;
    } catch (error) {
      this.options.log(`Could not change video profile: ${String(error)}`);
    }
  }

  private updateHealthyRecoveryScore(now: number, stalled: boolean) {
    const state = this.options.state();
    const policy = this.options.congestionPolicy();
    const counters = [state.publisherSend.drops.objects, state.adaptation.video.decodeGapCount];
    const noNewFailures =
      this.lastHealthCounters === undefined ||
      counters.every((value, index) => value === this.lastHealthCounters![index]);
    this.lastHealthCounters = counters;
    const healthy =
      !stalled &&
      noNewFailures &&
      (state.adaptation.congestion.candidateState ?? state.adaptation.congestion.current) ===
        "normal" &&
      state.adaptation.rateControl.estimate?.state === "normal" &&
      (state.transport.media.stats?.queueDelayMs ?? 0) < 50 &&
      (state.transport.media.stats?.packetLossPerMille ?? 0) < policy.guarded_loss_per_mille &&
      (state.transport.media.stats?.ptoCountDelta ?? 0) === 0 &&
      state.publisherSend.write.p95Ms < policy.guarded_write_p95_ms * 0.6 &&
      // A just-enqueued live frame is normal work, not a growing backlog.
      // Requiring an empty queue resets the healthy clock on every frame.
      state.publisherSend.pending.objects <= 2 &&
      (state.publisherSend.write.videoStartedAt === undefined ||
        now - state.publisherSend.write.videoStartedAt < policy.guarded_write_p95_ms * 0.6) &&
      (state.adaptation.congestion.lastObjectAgeMs ?? 0) < policy.guarded_object_age_ms * 0.5;

    if (!healthy) {
      state.adaptation.recovery.healthySince = undefined;
      state.adaptation.recovery.healthyScore = 0;
      return false;
    }

    if (state.adaptation.recovery.healthySince === undefined) {
      state.adaptation.recovery.healthySince = now;
    }
    state.adaptation.recovery.healthyScore = Math.min(
      100,
      Math.floor((now - state.adaptation.recovery.healthySince) / 1_000),
    );
    return true;
  }

  senderDecision(input: SenderControllerInput): SenderControllerDecision {
    const state = this.options.state();
    const profileTarget = this.desiredProfileForCongestion(state.adaptation.congestion.current);
    return senderControllerDecision(
      input,
      {
        congestion: state.adaptation.congestion.current,
        pendingObjects: state.publisherSend.pending.objects,
        deltaTransportMode: state.adaptation.video.deltaTransportMode,
        profileTarget,
      },
      this.options.congestionPolicy(),
    );
  }

  private recoveryHoldMs(configured: number) {
    // Enforced mode additionally checks a rate budget before each upgrade.
    return this.options.state().adaptation.rateControl.mode === "enforced"
      ? Math.min(configured, 5_000)
      : configured;
  }

  private maybeAdaptVideoProfile(stalled = false) {
    const state = this.options.state();
    if (
      state.adaptation.rateControl.mode !== "enforced" ||
      state.session.clientState !== "publishing" ||
      !this.options.hasVideoEncoder()
    ) {
      return;
    }
    const now = performance.now();
    const { profile, congestion, recovery } = state.adaptation;
    const policy = this.options.congestionPolicy();
    const probeWindow = this.recoveryHoldMs(policy.profile_upgrade_hold_ms);
    if (stalled) recovery.recoveringFromStall = true;
    const healthy = this.updateHealthyRecoveryScore(now, stalled);
    if (!healthy) recovery.consecutiveUpgrades = 0;
    const hold = recovery.consecutiveUpgrades >= 2 ? Math.min(probeWindow, 2_000) : probeWindow;
    if (profile.remote && now >= profile.remote.expires) profile.remote = undefined;
    const remote = profile.remote?.state ?? "normal";
    const effective =
      congestionRank(remote) > congestionRank(congestion.current) ? remote : congestion.current;
    const ladder = this.ladder();
    const current = this.currentTier(ladder);
    let target = stalled ? ladder.length - 1 : ladder.indexOf(this.target(effective, ladder));
    if (profile.retryLimit && now >= profile.retryLimit.expires) profile.retryLimit = undefined;
    if (profile.retryLimit) target = Math.max(target, profile.retryLimit.tier);
    if (profile.probe) {
      if (!healthy && now < profile.probe.expires)
        target = Math.max(target, profile.probe.previousTier);
      if (!healthy || now >= profile.probe.expires) profile.probe = undefined;
    }
    if (target === current) return;
    const upgrading = target < current;
    if (upgrading) {
      if (
        effective !== "normal" ||
        recovery.healthySince === undefined ||
        now - recovery.healthySince < hold ||
        now - profile.since < hold
      )
        return;
      target = current - 1;
    }
    const next = ladder[target];
    if (this.applyVideoProfile(next, upgrading ? "upgrade" : "downgrade")) {
      if (target === 0) recovery.recoveringFromStall = false;
      recovery.consecutiveUpgrades = upgrading ? recovery.consecutiveUpgrades + 1 : 0;
      profile.probe = upgrading ? { previousTier: current, expires: now + probeWindow } : undefined;
      recovery.healthySince = healthy ? now : undefined;
    }
  }
}
