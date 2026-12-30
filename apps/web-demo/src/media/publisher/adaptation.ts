import {
  videoProfileIndex,
  videoProfileIsAllowed,
  VIDEO_PROFILES,
  type VideoProfile,
  type VideoProfileId,
} from "../video-profiles";
import {
  calculateCongestionState,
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
  shedSevereCongestion: (reason: string) => void;
  requireFreshVideoKeyframe: (track: string, reason: string, restart?: boolean) => void;
  discardQueuedVideoDeltas: (reason: DropReason, requireKeyframe: boolean) => void;
};

/** Applies congestion holds and profile recovery without owning the send queue. */
export class PublisherAdaptationController {
  private lastHealthCounters?: readonly number[];

  constructor(private readonly options: PublisherAdaptationOptions) {}

  updateCongestionState() {
    const state = this.options.state();
    const previous = state.adaptation.congestion.current;
    const next = calculateCongestionState(
      {
        transport: state.transport.media.stats,
        writeP95Ms: Math.max(
          state.publisherSend.write.p95Ms,
          state.publisherSend.write.videoStartedAt === undefined
            ? 0
            : performance.now() - state.publisherSend.write.videoStartedAt,
        ),
        pendingObjects: state.publisherSend.pending.objects,
        lastObjectAgeMs: state.adaptation.congestion.lastObjectAgeMs,
      },
      this.options.congestionPolicy(),
    );
    const now = performance.now();
    if (next !== previous) {
      if (state.adaptation.congestion.candidateState !== next) {
        state.adaptation.congestion.candidateState = next;
        state.adaptation.congestion.candidateSince = now;
      }
      const candidateAgeMs = now - state.adaptation.congestion.candidateSince;
      const previousRank = congestionRank(previous);
      const nextRank = congestionRank(next);
      const dwellMs = now - state.adaptation.congestion.since;
      const policy = this.options.congestionPolicy();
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
    this.maybeAdaptVideoProfile();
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

  desiredProfileForCongestion(congestionState: CongestionState): VideoProfileId {
    const state = this.options.state();
    const useRateController =
      state.adaptation.rateControl.mode === "enforced" &&
      state.adaptation.rateControl.estimate !== undefined;
    const baseline = desiredVideoProfile(
      congestionState,
      useRateController ? undefined : state.transport.media.stats,
      this.options.congestionPolicy(),
    );
    if (!useRateController) return baseline;
    const targetBitrate = state.adaptation.rateControl.estimate!.targetBitrateBps;
    const capacityIndex = VIDEO_PROFILES.findIndex(
      (profile) => profile.bitrateBps <= targetBitrate,
    );
    const rateIndex = capacityIndex < 0 ? VIDEO_PROFILES.length - 1 : capacityIndex;
    const baselineIndex = videoProfileIndex(baseline);
    return VIDEO_PROFILES[Math.max(baselineIndex, rateIndex)]?.id ?? baseline;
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
      state.adaptation.profile.current = profile.id;
      state.adaptation.profile.useConfiguredSettings = false;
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
    } catch (error) {
      this.options.log(`Could not change video profile: ${String(error)}`);
    }
  }

  private updateHealthyRecoveryScore(now = performance.now()) {
    const state = this.options.state();
    const policy = this.options.congestionPolicy();
    const counters = [
      state.publisherSend.drops.objects,
      state.adaptation.video.decodeGapCount,
      state.telemetry.qoe.adaptationRequestsReceived,
    ];
    const noNewFailures =
      this.lastHealthCounters === undefined ||
      counters.every((value, index) => value === this.lastHealthCounters![index]);
    this.lastHealthCounters = counters;
    const healthy =
      noNewFailures &&
      state.adaptation.congestion.current === "normal" &&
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
      return;
    }

    if (state.adaptation.recovery.healthySince === undefined) {
      state.adaptation.recovery.healthySince = now;
    }
    state.adaptation.recovery.healthyScore = Math.min(
      100,
      Math.floor((now - state.adaptation.recovery.healthySince) / 1_000),
    );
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

  maybeAdaptVideoProfile() {
    const state = this.options.state();
    if (
      state.adaptation.rateControl.mode !== "enforced" ||
      state.session.clientState !== "publishing" ||
      !this.options.hasVideoEncoder()
    ) {
      return;
    }
    if (
      state.adaptation.profile.useConfiguredSettings &&
      state.adaptation.congestion.current === "normal" &&
      state.adaptation.rateControl.mode !== "enforced"
    ) {
      return;
    }
    const now = performance.now();
    this.updateHealthyRecoveryScore(now);
    const policy = this.options.congestionPolicy();
    if (now - state.adaptation.profile.since < policy.profile_min_switch_interval_ms) {
      return;
    }

    const currentIndex = videoProfileIndex(state.adaptation.profile.current);
    const desiredIndex = videoProfileIndex(
      this.senderDecision({
        priority: "metadata",
        payloadKind: "metadata_json",
        payloadBytes: 0,
        maxDatagramSize: Number.POSITIVE_INFINITY,
        objectAgeMs: 0,
      }).profileTarget,
    );
    if (currentIndex < 0 || desiredIndex < 0 || desiredIndex === currentIndex) {
      return;
    }

    const stateAgeMs = now - state.adaptation.congestion.since;
    const isDowngrade = desiredIndex > currentIndex;
    const upgradeHoldMs = this.recoveryHoldMs(policy.profile_upgrade_hold_ms);
    const holdMs = isDowngrade ? policy.profile_downgrade_hold_ms : upgradeHoldMs;
    if (stateAgeMs < holdMs) {
      return;
    }
    if (
      !isDowngrade &&
      (state.adaptation.recovery.healthySince === undefined ||
        now - state.adaptation.recovery.healthySince < upgradeHoldMs)
    ) {
      return;
    }

    // A constrained uplink cannot afford several intermediate oversized GOPs.
    const candidates = isDowngrade
      ? VIDEO_PROFILES.slice(desiredIndex)
      : VIDEO_PROFILES.slice(desiredIndex, currentIndex).reverse();
    const selected = state.session.response?.selected;
    const nextProfile = candidates.find(
      (profile) => !selected || videoProfileIsAllowed(profile, selected.allowed_video_profiles),
    );
    if (nextProfile) this.applyVideoProfile(nextProfile, isDowngrade ? "downgrade" : "upgrade");
  }
}
