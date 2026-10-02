import {
  type CongestionPolicy,
  type BrowserPublisher,
  type EncodedObjectHeader,
  type ObjectPriority,
  deriveRelayPublisherIngressRate,
  relayPublisherIngestedBytes,
  type RelayPublisherIngressSample,
  type RelayStatsResponse,
  WebMediaRateController,
  type WebMediaRateControlMode,
  type WebMediaRateEstimate,
  type WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import {
  videoProfileIndex,
  VIDEO_PROFILES,
  type VideoDeltaTransportMode,
  type VideoProfile,
  type VideoProfileId,
} from "./video-profiles";
import { formatBytes } from "../ui/display-format";
import type { ClientAppState } from "../app/client-state";
import type { ConnectionConfig } from "../app/client-config";
import {
  calculateCongestionState,
  congestionAction,
  congestionLabel,
  congestionRank,
  desiredVideoProfile,
  pendingLimitForState,
  percentile,
  senderControllerDecision,
  type CongestionRank,
  type CongestionState,
  type DropReason,
  type SenderControllerInput,
  type SenderControllerDecision,
} from "./publisher-congestion-policy";

export { congestionLabel } from "./publisher-congestion-policy";
export type {
  CongestionRank,
  CongestionState,
  DropReason,
  SenderControllerDecision,
  SenderControllerInput,
} from "./publisher-congestion-policy";

export type PendingMediaSend = {
  header: EncodedObjectHeader;
  payload: Uint8Array;
  priority: ObjectPriority;
  createdAt: number;
};

export type ClientPublisherSendState = {
  sent: {
    objects: number;
    bytes: number;
  };
  drops: {
    objects: number;
    videoDeltaObjects: number;
    reasons: Record<DropReason, number>;
  };
  pending: {
    objects: number;
    bytes: number;
    maxObjects: number;
  };
  write: {
    lastMs?: number;
    p50Ms: number;
    p95Ms: number;
    maxMs: number;
  };
};

export type ClientAdaptationState = {
  congestion: {
    current: CongestionState;
    since: number;
    transitionCount: number;
    lastTransitionFrom?: CongestionState;
    lastTransitionTo?: CongestionState;
    lastTransitionAt?: number;
    lastTransitionDwellMs?: number;
    candidateState?: CongestionState;
    candidateSince: number;
    lastObjectAgeMs?: number;
    maxObjectAgeMs: number;
    lastSummaryAt?: number;
  };
  profile: {
    current: VideoProfileId;
    useConfiguredSettings: boolean;
    since: number;
    transitionCount: number;
    lastTransitionFrom?: VideoProfileId;
    lastTransitionTo?: VideoProfileId;
    lastTransitionReason?: "downgrade" | "upgrade" | "initial";
    lastTransitionAt?: number;
    lastTransitionDwellMs?: number;
    lastChangeDrops: number;
    lastChangePlaybackGaps: number;
    lastChangeRemoteAdaptations: number;
  };
  recovery: {
    healthySince?: number;
    healthyScore: number;
  };
  rateControl: {
    mode: WebMediaRateControlMode;
    estimate?: WebMediaRateEstimate;
  };
  video: {
    forceNextKeyframe: boolean;
    dropDeltasUntilKeyframe: boolean;
    decodeGapCount: number;
    decodeMaxGapMs: number;
    continuousPlaybackGapThresholdMs: number;
    deltaTransportMode: VideoDeltaTransportMode;
  };
};

export function createPublisherSendState(): ClientPublisherSendState {
  return {
    sent: {
      objects: 0,
      bytes: 0,
    },
    drops: {
      objects: 0,
      videoDeltaObjects: 0,
      reasons: {
        writer_missing: 0,
        pending_limit: 0,
        object_age: 0,
        writer_slow: 0,
        severe_congestion: 0,
        dependency: 0,
        encoder_queue: 0,
        decoder_queue: 0,
      },
    },
    pending: {
      objects: 0,
      bytes: 0,
      maxObjects: 0,
    },
    write: {
      p50Ms: 0,
      p95Ms: 0,
      maxMs: 0,
    },
  };
}

export function createPublisherAdaptationState(
  config: Pick<ConnectionConfig, "videoProfile" | "videoDeltaTransportMode" | "rateControlMode">,
  now: number,
): ClientAdaptationState {
  return {
    congestion: {
      current: "normal",
      since: now,
      transitionCount: 0,
      candidateSince: now,
      maxObjectAgeMs: 0,
    },
    profile: {
      current: config.videoProfile,
      useConfiguredSettings: true,
      since: now,
      transitionCount: 0,
      lastChangeDrops: 0,
      lastChangePlaybackGaps: 0,
      lastChangeRemoteAdaptations: 0,
    },
    recovery: {
      healthyScore: 0,
    },
    rateControl: {
      mode: config.rateControlMode ?? "shadow",
    },
    video: {
      forceNextKeyframe: false,
      dropDeltasUntilKeyframe: false,
      deltaTransportMode: config.videoDeltaTransportMode,
      decodeGapCount: 0,
      decodeMaxGapMs: 0,
      continuousPlaybackGapThresholdMs: 500,
    },
  };
}

export type PublisherSendControllerState =
  Pick<ClientAppState, "session" | "transport" | "publisherSend" | "adaptation" | "telemetry">;

export type PublisherSendControllerOptions = {
  state: () => PublisherSendControllerState;
  congestionPolicy: () => CongestionPolicy;
  currentVideoProfile: () => VideoProfile;
  hasVideoEncoder: () => boolean;
  configureVideoEncoder: (profile: VideoProfile, reset: boolean) => boolean;
  hasMediaConnection: () => boolean;
  sendMediaObject: (object: Parameters<BrowserPublisher["send"]>[0]) => ReturnType<BrowserPublisher["send"]>;
  resetReliableTrackWriter: (track: string, reason: string) => void;
  resetRetiringReliableTrackWriters: (reason: string) => void;
  finishReliableTrackWriter: (track: string) => void;
  log: (message: string) => void;
  scheduleMetricsRender: () => void;
};

export class PublisherSendController {
  private static readonly RATE_CONTROL_SAMPLE_INTERVAL_MS = 1_000;
  private readonly activeLanes = new Set<"audio" | "video">();
  private queue: PendingMediaSend[] = [];
  private writeSamples: number[] = [];
  private readonly rateController = new WebMediaRateController();
  private transportStats?: WebTransportStatsSnapshot;
  private relayIngressStats?: WebTransportStatsSnapshot;
  private relayIngressSample?: RelayPublisherIngressSample;
  private lastRateControlObservationAt?: number;
  constructor(private readonly options: PublisherSendControllerOptions) {}

  async waitForIdle() {
    while (this.activeLanes.size > 0) {
      await new Promise((resolve) => window.setTimeout(resolve, 10));
    }
  }

  clearQueue() {
    this.queue = [];
    this.writeSamples = [];
    const state = this.options.state();
    state.publisherSend.pending.objects = 0;
    state.publisherSend.pending.bytes = 0;
    state.adaptation.rateControl.estimate = undefined;
    this.rateController.reset();
    this.transportStats = undefined;
    this.relayIngressStats = undefined;
    this.relayIngressSample = undefined;
    this.lastRateControlObservationAt = undefined;
  }

  observeTransportStats(stats?: WebTransportStatsSnapshot) {
    this.transportStats = stats;
    this.observeRateControl(this.preferredRateControlStats());
  }

  observeRelayStats(stats: RelayStatsResponse, now = performance.now()) {
    const state = this.options.state();
    if (state.session.role !== "publisher") return;
    const relayIngestedBytes = relayPublisherIngestedBytes(stats, state.session.response?.namespace);
    if (relayIngestedBytes === undefined) return;
    const sample = {
      timestamp: now,
      senderBytes: state.publisherSend.sent.bytes,
      relayIngestedBytes,
    };
    const rate = deriveRelayPublisherIngressRate(sample, this.relayIngressSample);
    this.relayIngressSample = sample;
    if (!rate) return;
    this.relayIngressStats = {
      timestamp: rate.timestamp,
      measurementSource: "relay_ingress",
      sampleDurationMs: rate.sampleDurationMs,
      bytesSentDelta: rate.senderBytesDelta,
      bytesAcknowledgedDelta: rate.relayIngestedBytesDelta,
      sendRateKbps: rate.sendRateKbps,
      acknowledgedGoodputKbps: rate.acknowledgedGoodputKbps,
      estimatedSendRateKbps: rate.atSendCapacity ? rate.acknowledgedGoodputKbps : undefined,
      atSendCapacity: rate.atSendCapacity,
    };
    this.observeRateControl(this.preferredRateControlStats());
  }

  private preferredRateControlStats() {
    if (
      this.transportStats?.atSendCapacity === true &&
      this.transportStats.estimatedSendRateKbps !== undefined
    ) return this.transportStats;
    if (this.relayIngressStats?.atSendCapacity) {
      return { ...this.transportStats, ...this.relayIngressStats };
    }
    return this.transportStats ?? this.relayIngressStats;
  }

  private observeRateControl(stats?: WebTransportStatsSnapshot) {
    const state = this.options.state();
    this.rateController.setCongestionPressurePolicy(this.options.congestionPolicy());
    if (state.adaptation.rateControl.mode === "off") {
      state.adaptation.rateControl.estimate = undefined;
      return;
    }
    const now = stats?.timestamp ?? performance.now();
    if (
      this.lastRateControlObservationAt !== undefined &&
      now >= this.lastRateControlObservationAt &&
      now - this.lastRateControlObservationAt < PublisherSendController.RATE_CONTROL_SAMPLE_INTERVAL_MS
    ) {
      return;
    }
    this.lastRateControlObservationAt = now;
    state.adaptation.rateControl.estimate = this.rateController.observe({
      now,
      currentBitrateBps: this.options.currentVideoProfile().bitrateBps,
      stats,
      pendingObjects: state.publisherSend.pending.objects,
      writeP95Ms: state.publisherSend.write.p95Ms,
      objectAgeMs: state.adaptation.congestion.lastObjectAgeMs,
    });
    this.updateCongestionState();
    if (state.adaptation.rateControl.mode === "enforced") this.maybeAdaptVideoProfile();
    this.options.scheduleMetricsRender();
  }

  recordDrop(priority: ObjectPriority, reason: DropReason) {
    const state = this.options.state();
    state.publisherSend.drops.objects += 1;
    state.publisherSend.drops.reasons[reason] += 1;
    if (priority === "video_delta") state.publisherSend.drops.videoDeltaObjects += 1;
    this.options.scheduleMetricsRender();
  }

  updateCongestionState() {
    const state = this.options.state();
    const previous = state.adaptation.congestion.current;
    const next = calculateCongestionState({
      transport: state.transport.media.stats,
      writeP95Ms: state.publisherSend.write.p95Ms,
      pendingObjects: state.publisherSend.pending.objects,
      lastObjectAgeMs: state.adaptation.congestion.lastObjectAgeMs,
    }, this.options.congestionPolicy());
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
      const requiredHoldMs = nextRank < previousRank
        ? policy.recovery_hold_ms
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
          `拥塞状态切换：${congestionLabel(previous)} -> ${congestionLabel(next)} ` +
            `(dwell=${Math.round(dwellMs)}ms, transitions=${state.adaptation.congestion.transitionCount})`,
        );
        if (next === "severe") {
          this.shedSevereCongestion("local severe congestion");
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
    this.options.log(`拥塞快速止损：${congestionLabel(previous)} -> ${congestionLabel(target)} (${reason})`);
    if (target === "severe") {
      this.shedSevereCongestion(reason);
    }
    this.maybeAdaptVideoProfile();
  }

  congestionRank(value: CongestionState): CongestionRank {
    return congestionRank(value);
  }

  desiredProfileForCongestion(congestionState: CongestionState): VideoProfileId {
    const state = this.options.state();
    const useRateController = state.adaptation.rateControl.mode === "enforced" &&
      state.adaptation.rateControl.estimate !== undefined;
    const baseline = desiredVideoProfile(
      congestionState,
      useRateController ? undefined : state.transport.media.stats,
      this.options.congestionPolicy(),
    );
    if (!useRateController) return baseline;
    const targetBitrate = state.adaptation.rateControl.estimate!.targetBitrateBps;
    const capacityIndex = VIDEO_PROFILES.findIndex((profile) => profile.bitrateBps <= targetBitrate);
    const rateIndex = capacityIndex < 0 ? VIDEO_PROFILES.length - 1 : capacityIndex;
    const baselineIndex = videoProfileIndex(baseline);
    return VIDEO_PROFILES[Math.max(baselineIndex, rateIndex)]?.id ?? baseline;
  }

  applyVideoProfile(profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") {
    const state = this.options.state();
    try {
      const previousProfile = this.options.currentVideoProfile();
      const now = performance.now();
      if (!this.options.configureVideoEncoder(profile, reason !== "initial")) return;
      state.adaptation.profile.current = profile.id;
      state.adaptation.profile.useConfiguredSettings = false;
      state.adaptation.profile.since = now;
      state.adaptation.video.forceNextKeyframe = true;
      if (reason !== "initial") {
        this.requireFreshVideoKeyframe("camera/main/video", "video profile changed");
        this.discardQueuedVideoDeltas("dependency", false);
      }
      state.adaptation.recovery.healthySince = undefined;
      state.adaptation.recovery.healthyScore = 0;
      state.adaptation.profile.lastChangeDrops = state.publisherSend.drops.objects;
      state.adaptation.profile.lastChangePlaybackGaps = state.adaptation.video.decodeGapCount;
      state.adaptation.profile.lastChangeRemoteAdaptations = state.telemetry.qoe.adaptationRequestsReceived;
      if (reason !== "initial") {
        state.adaptation.profile.transitionCount += 1;
        state.adaptation.profile.lastTransitionFrom = previousProfile.id;
        state.adaptation.profile.lastTransitionTo = profile.id;
        state.adaptation.profile.lastTransitionReason = reason;
        state.adaptation.profile.lastTransitionAt = now;
        state.adaptation.profile.lastTransitionDwellMs = now - state.adaptation.congestion.since;
        this.options.log(
          `视频 profile ${reason === "downgrade" ? "降级" : "升级"}：${previousProfile.label} -> ${profile.label}`,
        );
      }
    } catch (error) {
      this.options.log(`视频 profile 切换失败：${String(error)}`);
    }
  }

  requireFreshVideoKeyframe(track: string, reason: string) {
    const state = this.options.state();
    state.adaptation.video.dropDeltasUntilKeyframe = true;
    state.adaptation.video.forceNextKeyframe = true;
    this.resetReliableTrackWriter(track, reason);
    this.resetRetiringReliableTrackWriters(reason);
  }

  shedSevereCongestion(reason: string) {
    const state = this.options.state();
    if (state.adaptation.video.deltaTransportMode !== "stream_first") {
      return;
    }
    const queued = this.queue.filter((item) => item.priority !== "audio");
    this.queue = this.queue.filter((item) => item.priority === "audio");
    let droppedBytes = 0;
    for (const item of queued) {
      droppedBytes += item.payload.byteLength;
      this.recordDrop(item.priority, "severe_congestion");
    }
    state.publisherSend.pending.objects = Math.max(0, state.publisherSend.pending.objects - queued.length);
    state.publisherSend.pending.bytes = Math.max(0, state.publisherSend.pending.bytes - droppedBytes);
    state.adaptation.video.dropDeltasUntilKeyframe = true;
    state.adaptation.video.forceNextKeyframe = true;
    this.resetReliableTrackWriter("camera/main/video", reason);
    this.resetRetiringReliableTrackWriters(reason);
    this.options.log(
      `严重拥塞止损：丢弃待发送媒体 ${queued.length} 个 / ${formatBytes(droppedBytes)}，下一帧强制关键帧。`,
    );
    this.options.scheduleMetricsRender();
  }

  async sendObject(
    header: EncodedObjectHeader,
    payload: Uint8Array,
    priority: ObjectPriority,
    createdAt = performance.now(),
  ) {
    const state = this.options.state();
    if (!this.options.hasMediaConnection()) {
      this.recordDrop(priority, "writer_missing");
      if (priority === "video_delta" || priority === "video_keyframe") {
        this.requireFreshVideoKeyframe(header.track, "media transport missing");
      }
      return;
    }
    const now = performance.now();
    this.pruneMediaSendQueue(now);
    if (priority === "audio") {
      while (this.queue.filter((item) => item.priority === "audio").length >= 3) {
        this.removeQueuedMediaAt(this.queue.findIndex((item) => item.priority === "audio"), "pending_limit", false);
      }
    }
    // Bound memory as well as object count, including objects already in flight.
    while (state.publisherSend.pending.bytes + payload.byteLength > 2 * 1024 * 1024) {
      const index = this.queue.findIndex((item) => item.priority === "video_delta");
      if (index < 0) {
        this.recordDrop(priority, "pending_limit");
        if (priority !== "audio") this.requireFreshVideoKeyframe(header.track, "media byte limit");
        return;
      }
      this.removeQueuedMediaAt(index, "pending_limit");
    }
    if (priority === "video_keyframe") {
      // Give every GOP its own reliable stream so a new keyframe is not ordered
      // behind the previous GOP. Under congestion/recovery, reset that preceding
      // stream as well so its unacknowledged bytes become obsolete.
      const discardPreviousStream =
        state.adaptation.video.dropDeltasUntilKeyframe ||
        congestionRank(state.adaptation.congestion.current) >= 2 ||
        this.queue.some((item) => item.priority === "video_delta");
      state.adaptation.video.dropDeltasUntilKeyframe = true;
      if (discardPreviousStream) {
        this.resetReliableTrackWriter(header.track, "superseded by a recovery keyframe");
        this.resetRetiringReliableTrackWriters("superseded by a recovery keyframe");
      } else {
        this.finishReliableTrackWriter(header.track);
      }
      this.discardQueuedVideoDeltas("dependency", false);
      this.makeRoomForProtectedMedia();
    } else if (priority !== "video_delta") {
      this.makeRoomForProtectedMedia();
    } else if (state.adaptation.video.dropDeltasUntilKeyframe) {
      this.recordDrop(priority, "dependency");
      return;
    } else {
      this.enforceLatestVideoDeltaWins();
    }
    const objectAgeMs = now - createdAt;
    state.adaptation.congestion.lastObjectAgeMs = objectAgeMs;
    state.adaptation.congestion.maxObjectAgeMs = Math.max(state.adaptation.congestion.maxObjectAgeMs, objectAgeMs);
    const dropReason = this.shouldDropBeforeSend(priority, objectAgeMs);
    if (dropReason) {
      this.recordDrop(priority, dropReason);
      if (priority === "video_delta" || priority === "video_keyframe") {
        this.requireFreshVideoKeyframe(header.track, `media object dropped: ${dropReason}`);
      }
      return;
    }

    state.publisherSend.pending.objects += 1;
    this.queue.push({ header, payload, priority, createdAt });
    state.publisherSend.pending.bytes += payload.byteLength;
    state.publisherSend.pending.maxObjects = Math.max(state.publisherSend.pending.maxObjects, state.publisherSend.pending.objects);
    this.updateCongestionState();
    void this.drainMediaSendQueue();
    this.options.scheduleMetricsRender();
  }

  discardQueuedVideoDeltas(reason: DropReason, requireKeyframe = true) {
    const state = this.options.state();
    for (let index = this.queue.length - 1; index >= 0; index -= 1) {
      if (this.queue[index].priority === "video_delta") {
        this.removeQueuedMediaAt(index, reason, requireKeyframe);
      }
    }
  }

  private recordWriteSample(writeMs: number) {
    const state = this.options.state();
    this.writeSamples.push(writeMs);
    if (this.writeSamples.length > this.options.congestionPolicy().write_sample_window) {
      this.writeSamples.shift();
    }
    state.publisherSend.write.p50Ms = percentile(this.writeSamples, 0.5);
    state.publisherSend.write.p95Ms = percentile(this.writeSamples, 0.95);
    state.publisherSend.write.maxMs = Math.max(state.publisherSend.write.maxMs, writeMs);
    this.updateCongestionState();
    if (writeMs >= this.options.congestionPolicy().severe_write_p95_ms) {
      this.promoteCongestionImmediately("severe", `write=${writeMs.toFixed(1)}ms`);
      this.pruneMediaSendQueue(performance.now());
    }
  }

  private shouldDropBeforeSend(priority: ObjectPriority, objectAgeMs: number) {
    this.updateCongestionState();
    return this.senderDecision({
      priority,
      payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk",
      payloadBytes: 0,
      maxDatagramSize: Number.POSITIVE_INFINITY,
      objectAgeMs,
    }).dropReason;
  }

  private updateHealthyRecoveryScore(now = performance.now()) {
    const state = this.options.state();
    const policy = this.options.congestionPolicy();
    const healthy =
      state.adaptation.congestion.current === "normal" &&
      (state.transport.media.stats?.smoothedRttMs ?? 0) < policy.guarded_rtt_ms &&
      (state.transport.media.stats?.packetLossPerMille ?? 0) < policy.guarded_loss_per_mille &&
      (state.transport.media.stats?.ptoCountDelta ?? 0) === 0 &&
      state.publisherSend.write.p95Ms < policy.guarded_write_p95_ms * 0.6 &&
      state.publisherSend.pending.objects === 0 &&
      (state.adaptation.congestion.lastObjectAgeMs ?? 0) < policy.guarded_object_age_ms * 0.5 &&
      state.publisherSend.drops.objects === state.adaptation.profile.lastChangeDrops &&
      state.adaptation.video.decodeGapCount === state.adaptation.profile.lastChangePlaybackGaps &&
      state.telemetry.qoe.adaptationRequestsReceived === state.adaptation.profile.lastChangeRemoteAdaptations;

    if (!healthy) {
      state.adaptation.recovery.healthySince = undefined;
      state.adaptation.recovery.healthyScore = 0;
      return;
    }

    if (!state.adaptation.recovery.healthySince) {
      state.adaptation.recovery.healthySince = now;
    }
    state.adaptation.recovery.healthyScore = Math.min(100, Math.floor((now - state.adaptation.recovery.healthySince) / 1_000));
  }

  private senderDecision(input: SenderControllerInput): SenderControllerDecision {
    const state = this.options.state();
    const profileTarget = this.desiredProfileForCongestion(state.adaptation.congestion.current);
    return senderControllerDecision(input, {
      congestion: state.adaptation.congestion.current,
      pendingObjects: state.publisherSend.pending.objects,
      deltaTransportMode: state.adaptation.video.deltaTransportMode,
      profileTarget,
    }, this.options.congestionPolicy());
  }

  private maybeAdaptVideoProfile() {
    const state = this.options.state();
    if (state.session.clientState !== "publishing" || !this.options.hasVideoEncoder()) {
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
    const holdMs = isDowngrade ? policy.profile_downgrade_hold_ms : policy.profile_upgrade_hold_ms;
    if (stateAgeMs < holdMs) {
      return;
    }
    if (!isDowngrade && state.adaptation.recovery.healthyScore < 45) {
      return;
    }

    const nextIndex = currentIndex + (isDowngrade ? 1 : -1);
    const nextProfile = VIDEO_PROFILES[nextIndex];
    if (!nextProfile) {
      return;
    }
    this.applyVideoProfile(nextProfile, isDowngrade ? "downgrade" : "upgrade");
  }

  private resetReliableTrackWriter(track: string, reason: string) {
    this.options.resetReliableTrackWriter(track, reason);
  }

  private resetRetiringReliableTrackWriters(reason: string) {
    this.options.resetRetiringReliableTrackWriters(reason);
  }

  private finishReliableTrackWriter(track: string) {
    this.options.finishReliableTrackWriter(track);
  }

  private removeQueuedMediaAt(index: number, reason: DropReason, requireKeyframe = true) {
    const state = this.options.state();
    const [removed] = this.queue.splice(index, 1);
    if (!removed) return false;
    state.publisherSend.pending.objects = Math.max(0, state.publisherSend.pending.objects - 1);
    state.publisherSend.pending.bytes = Math.max(0, state.publisherSend.pending.bytes - removed.payload.byteLength);
    this.recordDrop(removed.priority, reason);
    if (
      requireKeyframe &&
      (removed.priority === "video_delta" || removed.priority === "video_keyframe")
    ) {
      this.requireFreshVideoKeyframe(removed.header.track, `queued media dropped: ${reason}`);
    }
    return true;
  }

  private pruneMediaSendQueue(now = performance.now()) {
    const state = this.options.state();
    const maxAgeMs = congestionAction(
      this.options.congestionPolicy(),
      state.adaptation.congestion.current,
    ).videoDeltaMaxAgeMs
      ?? this.options.congestionPolicy().normal_delta_max_age_ms;
    for (let index = this.queue.length - 1; index >= 0; index -= 1) {
      const item = this.queue[index];
      if ((item.priority === "video_delta" || item.priority === "audio") &&
          now - item.createdAt >= (item.priority === "audio" ? 120 : maxAgeMs)) {
        this.removeQueuedMediaAt(index, "object_age");
      }
    }
  }

  private makeRoomForProtectedMedia() {
    const state = this.options.state();
    const hardLimit = this.options.congestionPolicy().max_pending_objects;
    while (state.publisherSend.pending.objects >= hardLimit) {
      const deltaIndex = this.queue.findIndex((item) => item.priority === "video_delta");
      if (deltaIndex < 0 || !this.removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
    }
  }

  private enforceLatestVideoDeltaWins() {
    const state = this.options.state();
    const maxQueuedDeltas = Math.max(2, Math.min(4,
      pendingLimitForState(this.options.congestionPolicy(), state.adaptation.congestion.current) - 1,
    ));
    while (
      this.queue.filter((item) => item.priority === "video_delta").length >= maxQueuedDeltas
    ) {
      const deltaIndex = this.queue.findIndex((item) => item.priority === "video_delta");
      if (deltaIndex < 0 || !this.removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
    }
  }

  private nextMediaSendIndex(lane: "audio" | "video") {
    const state = this.options.state();
    for (const priority of lane === "audio" ? ["audio"] : ["video_keyframe", "metadata", "video_delta"]) {
      const index = this.queue.findIndex((item) => item.priority === priority);
      if (index >= 0) return index;
    }
    return -1;
  }

  private drainMediaSendQueue() {
    void this.drainLane("audio");
    void this.drainLane("video");
  }

  private async drainLane(lane: "audio" | "video") {
    const state = this.options.state();
    if (this.activeLanes.has(lane)) return;
    this.activeLanes.add(lane);
    try {
      while (this.queue.length > 0) {
        this.pruneMediaSendQueue(performance.now());
        const index = this.nextMediaSendIndex(lane);
        if (index < 0) break;
        const [item] = this.queue.splice(index, 1);
        if (!item) continue;
        const { header, payload, priority, createdAt } = item;
        if (priority === "video_delta" && state.adaptation.video.dropDeltasUntilKeyframe) {
          this.recordDrop(priority, "dependency");
          state.publisherSend.pending.objects = Math.max(0, state.publisherSend.pending.objects - 1);
          state.publisherSend.pending.bytes = Math.max(0, state.publisherSend.pending.bytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
          continue;
        }
        const maxAgeMs = congestionAction(
          this.options.congestionPolicy(),
          state.adaptation.congestion.current,
        ).videoDeltaMaxAgeMs;
        if (
          priority === "video_delta" &&
          maxAgeMs !== undefined &&
          performance.now() - createdAt >= maxAgeMs
        ) {
          this.recordDrop(priority, "object_age");
          this.requireFreshVideoKeyframe(header.track, "media object expired before write");
          state.publisherSend.pending.objects = Math.max(0, state.publisherSend.pending.objects - 1);
          state.publisherSend.pending.bytes = Math.max(0, state.publisherSend.pending.bytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
          continue;
        }
        try {
          const writeStartedAt = performance.now();
          const result = await this.options.sendMediaObject({ header, payload });
          const writeMs = performance.now() - writeStartedAt;
          const completedObjectAgeMs = performance.now() - createdAt;
          state.publisherSend.write.lastMs = writeMs;
          state.adaptation.congestion.lastObjectAgeMs = completedObjectAgeMs;
          state.adaptation.congestion.maxObjectAgeMs = Math.max(state.adaptation.congestion.maxObjectAgeMs, completedObjectAgeMs);
          this.recordWriteSample(writeMs);
          state.publisherSend.sent.objects += 1;
          state.publisherSend.sent.bytes += result.wireBytes;
          if (priority === "video_keyframe") {
            state.adaptation.video.dropDeltasUntilKeyframe = false;
          }
        } catch (error) {
          this.options.log(`媒体 object 发送失败：${String(error)}`);
          this.recordDrop(priority, "writer_slow");
          if (priority === "video_delta" || priority === "video_keyframe") {
            this.requireFreshVideoKeyframe(header.track, "reliable media write failed");
          }
        } finally {
          state.publisherSend.pending.objects = Math.max(0, state.publisherSend.pending.objects - 1);
          state.publisherSend.pending.bytes = Math.max(0, state.publisherSend.pending.bytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
        }
      }
    } finally {
      this.activeLanes.delete(lane);
    }
  }

}
