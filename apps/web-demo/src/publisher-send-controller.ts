import {
  type CongestionPolicy,
  type EncodedObjectHeader,
  type ObjectPriority,
  type PayloadKind,
} from "@moqcast/web-sdk";
import {
  defaultVideoProfileId,
  videoEncoderConfig,
  videoProfileIndex,
  VIDEO_PROFILES,
  type VideoDeltaTransportMode,
  type VideoProfile,
  type VideoProfileId,
} from "./video-profiles";
import { formatBytes } from "./display-format";
import type { ClientAppState } from "./client-state";
import type { ConnectionConfig } from "./client-config";

export type CongestionState = "normal" | "guarded" | "congested" | "severe";
export type CongestionRank = 0 | 1 | 2 | 3;
export type DropReason =
  | "writer_missing"
  | "pending_limit"
  | "object_age"
  | "writer_slow"
  | "severe_congestion"
  | "dependency"
  | "encoder_queue"
  | "decoder_queue";

export type PendingMediaSend = {
  header: EncodedObjectHeader;
  payload: Uint8Array;
  priority: ObjectPriority;
  createdAt: number;
};

export type ClientPublisherSendState = {
  mediaSendQueue: PendingMediaSend[];
  mediaSendDrainActive: boolean;
  lastPaintedFrameAt?: number;
  sentObjects: number;
  sentBytes: number;
  droppedObjects: number;
  droppedVideoDeltaObjects: number;
  dropReasons: Record<DropReason, number>;
  pendingObjects: number;
  pendingBytes: number;
  maxPendingObjects: number;
  lastWriteMs?: number;
  writeP50Ms: number;
  writeP95Ms: number;
  maxWriteMs: number;
  writeSamples: number[];
};

export type ClientAdaptationState = {
  congestionState: CongestionState;
  congestionStateSince: number;
  congestionTransitionCount: number;
  lastCongestionTransitionFrom?: CongestionState;
  lastCongestionTransitionTo?: CongestionState;
  lastCongestionTransitionAt?: number;
  lastCongestionTransitionDwellMs?: number;
  lastObjectAgeMs?: number;
  maxObjectAgeMs: number;
  videoProfile: VideoProfileId;
  useConfiguredVideoSettings: boolean;
  videoProfileSince: number;
  videoProfileTransitionCount: number;
  lastVideoProfileTransitionFrom?: VideoProfileId;
  lastVideoProfileTransitionTo?: VideoProfileId;
  lastVideoProfileTransitionReason?: "downgrade" | "upgrade" | "initial";
  lastVideoProfileTransitionAt?: number;
  lastVideoProfileTransitionDwellMs?: number;
  healthyRecoverySince?: number;
  healthyRecoveryScore: number;
  lastVideoProfileChangeDrops: number;
  lastVideoProfileChangePlaybackGaps: number;
  lastVideoProfileChangeRemoteAdaptations: number;
  forceNextKeyframe: boolean;
  dropVideoDeltasUntilKeyframe: boolean;
  congestionCandidateState?: CongestionState;
  congestionCandidateSince: number;
  videoDecodeGapCount: number;
  videoDecodeMaxGapMs: number;
  videoContinuousPlaybackGapThresholdMs: number;
  videoDeltaTransportMode: VideoDeltaTransportMode;
  lastCongestionSummaryAt?: number;
};

export function createPublisherSendState(): ClientPublisherSendState {
  return {
    mediaSendQueue: [],
    mediaSendDrainActive: false,
    sentObjects: 0,
    sentBytes: 0,
    droppedObjects: 0,
    droppedVideoDeltaObjects: 0,
    dropReasons: {
      writer_missing: 0,
      pending_limit: 0,
      object_age: 0,
      writer_slow: 0,
      severe_congestion: 0,
      dependency: 0,
      encoder_queue: 0,
      decoder_queue: 0,
    },
    pendingObjects: 0,
    pendingBytes: 0,
    maxPendingObjects: 0,
    writeP50Ms: 0,
    writeP95Ms: 0,
    maxWriteMs: 0,
    writeSamples: [],
  };
}

export function createPublisherAdaptationState(
  config: Pick<ConnectionConfig, "videoProfile" | "videoDeltaTransportMode">,
  now: number,
): ClientAdaptationState {
  return {
    congestionState: "normal",
    congestionStateSince: now,
    congestionTransitionCount: 0,
    congestionCandidateSince: now,
    maxObjectAgeMs: 0,
    videoProfile: config.videoProfile,
    useConfiguredVideoSettings: true,
    videoProfileSince: now,
    videoProfileTransitionCount: 0,
    healthyRecoveryScore: 0,
    lastVideoProfileChangeDrops: 0,
    lastVideoProfileChangePlaybackGaps: 0,
    lastVideoProfileChangeRemoteAdaptations: 0,
    forceNextKeyframe: false,
    dropVideoDeltasUntilKeyframe: false,
    videoDeltaTransportMode: config.videoDeltaTransportMode,
    videoDecodeGapCount: 0,
    videoDecodeMaxGapMs: 0,
    videoContinuousPlaybackGapThresholdMs: 500,
  };
}

export type SenderControllerInput = {
  priority: ObjectPriority;
  payloadKind: PayloadKind;
  payloadBytes: number;
  maxDatagramSize: number;
  objectAgeMs: number;
};

export type SenderControllerDecision = {
  dropReason?: DropReason;
  preferDatagram: boolean;
  fallbackToStream: boolean;
  profileTarget: VideoProfileId;
};

type CongestionAction = {
  videoDeltaMaxAgeMs?: number;
  profileDownshiftSteps: number;
};

export type PublisherSendControllerState =
  Pick<ClientAppState, "session" | "transport" | "codec" | "publisherSend" | "adaptation" | "telemetry">;

export type PublisherSendControllerOptions = {
  state: () => PublisherSendControllerState;
  congestionPolicy: () => CongestionPolicy;
  currentVideoProfile: () => VideoProfile;
  log: (message: string) => void;
  scheduleMetricsRender: () => void;
};

export class PublisherSendController {
  private readonly activeLanes = new Set<"audio" | "video">();
  constructor(private readonly options: PublisherSendControllerOptions) {}

  recordDrop(priority: ObjectPriority, reason: DropReason) {
    const state = this.options.state();
    state.publisherSend.droppedObjects += 1;
    state.publisherSend.dropReasons[reason] += 1;
    if (priority === "video_delta") state.publisherSend.droppedVideoDeltaObjects += 1;
    this.options.scheduleMetricsRender();
  }

  updateCongestionState() {
    const state = this.options.state();
    const previous = state.adaptation.congestionState;
    const next = this.calculateCongestionState();
    const now = performance.now();
    if (next !== previous) {
      if (state.adaptation.congestionCandidateState !== next) {
        state.adaptation.congestionCandidateState = next;
        state.adaptation.congestionCandidateSince = now;
      }
      const candidateAgeMs = now - state.adaptation.congestionCandidateSince;
      const previousRank = this.congestionRank(previous);
      const nextRank = this.congestionRank(next);
      const dwellMs = now - state.adaptation.congestionStateSince;
      const policy = this.options.congestionPolicy();
      const requiredHoldMs = nextRank < previousRank
        ? policy.recovery_hold_ms
        : policy.promote_hold_ms;
      if (candidateAgeMs >= requiredHoldMs) {
        state.adaptation.congestionState = next;
        state.adaptation.congestionStateSince = now;
        state.adaptation.congestionTransitionCount += 1;
        state.adaptation.lastCongestionTransitionFrom = previous;
        state.adaptation.lastCongestionTransitionTo = next;
        state.adaptation.lastCongestionTransitionAt = now;
        state.adaptation.lastCongestionTransitionDwellMs = dwellMs;
        state.adaptation.congestionCandidateState = undefined;
        this.options.log(
          `拥塞状态切换：${this.congestionLabel(previous)} -> ${this.congestionLabel(next)} ` +
            `(dwell=${Math.round(dwellMs)}ms, transitions=${state.adaptation.congestionTransitionCount})`,
        );
        if (next === "severe") {
          this.shedSevereCongestion("local severe congestion");
        }
      }
    } else {
      state.adaptation.congestionCandidateState = undefined;
    }
    this.maybeAdaptVideoProfile();
  }

  promoteCongestionImmediately(target: CongestionState, reason: string) {
    const state = this.options.state();
    if (this.congestionRank(target) <= this.congestionRank(state.adaptation.congestionState)) return;
    const previous = state.adaptation.congestionState;
    const now = performance.now();
    const dwellMs = now - state.adaptation.congestionStateSince;
    state.adaptation.congestionState = target;
    state.adaptation.congestionStateSince = now;
    state.adaptation.congestionTransitionCount += 1;
    state.adaptation.lastCongestionTransitionFrom = previous;
    state.adaptation.lastCongestionTransitionTo = target;
    state.adaptation.lastCongestionTransitionAt = now;
    state.adaptation.lastCongestionTransitionDwellMs = dwellMs;
    state.adaptation.congestionCandidateState = undefined;
    this.options.log(`拥塞快速止损：${this.congestionLabel(previous)} -> ${this.congestionLabel(target)} (${reason})`);
    if (target === "severe") {
      this.shedSevereCongestion(reason);
    }
    this.maybeAdaptVideoProfile();
  }

  congestionRank(value: CongestionState): CongestionRank {
    switch (value) {
      case "normal":
        return 0;
      case "guarded":
        return 1;
      case "congested":
        return 2;
      case "severe":
        return 3;
    }
  }

  desiredProfileForCongestion(congestionState: CongestionState): VideoProfileId {
    const state = this.options.state();
    const nominalIndex = videoProfileIndex(defaultVideoProfileId());
    let targetIndex = Math.min(
      VIDEO_PROFILES.length - 1,
      nominalIndex + this.congestionAction(congestionState).profileDownshiftSteps,
    );
    // An application-limited send rate is not a measurement of link capacity.
    const sendRateKbps = state.transport.stats?.atSendCapacity === false
      ? undefined
      : state.transport.stats?.estimatedSendRateKbps;
    if (sendRateKbps !== undefined && sendRateKbps > 0) {
      const capacityKbps = sendRateKbps * (this.options.congestionPolicy().send_rate_safety_margin_per_mille / 1000);
      const capacityIndex = VIDEO_PROFILES.findIndex((profile) => profile.bitrateBps / 1000 <= capacityKbps);
      targetIndex = Math.max(targetIndex, capacityIndex < 0 ? VIDEO_PROFILES.length - 1 : capacityIndex);
    }
    return VIDEO_PROFILES[targetIndex]?.id ?? defaultVideoProfileId();
  }

  applyVideoProfile(profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") {
    const state = this.options.state();
    try {
      const previousProfile = this.options.currentVideoProfile();
      const now = performance.now();
      if (reason !== "initial") {
        state.codec.videoEncoder?.reset();
      }
      state.codec.videoEncoder?.configure(videoEncoderConfig(profile));
      state.adaptation.videoProfile = profile.id;
      state.adaptation.useConfiguredVideoSettings = false;
      state.adaptation.videoProfileSince = now;
      state.adaptation.forceNextKeyframe = true;
      if (reason !== "initial") {
        this.requireFreshVideoKeyframe("camera/main/video", "video profile changed");
        this.discardQueuedVideoDeltas("dependency", false);
      }
      state.adaptation.healthyRecoverySince = undefined;
      state.adaptation.healthyRecoveryScore = 0;
      state.adaptation.lastVideoProfileChangeDrops = state.publisherSend.droppedObjects;
      state.adaptation.lastVideoProfileChangePlaybackGaps = state.adaptation.videoDecodeGapCount;
      state.adaptation.lastVideoProfileChangeRemoteAdaptations = state.telemetry.qoeAdaptationRequestsReceived;
      if (reason !== "initial") {
        state.adaptation.videoProfileTransitionCount += 1;
        state.adaptation.lastVideoProfileTransitionFrom = previousProfile.id;
        state.adaptation.lastVideoProfileTransitionTo = profile.id;
        state.adaptation.lastVideoProfileTransitionReason = reason;
        state.adaptation.lastVideoProfileTransitionAt = now;
        state.adaptation.lastVideoProfileTransitionDwellMs = now - state.adaptation.congestionStateSince;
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
    state.adaptation.dropVideoDeltasUntilKeyframe = true;
    state.adaptation.forceNextKeyframe = true;
    this.resetReliableTrackWriter(track, reason);
    this.resetRetiringReliableTrackWriters(reason);
  }

  shedSevereCongestion(reason: string) {
    const state = this.options.state();
    if (state.adaptation.videoDeltaTransportMode !== "stream_first") {
      return;
    }
    const queued = state.publisherSend.mediaSendQueue.filter((item) => item.priority !== "audio");
    state.publisherSend.mediaSendQueue = state.publisherSend.mediaSendQueue.filter((item) => item.priority === "audio");
    let droppedBytes = 0;
    for (const item of queued) {
      droppedBytes += item.payload.byteLength;
      this.recordDrop(item.priority, "severe_congestion");
    }
    state.publisherSend.pendingObjects = Math.max(0, state.publisherSend.pendingObjects - queued.length);
    state.publisherSend.pendingBytes = Math.max(0, state.publisherSend.pendingBytes - droppedBytes);
    state.adaptation.dropVideoDeltasUntilKeyframe = true;
    state.adaptation.forceNextKeyframe = true;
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
    const transport = state.transport.media;
    if (!transport) {
      this.recordDrop(priority, "writer_missing");
      if (priority === "video_delta" || priority === "video_keyframe") {
        this.requireFreshVideoKeyframe(header.track, "media transport missing");
      }
      return;
    }
    const now = performance.now();
    this.pruneMediaSendQueue(now);
    if (priority === "audio") {
      while (state.publisherSend.mediaSendQueue.filter((item) => item.priority === "audio").length >= 3) {
        this.removeQueuedMediaAt(state.publisherSend.mediaSendQueue.findIndex((item) => item.priority === "audio"), "pending_limit", false);
      }
    }
    // Bound memory as well as object count, including objects already in flight.
    while (state.publisherSend.pendingBytes + payload.byteLength > 2 * 1024 * 1024) {
      const index = state.publisherSend.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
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
        state.adaptation.dropVideoDeltasUntilKeyframe ||
        this.congestionRank(state.adaptation.congestionState) >= 2 ||
        state.publisherSend.mediaSendQueue.some((item) => item.priority === "video_delta");
      state.adaptation.dropVideoDeltasUntilKeyframe = true;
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
    } else if (state.adaptation.dropVideoDeltasUntilKeyframe) {
      this.recordDrop(priority, "dependency");
      return;
    } else {
      this.enforceLatestVideoDeltaWins();
    }
    const objectAgeMs = now - createdAt;
    state.adaptation.lastObjectAgeMs = objectAgeMs;
    state.adaptation.maxObjectAgeMs = Math.max(state.adaptation.maxObjectAgeMs, objectAgeMs);
    const dropReason = this.shouldDropBeforeSend(priority, objectAgeMs);
    if (dropReason) {
      this.recordDrop(priority, dropReason);
      if (priority === "video_delta" || priority === "video_keyframe") {
        this.requireFreshVideoKeyframe(header.track, `media object dropped: ${dropReason}`);
      }
      return;
    }

    state.publisherSend.pendingObjects += 1;
    state.publisherSend.mediaSendQueue.push({ header, payload, priority, createdAt });
    state.publisherSend.pendingBytes += payload.byteLength;
    state.publisherSend.maxPendingObjects = Math.max(state.publisherSend.maxPendingObjects, state.publisherSend.pendingObjects);
    this.updateCongestionState();
    void this.drainMediaSendQueue();
    this.options.scheduleMetricsRender();
  }

  discardQueuedVideoDeltas(reason: DropReason, requireKeyframe = true) {
    const state = this.options.state();
    for (let index = state.publisherSend.mediaSendQueue.length - 1; index >= 0; index -= 1) {
      if (state.publisherSend.mediaSendQueue[index].priority === "video_delta") {
        this.removeQueuedMediaAt(index, reason, requireKeyframe);
      }
    }
  }

  private calculateCongestionState(): CongestionState {
    const state = this.options.state();
    const policy = this.options.congestionPolicy();
    const transport = state.transport.stats;
    const packetLossPerMille = transport?.packetsSentDelta && transport.packetsLostDelta !== undefined
      ? Math.min(1000, Math.round((transport.packetsLostDelta / Math.max(1, transport.packetsSentDelta)) * 1000))
      : undefined;
    const transportSevere = (transport?.smoothedRttMs ?? 0) >= policy.severe_rtt_ms
      || (packetLossPerMille ?? 0) >= policy.severe_loss_per_mille
      || (transport?.ptoCountDelta ?? 0) >= policy.severe_pto_count;
    const transportCongested = (transport?.smoothedRttMs ?? 0) >= policy.congested_rtt_ms
      || (packetLossPerMille ?? 0) >= policy.congested_loss_per_mille;
    const transportGuarded = (transport?.smoothedRttMs ?? 0) >= policy.guarded_rtt_ms
      || (packetLossPerMille ?? 0) >= policy.guarded_loss_per_mille;
    if (transportSevere) return "severe";
    if (
      state.publisherSend.writeP95Ms >= policy.severe_write_p95_ms ||
      state.publisherSend.pendingObjects >= policy.severe_pending_objects ||
      (state.adaptation.lastObjectAgeMs ?? 0) >= policy.severe_object_age_ms
    ) {
      return "severe";
    }
    if (
      state.publisherSend.writeP95Ms >= policy.congested_write_p95_ms ||
      state.publisherSend.pendingObjects >= policy.congested_pending_objects ||
      (state.adaptation.lastObjectAgeMs ?? 0) >= policy.congested_object_age_ms
    ) {
      return "congested";
    }
    if (transportCongested) return "congested";
    if (
      state.publisherSend.writeP95Ms >= policy.guarded_write_p95_ms ||
      state.publisherSend.pendingObjects >= policy.guarded_pending_objects ||
      (state.adaptation.lastObjectAgeMs ?? 0) >= policy.guarded_object_age_ms
    ) {
      return "guarded";
    }
    if (transportGuarded) return "guarded";
    return "normal";
  }

  private recordWriteSample(writeMs: number) {
    const state = this.options.state();
    state.publisherSend.writeSamples.push(writeMs);
    if (state.publisherSend.writeSamples.length > this.options.congestionPolicy().write_sample_window) {
      state.publisherSend.writeSamples.shift();
    }
    state.publisherSend.writeP50Ms = this.percentile(state.publisherSend.writeSamples, 0.5);
    state.publisherSend.writeP95Ms = this.percentile(state.publisherSend.writeSamples, 0.95);
    state.publisherSend.maxWriteMs = Math.max(state.publisherSend.maxWriteMs, writeMs);
    this.updateCongestionState();
    if (writeMs >= this.options.congestionPolicy().severe_write_p95_ms) {
      this.promoteCongestionImmediately("severe", `write=${writeMs.toFixed(1)}ms`);
      this.pruneMediaSendQueue(performance.now());
    }
  }

  private percentile(values: number[], quantile: number) {
    if (!values.length) {
      return 0;
    }
    const sorted = [...values].sort((left, right) => left - right);
    const index = Math.min(sorted.length - 1, Math.ceil(sorted.length * quantile) - 1);
    return sorted[index];
  }

  private shouldDropBeforeSend(priority: ObjectPriority, objectAgeMs: number) {
    this.updateCongestionState();
    return this.senderControllerDecision({
      priority,
      payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk",
      payloadBytes: 0,
      maxDatagramSize: Number.POSITIVE_INFINITY,
      objectAgeMs,
    }).dropReason;
  }

  private pendingLimitForState(congestionState: CongestionState) {
    const policy = this.options.congestionPolicy();
    switch (congestionState) {
      case "normal":
        return policy.max_pending_objects;
      case "guarded":
        return policy.guarded_pending_limit;
      case "congested":
        return policy.congested_pending_limit;
      case "severe":
        return policy.severe_pending_limit;
    }
  }

  private congestionLabel(value: CongestionState) {
    switch (value) {
      case "normal":
        return "Normal";
      case "guarded":
        return "Guarded";
      case "congested":
        return "Congested";
      case "severe":
        return "Severe";
    }
  }

  private updateHealthyRecoveryScore(now = performance.now()) {
    const state = this.options.state();
    const policy = this.options.congestionPolicy();
    const healthy =
      state.adaptation.congestionState === "normal" &&
      (state.transport.stats?.smoothedRttMs ?? 0) < policy.guarded_rtt_ms &&
      (state.transport.stats?.packetsLostDelta ?? 0) < policy.guarded_loss_per_mille &&
      (state.transport.stats?.ptoCountDelta ?? 0) === 0 &&
      state.publisherSend.writeP95Ms < policy.guarded_write_p95_ms * 0.6 &&
      state.publisherSend.pendingObjects === 0 &&
      (state.adaptation.lastObjectAgeMs ?? 0) < policy.guarded_object_age_ms * 0.5 &&
      state.publisherSend.droppedObjects === state.adaptation.lastVideoProfileChangeDrops &&
      state.adaptation.videoDecodeGapCount === state.adaptation.lastVideoProfileChangePlaybackGaps &&
      state.telemetry.qoeAdaptationRequestsReceived === state.adaptation.lastVideoProfileChangeRemoteAdaptations;

    if (!healthy) {
      state.adaptation.healthyRecoverySince = undefined;
      state.adaptation.healthyRecoveryScore = 0;
      return;
    }

    if (!state.adaptation.healthyRecoverySince) {
      state.adaptation.healthyRecoverySince = now;
    }
    state.adaptation.healthyRecoveryScore = Math.min(100, Math.floor((now - state.adaptation.healthyRecoverySince) / 1_000));
  }

  private senderControllerDecision(input: SenderControllerInput): SenderControllerDecision {
    const state = this.options.state();
    const profileTarget = this.desiredProfileForCongestion(state.adaptation.congestionState);
    let dropReason: DropReason | undefined;
    if (input.priority === "video_delta") {
      const maxAge = this.congestionAction(state.adaptation.congestionState).videoDeltaMaxAgeMs;
      if (maxAge !== undefined && input.objectAgeMs >= maxAge) {
        dropReason = "object_age";
      } else if (state.publisherSend.pendingObjects >= Math.min(this.pendingLimitForState(state.adaptation.congestionState), this.options.congestionPolicy().max_pending_objects - 1)) {
        dropReason = "pending_limit";
      }
    } else if (state.publisherSend.pendingObjects >= this.options.congestionPolicy().max_pending_objects - (input.priority === "audio" ? 0 : 1)) {
      dropReason = "pending_limit";
    }
    const preferDatagram =
      input.payloadKind === "encoded_audio_batch" ||
      (input.priority === "video_delta" && state.adaptation.videoDeltaTransportMode === "datagram_first");
    return {
      dropReason,
      preferDatagram,
      fallbackToStream: preferDatagram && input.payloadBytes > input.maxDatagramSize,
      profileTarget,
    };
  }

  private maybeAdaptVideoProfile() {
    const state = this.options.state();
    if (state.session.clientState !== "publishing" || !state.codec.videoEncoder) {
      return;
    }
    if (state.adaptation.useConfiguredVideoSettings && state.adaptation.congestionState === "normal") {
      return;
    }
    const now = performance.now();
    this.updateHealthyRecoveryScore(now);
    const policy = this.options.congestionPolicy();
    if (now - state.adaptation.videoProfileSince < policy.profile_min_switch_interval_ms) {
      return;
    }

    const currentIndex = videoProfileIndex(state.adaptation.videoProfile);
    const desiredIndex = videoProfileIndex(
      this.senderControllerDecision({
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

    const stateAgeMs = now - state.adaptation.congestionStateSince;
    const isDowngrade = desiredIndex > currentIndex;
    const holdMs = isDowngrade ? policy.profile_downgrade_hold_ms : policy.profile_upgrade_hold_ms;
    if (stateAgeMs < holdMs) {
      return;
    }
    if (!isDowngrade && state.adaptation.healthyRecoveryScore < 45) {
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
    this.options.state().transport.publisher?.resetReliableTrackWriter(track, reason);
  }

  private resetRetiringReliableTrackWriters(reason: string) {
    this.options.state().transport.publisher?.resetRetiringReliableTrackWriters(reason);
  }

  private finishReliableTrackWriter(track: string) {
    this.options.state().transport.publisher?.finishReliableTrackWriter(track);
  }

  private removeQueuedMediaAt(index: number, reason: DropReason, requireKeyframe = true) {
    const state = this.options.state();
    const [removed] = state.publisherSend.mediaSendQueue.splice(index, 1);
    if (!removed) return false;
    state.publisherSend.pendingObjects = Math.max(0, state.publisherSend.pendingObjects - 1);
    state.publisherSend.pendingBytes = Math.max(0, state.publisherSend.pendingBytes - removed.payload.byteLength);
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
    const maxAgeMs = this.congestionAction(state.adaptation.congestionState).videoDeltaMaxAgeMs
      ?? this.options.congestionPolicy().normal_delta_max_age_ms;
    for (let index = state.publisherSend.mediaSendQueue.length - 1; index >= 0; index -= 1) {
      const item = state.publisherSend.mediaSendQueue[index];
      if ((item.priority === "video_delta" || item.priority === "audio") &&
          now - item.createdAt >= (item.priority === "audio" ? 120 : maxAgeMs)) {
        this.removeQueuedMediaAt(index, "object_age");
      }
    }
  }

  private makeRoomForProtectedMedia() {
    const state = this.options.state();
    const hardLimit = this.options.congestionPolicy().max_pending_objects;
    while (state.publisherSend.pendingObjects >= hardLimit) {
      const deltaIndex = state.publisherSend.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
      if (deltaIndex < 0 || !this.removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
    }
  }

  private enforceLatestVideoDeltaWins() {
    const state = this.options.state();
    const maxQueuedDeltas = Math.max(2, Math.min(4, this.pendingLimitForState(state.adaptation.congestionState) - 1));
    while (
      state.publisherSend.mediaSendQueue.filter((item) => item.priority === "video_delta").length >= maxQueuedDeltas
    ) {
      const deltaIndex = state.publisherSend.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
      if (deltaIndex < 0 || !this.removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
    }
  }

  private nextMediaSendIndex(lane: "audio" | "video") {
    const state = this.options.state();
    for (const priority of lane === "audio" ? ["audio"] : ["video_keyframe", "metadata", "video_delta"]) {
      const index = state.publisherSend.mediaSendQueue.findIndex((item) => item.priority === priority);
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
    state.publisherSend.mediaSendDrainActive = true;
    try {
      while (state.publisherSend.mediaSendQueue.length > 0) {
        this.pruneMediaSendQueue(performance.now());
        const index = this.nextMediaSendIndex(lane);
        if (index < 0) break;
        const [item] = state.publisherSend.mediaSendQueue.splice(index, 1);
        if (!item) continue;
        const { header, payload, priority, createdAt } = item;
        if (priority === "video_delta" && state.adaptation.dropVideoDeltasUntilKeyframe) {
          this.recordDrop(priority, "dependency");
          state.publisherSend.pendingObjects = Math.max(0, state.publisherSend.pendingObjects - 1);
          state.publisherSend.pendingBytes = Math.max(0, state.publisherSend.pendingBytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
          continue;
        }
        const maxAgeMs = this.congestionAction(state.adaptation.congestionState).videoDeltaMaxAgeMs;
        if (
          priority === "video_delta" &&
          maxAgeMs !== undefined &&
          performance.now() - createdAt >= maxAgeMs
        ) {
          this.recordDrop(priority, "object_age");
          this.requireFreshVideoKeyframe(header.track, "media object expired before write");
          state.publisherSend.pendingObjects = Math.max(0, state.publisherSend.pendingObjects - 1);
          state.publisherSend.pendingBytes = Math.max(0, state.publisherSend.pendingBytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
          continue;
        }
        try {
          const publisher = state.transport.publisher;
          if (!publisher) throw new Error("missing SDK publisher");
          const writeStartedAt = performance.now();
          const result = await publisher.send({ header, payload });
          const writeMs = performance.now() - writeStartedAt;
          const completedObjectAgeMs = performance.now() - createdAt;
          state.publisherSend.lastWriteMs = writeMs;
          state.adaptation.lastObjectAgeMs = completedObjectAgeMs;
          state.adaptation.maxObjectAgeMs = Math.max(state.adaptation.maxObjectAgeMs, completedObjectAgeMs);
          this.recordWriteSample(writeMs);
          state.publisherSend.sentObjects += 1;
          state.publisherSend.sentBytes += result.wireBytes;
          if (priority === "video_keyframe") {
            state.adaptation.dropVideoDeltasUntilKeyframe = false;
          }
        } catch (error) {
          this.options.log(`媒体 object 发送失败：${String(error)}`);
          this.recordDrop(priority, "writer_slow");
          if (priority === "video_delta" || priority === "video_keyframe") {
            this.requireFreshVideoKeyframe(header.track, "reliable media write failed");
          }
        } finally {
          state.publisherSend.pendingObjects -= 1;
          state.publisherSend.pendingBytes = Math.max(0, state.publisherSend.pendingBytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
        }
      }
    } finally {
      this.activeLanes.delete(lane);
      state.publisherSend.mediaSendDrainActive = this.activeLanes.size > 0;
    }
  }

  private congestionAction(congestionState: CongestionState): CongestionAction {
    const policy = this.options.congestionPolicy();
    switch (congestionState) {
      case "normal":
        return {
          videoDeltaMaxAgeMs: policy.normal_delta_max_age_ms,
          profileDownshiftSteps: 0,
        };
      case "guarded":
        return {
          videoDeltaMaxAgeMs: policy.guarded_delta_max_age_ms,
          profileDownshiftSteps: policy.guarded_video_profile_downshift_steps,
        };
      case "congested":
        return {
          videoDeltaMaxAgeMs: policy.congested_delta_max_age_ms,
          profileDownshiftSteps: policy.congested_video_profile_downshift_steps,
        };
      case "severe":
        return {
          videoDeltaMaxAgeMs: policy.severe_delta_max_age_ms,
          profileDownshiftSteps: policy.severe_video_profile_downshift_steps,
        };
    }
  }
}
