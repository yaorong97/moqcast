import {
  type BrowserPublisher,
  type CongestionPolicy,
  type EncodedObjectHeader,
  type ObjectPriority,
  type PayloadKind,
  type WebTransportStatsSnapshot,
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

export type PublisherSendControllerState = {
  clientState: string;
  publisher?: BrowserPublisher;
  mediaTransport?: WebTransport;
  mediaTransportStats?: WebTransportStatsSnapshot;
  mediaSendQueue: PendingMediaSend[];
  mediaSendDrainActive: boolean;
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
  congestionState: CongestionState;
  congestionStateSince: number;
  congestionTransitionCount: number;
  lastCongestionTransitionFrom?: CongestionState;
  lastCongestionTransitionTo?: CongestionState;
  lastCongestionTransitionAt?: number;
  lastCongestionTransitionDwellMs?: number;
  lastObjectAgeMs?: number;
  maxObjectAgeMs: number;
  videoEncoder?: VideoEncoder;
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
  qoeAdaptationRequestsReceived: number;
  congestionCandidateState?: CongestionState;
  congestionCandidateSince: number;
  videoDecodeGapCount: number;
  videoDeltaTransportMode: VideoDeltaTransportMode;
};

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
    state.droppedObjects += 1;
    state.dropReasons[reason] += 1;
    if (priority === "video_delta") state.droppedVideoDeltaObjects += 1;
    this.options.scheduleMetricsRender();
  }

  updateCongestionState() {
    const state = this.options.state();
    const previous = state.congestionState;
    const next = this.calculateCongestionState();
    const now = performance.now();
    if (next !== previous) {
      if (state.congestionCandidateState !== next) {
        state.congestionCandidateState = next;
        state.congestionCandidateSince = now;
      }
      const candidateAgeMs = now - state.congestionCandidateSince;
      const previousRank = this.congestionRank(previous);
      const nextRank = this.congestionRank(next);
      const dwellMs = now - state.congestionStateSince;
      const policy = this.options.congestionPolicy();
      const requiredHoldMs = nextRank < previousRank
        ? policy.recovery_hold_ms
        : policy.promote_hold_ms;
      if (candidateAgeMs >= requiredHoldMs) {
        state.congestionState = next;
        state.congestionStateSince = now;
        state.congestionTransitionCount += 1;
        state.lastCongestionTransitionFrom = previous;
        state.lastCongestionTransitionTo = next;
        state.lastCongestionTransitionAt = now;
        state.lastCongestionTransitionDwellMs = dwellMs;
        state.congestionCandidateState = undefined;
        this.options.log(
          `拥塞状态切换：${this.congestionLabel(previous)} -> ${this.congestionLabel(next)} ` +
            `(dwell=${Math.round(dwellMs)}ms, transitions=${state.congestionTransitionCount})`,
        );
        if (next === "severe") {
          this.shedSevereCongestion("local severe congestion");
        }
      }
    } else {
      state.congestionCandidateState = undefined;
    }
    this.maybeAdaptVideoProfile();
  }

  promoteCongestionImmediately(target: CongestionState, reason: string) {
    const state = this.options.state();
    if (this.congestionRank(target) <= this.congestionRank(state.congestionState)) return;
    const previous = state.congestionState;
    const now = performance.now();
    const dwellMs = now - state.congestionStateSince;
    state.congestionState = target;
    state.congestionStateSince = now;
    state.congestionTransitionCount += 1;
    state.lastCongestionTransitionFrom = previous;
    state.lastCongestionTransitionTo = target;
    state.lastCongestionTransitionAt = now;
    state.lastCongestionTransitionDwellMs = dwellMs;
    state.congestionCandidateState = undefined;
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
    const sendRateKbps = state.mediaTransportStats?.atSendCapacity === false
      ? undefined
      : state.mediaTransportStats?.estimatedSendRateKbps;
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
        state.videoEncoder?.reset();
      }
      state.videoEncoder?.configure(videoEncoderConfig(profile));
      state.videoProfile = profile.id;
      state.useConfiguredVideoSettings = false;
      state.videoProfileSince = now;
      state.forceNextKeyframe = true;
      if (reason !== "initial") {
        this.requireFreshVideoKeyframe("camera/main/video", "video profile changed");
        this.discardQueuedVideoDeltas("dependency", false);
      }
      state.healthyRecoverySince = undefined;
      state.healthyRecoveryScore = 0;
      state.lastVideoProfileChangeDrops = state.droppedObjects;
      state.lastVideoProfileChangePlaybackGaps = state.videoDecodeGapCount;
      state.lastVideoProfileChangeRemoteAdaptations = state.qoeAdaptationRequestsReceived;
      if (reason !== "initial") {
        state.videoProfileTransitionCount += 1;
        state.lastVideoProfileTransitionFrom = previousProfile.id;
        state.lastVideoProfileTransitionTo = profile.id;
        state.lastVideoProfileTransitionReason = reason;
        state.lastVideoProfileTransitionAt = now;
        state.lastVideoProfileTransitionDwellMs = now - state.congestionStateSince;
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
    state.dropVideoDeltasUntilKeyframe = true;
    state.forceNextKeyframe = true;
    this.resetReliableTrackWriter(track, reason);
    this.resetRetiringReliableTrackWriters(reason);
  }

  shedSevereCongestion(reason: string) {
    const state = this.options.state();
    if (state.videoDeltaTransportMode !== "stream_first") {
      return;
    }
    const queued = state.mediaSendQueue.filter((item) => item.priority !== "audio");
    state.mediaSendQueue = state.mediaSendQueue.filter((item) => item.priority === "audio");
    let droppedBytes = 0;
    for (const item of queued) {
      droppedBytes += item.payload.byteLength;
      this.recordDrop(item.priority, "severe_congestion");
    }
    state.pendingObjects = Math.max(0, state.pendingObjects - queued.length);
    state.pendingBytes = Math.max(0, state.pendingBytes - droppedBytes);
    state.dropVideoDeltasUntilKeyframe = true;
    state.forceNextKeyframe = true;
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
    const transport = state.mediaTransport;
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
      while (state.mediaSendQueue.filter((item) => item.priority === "audio").length >= 3) {
        this.removeQueuedMediaAt(state.mediaSendQueue.findIndex((item) => item.priority === "audio"), "pending_limit", false);
      }
    }
    // Bound memory as well as object count, including objects already in flight.
    while (state.pendingBytes + payload.byteLength > 2 * 1024 * 1024) {
      const index = state.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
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
        state.dropVideoDeltasUntilKeyframe ||
        this.congestionRank(state.congestionState) >= 2 ||
        state.mediaSendQueue.some((item) => item.priority === "video_delta");
      state.dropVideoDeltasUntilKeyframe = true;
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
    } else if (state.dropVideoDeltasUntilKeyframe) {
      this.recordDrop(priority, "dependency");
      return;
    } else {
      this.enforceLatestVideoDeltaWins();
    }
    const objectAgeMs = now - createdAt;
    state.lastObjectAgeMs = objectAgeMs;
    state.maxObjectAgeMs = Math.max(state.maxObjectAgeMs, objectAgeMs);
    const dropReason = this.shouldDropBeforeSend(priority, objectAgeMs);
    if (dropReason) {
      this.recordDrop(priority, dropReason);
      if (priority === "video_delta" || priority === "video_keyframe") {
        this.requireFreshVideoKeyframe(header.track, `media object dropped: ${dropReason}`);
      }
      return;
    }

    state.pendingObjects += 1;
    state.mediaSendQueue.push({ header, payload, priority, createdAt });
    state.pendingBytes += payload.byteLength;
    state.maxPendingObjects = Math.max(state.maxPendingObjects, state.pendingObjects);
    this.updateCongestionState();
    void this.drainMediaSendQueue();
    this.options.scheduleMetricsRender();
  }

  discardQueuedVideoDeltas(reason: DropReason, requireKeyframe = true) {
    const state = this.options.state();
    for (let index = state.mediaSendQueue.length - 1; index >= 0; index -= 1) {
      if (state.mediaSendQueue[index].priority === "video_delta") {
        this.removeQueuedMediaAt(index, reason, requireKeyframe);
      }
    }
  }

  private calculateCongestionState(): CongestionState {
    const state = this.options.state();
    const policy = this.options.congestionPolicy();
    const transport = state.mediaTransportStats;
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
      state.writeP95Ms >= policy.severe_write_p95_ms ||
      state.pendingObjects >= policy.severe_pending_objects ||
      (state.lastObjectAgeMs ?? 0) >= policy.severe_object_age_ms
    ) {
      return "severe";
    }
    if (
      state.writeP95Ms >= policy.congested_write_p95_ms ||
      state.pendingObjects >= policy.congested_pending_objects ||
      (state.lastObjectAgeMs ?? 0) >= policy.congested_object_age_ms
    ) {
      return "congested";
    }
    if (transportCongested) return "congested";
    if (
      state.writeP95Ms >= policy.guarded_write_p95_ms ||
      state.pendingObjects >= policy.guarded_pending_objects ||
      (state.lastObjectAgeMs ?? 0) >= policy.guarded_object_age_ms
    ) {
      return "guarded";
    }
    if (transportGuarded) return "guarded";
    return "normal";
  }

  private recordWriteSample(writeMs: number) {
    const state = this.options.state();
    state.writeSamples.push(writeMs);
    if (state.writeSamples.length > this.options.congestionPolicy().write_sample_window) {
      state.writeSamples.shift();
    }
    state.writeP50Ms = this.percentile(state.writeSamples, 0.5);
    state.writeP95Ms = this.percentile(state.writeSamples, 0.95);
    state.maxWriteMs = Math.max(state.maxWriteMs, writeMs);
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
      state.congestionState === "normal" &&
      (state.mediaTransportStats?.smoothedRttMs ?? 0) < policy.guarded_rtt_ms &&
      (state.mediaTransportStats?.packetsLostDelta ?? 0) < policy.guarded_loss_per_mille &&
      (state.mediaTransportStats?.ptoCountDelta ?? 0) === 0 &&
      state.writeP95Ms < policy.guarded_write_p95_ms * 0.6 &&
      state.pendingObjects === 0 &&
      (state.lastObjectAgeMs ?? 0) < policy.guarded_object_age_ms * 0.5 &&
      state.droppedObjects === state.lastVideoProfileChangeDrops &&
      state.videoDecodeGapCount === state.lastVideoProfileChangePlaybackGaps &&
      state.qoeAdaptationRequestsReceived === state.lastVideoProfileChangeRemoteAdaptations;

    if (!healthy) {
      state.healthyRecoverySince = undefined;
      state.healthyRecoveryScore = 0;
      return;
    }

    if (!state.healthyRecoverySince) {
      state.healthyRecoverySince = now;
    }
    state.healthyRecoveryScore = Math.min(100, Math.floor((now - state.healthyRecoverySince) / 1_000));
  }

  private senderControllerDecision(input: SenderControllerInput): SenderControllerDecision {
    const state = this.options.state();
    const profileTarget = this.desiredProfileForCongestion(state.congestionState);
    let dropReason: DropReason | undefined;
    if (input.priority === "video_delta") {
      const maxAge = this.congestionAction(state.congestionState).videoDeltaMaxAgeMs;
      if (maxAge !== undefined && input.objectAgeMs >= maxAge) {
        dropReason = "object_age";
      } else if (state.pendingObjects >= Math.min(this.pendingLimitForState(state.congestionState), this.options.congestionPolicy().max_pending_objects - 1)) {
        dropReason = "pending_limit";
      }
    } else if (state.pendingObjects >= this.options.congestionPolicy().max_pending_objects - (input.priority === "audio" ? 0 : 1)) {
      dropReason = "pending_limit";
    }
    const preferDatagram =
      input.payloadKind === "encoded_audio_batch" ||
      (input.priority === "video_delta" && state.videoDeltaTransportMode === "datagram_first");
    return {
      dropReason,
      preferDatagram,
      fallbackToStream: preferDatagram && input.payloadBytes > input.maxDatagramSize,
      profileTarget,
    };
  }

  private maybeAdaptVideoProfile() {
    const state = this.options.state();
    if (state.clientState !== "publishing" || !state.videoEncoder) {
      return;
    }
    if (state.useConfiguredVideoSettings && state.congestionState === "normal") {
      return;
    }
    const now = performance.now();
    this.updateHealthyRecoveryScore(now);
    const policy = this.options.congestionPolicy();
    if (now - state.videoProfileSince < policy.profile_min_switch_interval_ms) {
      return;
    }

    const currentIndex = videoProfileIndex(state.videoProfile);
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

    const stateAgeMs = now - state.congestionStateSince;
    const isDowngrade = desiredIndex > currentIndex;
    const holdMs = isDowngrade ? policy.profile_downgrade_hold_ms : policy.profile_upgrade_hold_ms;
    if (stateAgeMs < holdMs) {
      return;
    }
    if (!isDowngrade && state.healthyRecoveryScore < 45) {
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
    this.options.state().publisher?.resetReliableTrackWriter(track, reason);
  }

  private resetRetiringReliableTrackWriters(reason: string) {
    this.options.state().publisher?.resetRetiringReliableTrackWriters(reason);
  }

  private finishReliableTrackWriter(track: string) {
    this.options.state().publisher?.finishReliableTrackWriter(track);
  }

  private removeQueuedMediaAt(index: number, reason: DropReason, requireKeyframe = true) {
    const state = this.options.state();
    const [removed] = state.mediaSendQueue.splice(index, 1);
    if (!removed) return false;
    state.pendingObjects = Math.max(0, state.pendingObjects - 1);
    state.pendingBytes = Math.max(0, state.pendingBytes - removed.payload.byteLength);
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
    const maxAgeMs = this.congestionAction(state.congestionState).videoDeltaMaxAgeMs
      ?? this.options.congestionPolicy().normal_delta_max_age_ms;
    for (let index = state.mediaSendQueue.length - 1; index >= 0; index -= 1) {
      const item = state.mediaSendQueue[index];
      if ((item.priority === "video_delta" || item.priority === "audio") &&
          now - item.createdAt >= (item.priority === "audio" ? 120 : maxAgeMs)) {
        this.removeQueuedMediaAt(index, "object_age");
      }
    }
  }

  private makeRoomForProtectedMedia() {
    const state = this.options.state();
    const hardLimit = this.options.congestionPolicy().max_pending_objects;
    while (state.pendingObjects >= hardLimit) {
      const deltaIndex = state.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
      if (deltaIndex < 0 || !this.removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
    }
  }

  private enforceLatestVideoDeltaWins() {
    const state = this.options.state();
    const maxQueuedDeltas = Math.max(2, Math.min(4, this.pendingLimitForState(state.congestionState) - 1));
    while (
      state.mediaSendQueue.filter((item) => item.priority === "video_delta").length >= maxQueuedDeltas
    ) {
      const deltaIndex = state.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
      if (deltaIndex < 0 || !this.removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
    }
  }

  private nextMediaSendIndex(lane: "audio" | "video") {
    const state = this.options.state();
    for (const priority of lane === "audio" ? ["audio"] : ["video_keyframe", "metadata", "video_delta"]) {
      const index = state.mediaSendQueue.findIndex((item) => item.priority === priority);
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
    state.mediaSendDrainActive = true;
    try {
      while (state.mediaSendQueue.length > 0) {
        this.pruneMediaSendQueue(performance.now());
        const index = this.nextMediaSendIndex(lane);
        if (index < 0) break;
        const [item] = state.mediaSendQueue.splice(index, 1);
        if (!item) continue;
        const { header, payload, priority, createdAt } = item;
        if (priority === "video_delta" && state.dropVideoDeltasUntilKeyframe) {
          this.recordDrop(priority, "dependency");
          state.pendingObjects = Math.max(0, state.pendingObjects - 1);
          state.pendingBytes = Math.max(0, state.pendingBytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
          continue;
        }
        const maxAgeMs = this.congestionAction(state.congestionState).videoDeltaMaxAgeMs;
        if (
          priority === "video_delta" &&
          maxAgeMs !== undefined &&
          performance.now() - createdAt >= maxAgeMs
        ) {
          this.recordDrop(priority, "object_age");
          this.requireFreshVideoKeyframe(header.track, "media object expired before write");
          state.pendingObjects = Math.max(0, state.pendingObjects - 1);
          state.pendingBytes = Math.max(0, state.pendingBytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
          continue;
        }
        try {
          const publisher = state.publisher;
          if (!publisher) throw new Error("missing SDK publisher");
          const writeStartedAt = performance.now();
          const result = await publisher.send({ header, payload });
          const writeMs = performance.now() - writeStartedAt;
          const completedObjectAgeMs = performance.now() - createdAt;
          state.lastWriteMs = writeMs;
          state.lastObjectAgeMs = completedObjectAgeMs;
          state.maxObjectAgeMs = Math.max(state.maxObjectAgeMs, completedObjectAgeMs);
          this.recordWriteSample(writeMs);
          state.sentObjects += 1;
          state.sentBytes += result.wireBytes;
          if (priority === "video_keyframe") {
            state.dropVideoDeltasUntilKeyframe = false;
          }
        } catch (error) {
          this.options.log(`媒体 object 发送失败：${String(error)}`);
          this.recordDrop(priority, "writer_slow");
          if (priority === "video_delta" || priority === "video_keyframe") {
            this.requireFreshVideoKeyframe(header.track, "reliable media write failed");
          }
        } finally {
          state.pendingObjects -= 1;
          state.pendingBytes = Math.max(0, state.pendingBytes - payload.byteLength);
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
        }
      }
    } finally {
      this.activeLanes.delete(lane);
      state.mediaSendDrainActive = this.activeLanes.size > 0;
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
