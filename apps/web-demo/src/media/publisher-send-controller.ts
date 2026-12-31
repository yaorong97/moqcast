import type {
  EncodedObjectHeader,
  ObjectPriority,
  RelayStatsResponse,
  WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import type { VideoProfile, VideoProfileId } from "./video-profiles";
import { formatBytes } from "../ui/display-format";
import {
  congestionAction,
  congestionRank,
  pendingLimitForState,
  percentile,
  type CongestionRank,
  type CongestionState,
  type DropReason,
} from "./publisher-congestion-policy";
import { PublisherAdaptationController } from "./publisher/adaptation";
import { PublisherRateControl } from "./publisher/rate-control";
import type { PendingMediaSend } from "./publisher/state";
import type { PublisherSendControllerOptions } from "./publisher/types";

export { createPublisherSendState, createPublisherAdaptationState } from "./publisher/state";
export type {
  PendingMediaSend,
  ClientPublisherSendState,
  ClientAdaptationState,
} from "./publisher/state";
export type {
  PublisherSendControllerState,
  PublisherSendControllerOptions,
} from "./publisher/types";

export { congestionLabel } from "./publisher-congestion-policy";
export type {
  CongestionRank,
  CongestionState,
  DropReason,
  SenderControllerDecision,
  SenderControllerInput,
} from "./publisher-congestion-policy";

export class PublisherSendController {
  private readonly activeLanes = new Set<string>();
  private readonly videoWrites = new Map<number, number>();
  private queue: PendingMediaSend[] = [];
  private writeSamples: { at: number; ms: number; lane: "audio" | "video" }[] = [];
  private videoGeneration = 0;
  private activeVideoKeyframe = false;
  private readonly adaptation: PublisherAdaptationController;
  private readonly rateControl: PublisherRateControl;
  constructor(private readonly options: PublisherSendControllerOptions) {
    this.adaptation = new PublisherAdaptationController({
      ...options,
      noteProfileDownshift: () => this.rateControl.noteProfileDownshift(),
      shedSevereCongestion: (reason) => this.shedSevereCongestion(reason),
      requireFreshVideoKeyframe: (track, reason, restart) =>
        this.requireFreshVideoKeyframe(track, reason, restart),
      discardQueuedVideoDeltas: (reason, requireKeyframe) =>
        this.discardQueuedVideoDeltas(reason, requireKeyframe),
    });
    this.rateControl = new PublisherRateControl({
      ...options,
      updateCongestionState: () => this.updateCongestionState(),
    });
  }

  async waitForIdle() {
    while (this.activeLanes.size > 0) {
      await new Promise((resolve) => window.setTimeout(resolve, 10));
    }
  }

  clearQueue() {
    this.queue = [];
    this.writeSamples = [];
    const state = this.options.state();
    state.publisherSend.write.lastSlowVideoWriteAt = undefined;
    state.publisherSend.pending.objects = 0;
    state.publisherSend.pending.bytes = 0;
    this.rateControl.reset();
  }

  observeTransportStats(stats?: WebTransportStatsSnapshot) {
    this.rateControl.observeTransportStats(stats);
  }
  observeRelayStats(stats: RelayStatsResponse, now = performance.now()) {
    this.rateControl.observeRelayStats(stats, now);
  }
  updateCongestionState(videoWriteMs?: number) {
    this.adaptation.updateCongestionState(videoWriteMs);
  }
  promoteCongestionImmediately(target: CongestionState, reason: string) {
    this.adaptation.promoteCongestionImmediately(target, reason);
  }
  congestionRank(value: CongestionState): CongestionRank {
    return this.adaptation.congestionRank(value);
  }
  onKeyframeRequest(reason?: string) {
    this.adaptation.onKeyframeRequest(reason);
  }
  suggest(target: CongestionState) {
    return this.adaptation.suggest(target);
  }
  desiredProfileForCongestion(state: CongestionState): VideoProfileId {
    return this.adaptation.desiredProfileForCongestion(state);
  }
  applyVideoProfile(profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") {
    this.adaptation.applyVideoProfile(profile, reason);
  }

  recordDrop(priority: ObjectPriority, reason: DropReason) {
    const state = this.options.state();
    state.publisherSend.drops.objects += 1;
    state.publisherSend.drops.reasons[reason] += 1;
    if (priority === "video_delta") state.publisherSend.drops.videoDeltaObjects += 1;
    this.options.scheduleMetricsRender();
  }

  requireFreshVideoKeyframe(track: string, reason: string, restart = false) {
    const state = this.options.state();
    const alreadyRecovering = state.adaptation.video.dropDeltasUntilKeyframe;
    state.adaptation.video.dropDeltasUntilKeyframe = true;
    state.adaptation.video.forceNextKeyframe = true;
    if (!alreadyRecovering || restart) this.resetReliableTrackWriter(track, reason);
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
    state.publisherSend.pending.objects = Math.max(
      0,
      state.publisherSend.pending.objects - queued.length,
    );
    state.publisherSend.pending.bytes = Math.max(
      0,
      state.publisherSend.pending.bytes - droppedBytes,
    );
    state.adaptation.video.dropDeltasUntilKeyframe = true;
    state.adaptation.video.forceNextKeyframe = true;
    this.resetReliableTrackWriter("camera/main/video", reason);
    this.options.log(
      `Severe congestion. Dropped ${queued.length} queued objects (${formatBytes(droppedBytes)}). Forcing a keyframe.`,
    );
    this.options.scheduleMetricsRender();
  }

  // eslint-disable-next-line @typescript-eslint/require-await -- Callers expect a Promise; completion means queued, not transmitted.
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
        this.removeQueuedMediaAt(
          this.queue.findIndex((item) => item.priority === "audio"),
          "pending_limit",
          false,
        );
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
      // Do not cancel the recovery keyframe every time another one is encoded.
      if (this.activeVideoKeyframe) {
        this.recordDrop(priority, "dependency");
        return;
      }
      // Each reliable object owns its stream. Recovery can still cancel
      // obsolete in-flight objects before sending a fresh keyframe.
      const discardPreviousStream =
        state.adaptation.video.dropDeltasUntilKeyframe ||
        congestionRank(state.adaptation.congestion.current) >= 2 ||
        this.queue.some((item) => item.priority === "video_delta");
      state.adaptation.video.dropDeltasUntilKeyframe = true;
      if (discardPreviousStream) {
        this.resetReliableTrackWriter(header.track, "superseded by a recovery keyframe");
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
    state.adaptation.congestion.maxObjectAgeMs = Math.max(
      state.adaptation.congestion.maxObjectAgeMs,
      objectAgeMs,
    );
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
    state.publisherSend.pending.maxObjects = Math.max(
      state.publisherSend.pending.maxObjects,
      state.publisherSend.pending.objects,
    );
    this.updateCongestionState();
    void this.drainMediaSendQueue();
    this.options.scheduleMetricsRender();
  }

  discardQueuedVideoDeltas(reason: DropReason, requireKeyframe = true) {
    for (let index = this.queue.length - 1; index >= 0; index -= 1) {
      if (this.queue[index].priority === "video_delta") {
        this.removeQueuedMediaAt(index, reason, requireKeyframe);
      }
    }
  }

  private recordWriteSample(writeMs: number, lane: "audio" | "video") {
    const state = this.options.state();
    const now = performance.now();
    this.writeSamples.push({ at: now, ms: writeMs, lane });
    this.writeSamples = this.writeSamples.filter((sample) => now - sample.at <= 2000);
    const lanes = (["audio", "video"] as const).map((name) =>
      this.writeSamples
        .filter((sample) => sample.lane === name)
        .slice(-this.options.congestionPolicy().write_sample_window)
        .map((sample) => sample.ms),
    );
    // Frequent fast audio writes must not hide a blocked video writer. The
    // two-second window also lets old pressure age out during recovery.
    state.publisherSend.write.p50Ms = Math.max(...lanes.map((samples) => percentile(samples, 0.5)));
    state.publisherSend.write.p95Ms = Math.max(
      ...lanes.map((samples) => percentile(samples, 0.95)),
    );
    state.publisherSend.write.maxMs = Math.max(state.publisherSend.write.maxMs, writeMs);
    this.updateCongestionState(lane === "video" ? writeMs : undefined);
    if (writeMs >= this.options.congestionPolicy().severe_write_p95_ms) {
      this.promoteCongestionImmediately("severe", `write=${writeMs.toFixed(1)}ms`);
      this.pruneMediaSendQueue(performance.now());
    }
  }

  private shouldDropBeforeSend(priority: ObjectPriority, objectAgeMs: number) {
    this.updateCongestionState();
    return this.adaptation.senderDecision({
      priority,
      payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk",
      payloadBytes: 0,
      maxDatagramSize: Number.POSITIVE_INFINITY,
      objectAgeMs,
    }).dropReason;
  }

  private resetReliableTrackWriter(track: string, reason: string) {
    this.videoGeneration += 1;
    this.options.resetReliableTrackWriter(track, reason);
  }

  private removeQueuedMediaAt(index: number, reason: DropReason, requireKeyframe = true) {
    const state = this.options.state();
    const [removed] = this.queue.splice(index, 1);
    if (!removed) return false;
    state.publisherSend.pending.objects = Math.max(0, state.publisherSend.pending.objects - 1);
    state.publisherSend.pending.bytes = Math.max(
      0,
      state.publisherSend.pending.bytes - removed.payload.byteLength,
    );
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
    const maxAgeMs =
      congestionAction(this.options.congestionPolicy(), state.adaptation.congestion.current)
        .videoDeltaMaxAgeMs ?? this.options.congestionPolicy().normal_delta_max_age_ms;
    for (let index = this.queue.length - 1; index >= 0; index -= 1) {
      const item = this.queue[index];
      if (
        (item.priority === "video_delta" || item.priority === "audio") &&
        now - item.createdAt >= (item.priority === "audio" ? 120 : maxAgeMs)
      ) {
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
    const maxQueuedDeltas = Math.max(
      2,
      Math.min(
        4,
        pendingLimitForState(this.options.congestionPolicy(), state.adaptation.congestion.current) -
          1,
      ),
    );
    while (this.queue.filter((item) => item.priority === "video_delta").length >= maxQueuedDeltas) {
      const deltaIndex = this.queue.findIndex((item) => item.priority === "video_delta");
      if (deltaIndex < 0 || !this.removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
    }
  }

  private nextMediaSendIndex(lane: "audio" | "video") {
    for (const priority of lane === "audio"
      ? ["audio"]
      : ["video_keyframe", "metadata", "video_delta"]) {
      const index = this.queue.findIndex((item) => item.priority === priority);
      if (index >= 0) return index;
    }
    return -1;
  }

  private drainMediaSendQueue() {
    void this.drainLane("audio");
    void this.drainLane("video", 0);
    void this.drainLane("video", 1);
  }

  private async drainLane(lane: "audio" | "video", slot = 0) {
    const state = this.options.state();
    const worker = `${lane}:${slot}`;
    if (this.activeLanes.has(worker)) return;
    this.activeLanes.add(worker);
    let progressed = false;
    try {
      while (this.queue.length > 0) {
        this.pruneMediaSendQueue(performance.now());
        const index = this.nextMediaSendIndex(lane);
        if (index < 0) break;
        // Pipeline at most two reliable video objects so FIN/ACK latency
        // doesn't serialize every frame. A keyframe remains a strict barrier.
        if (
          lane === "video" &&
          (this.activeVideoKeyframe ||
            (this.queue[index].priority === "video_keyframe" && this.videoWrites.size > 0))
        )
          break;
        const [item] = this.queue.splice(index, 1);
        if (!item) continue;
        progressed = true;
        const { header, payload, priority, createdAt } = item;
        if (priority === "video_delta" && state.adaptation.video.dropDeltasUntilKeyframe) {
          this.recordDrop(priority, "dependency");
          state.publisherSend.pending.objects = Math.max(
            0,
            state.publisherSend.pending.objects - 1,
          );
          state.publisherSend.pending.bytes = Math.max(
            0,
            state.publisherSend.pending.bytes - payload.byteLength,
          );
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
          state.publisherSend.pending.objects = Math.max(
            0,
            state.publisherSend.pending.objects - 1,
          );
          state.publisherSend.pending.bytes = Math.max(
            0,
            state.publisherSend.pending.bytes - payload.byteLength,
          );
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
          continue;
        }
        const generation = this.videoGeneration;
        let stallTimer: ReturnType<typeof setTimeout> | undefined;
        if (priority === "video_keyframe") this.activeVideoKeyframe = true;
        const writeStartedAt = performance.now();
        try {
          if (lane === "video") {
            this.videoWrites.set(slot, writeStartedAt);
            // A video-only stream may have no other callbacks while the writer blocks.
            if (state.adaptation.rateControl.mode === "enforced") {
              stallTimer = setTimeout(() => {
                if (generation === this.videoGeneration) this.updateCongestionState();
              }, this.options.congestionPolicy().severe_write_p95_ms + 1);
            }
            state.publisherSend.write.videoStartedAt = Math.min(...this.videoWrites.values());
          }
          const result = await this.options.sendMediaObject({ header, payload });
          const writeMs = performance.now() - writeStartedAt;
          const completedObjectAgeMs = performance.now() - createdAt;
          state.publisherSend.write.lastMs = writeMs;
          state.adaptation.congestion.lastObjectAgeMs = completedObjectAgeMs;
          state.adaptation.congestion.maxObjectAgeMs = Math.max(
            state.adaptation.congestion.maxObjectAgeMs,
            completedObjectAgeMs,
          );
          this.recordWriteSample(writeMs, lane);
          state.publisherSend.sent.objects += 1;
          state.publisherSend.sent.bytes += result.wireBytes;
          if (priority === "video_keyframe" && generation === this.videoGeneration) {
            state.adaptation.video.dropDeltasUntilKeyframe = false;
          }
        } catch (error) {
          this.options.log(`Could not send media object: ${String(error)}`);
          this.recordDrop(priority, "writer_slow");
          if (
            generation === this.videoGeneration &&
            (priority === "video_delta" || priority === "video_keyframe")
          ) {
            // The SDK timeout may reject before the outstanding-write timer fires.
            // Ignore sends that an earlier profile change deliberately cancelled.
            this.updateCongestionState(performance.now() - writeStartedAt);
            this.requireFreshVideoKeyframe(header.track, "reliable media write failed");
          }
        } finally {
          clearTimeout(stallTimer);
          if (lane === "video") {
            this.videoWrites.delete(slot);
            state.publisherSend.write.videoStartedAt =
              this.videoWrites.size > 0 ? Math.min(...this.videoWrites.values()) : undefined;
          }
          if (priority === "video_keyframe") this.activeVideoKeyframe = false;
          state.publisherSend.pending.objects = Math.max(
            0,
            state.publisherSend.pending.objects - 1,
          );
          state.publisherSend.pending.bytes = Math.max(
            0,
            state.publisherSend.pending.bytes - payload.byteLength,
          );
          this.updateCongestionState();
          this.options.scheduleMetricsRender();
        }
      }
    } finally {
      this.activeLanes.delete(worker);
      if (progressed && this.queue.length > 0) this.drainMediaSendQueue();
    }
  }
}
