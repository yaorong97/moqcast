import {
  relayPressureForTrack,
  type BrowserConnectionInfo,
  type PublisherTelemetryReport,
  type RelayStatsResponse,
  type SessionResponse,
  type SignalingEvent,
  type TrackCatalogEntry,
  type WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import type { ClientLogLevel, ClientLogSource } from "./client-logs";
import { formatBytes } from "./display-format";
import type { ClientState } from "./client-state";
import type { DerivedMetrics } from "./metrics";
import type { CongestionState, DropReason } from "./publisher-send-controller";
import { videoProfileIndex, VIDEO_PROFILES, type VideoDeltaTransportMode, type VideoProfile, type VideoProfileId } from "./video-profiles";

type QoeTelemetryState = {
  clientState: ClientState;
  sessionRole?: "publisher" | "subscriber";
  session?: SessionResponse;
  signaling?: { isOpen: boolean };
  videoEncoder?: VideoEncoder;
  audioContext?: { sampleRate: number };
  audioJitterStats: {
    queuedFrames: number;
    underflowFrames: number;
    droppedFrames: number;
  };
  mediaTransportStats?: WebTransportStatsSnapshot;
  networkProbe?: { browser?: BrowserConnectionInfo };
  availableTracks: TrackCatalogEntry[];
  selectedTrack: string;
  relayStats?: RelayStatsResponse;
  derived: DerivedMetrics;
  firstFrameMs?: number;
  lastLatencyMs?: number;
  lastReceiveLatencyMs?: number;
  lastReceiveToDecodeMs?: number;
  lastDecodeLatencyMs?: number;
  lastPaintLatencyMs?: number;
  lastDecodeToPaintMs?: number;
  lastAudioPlayoutLatencyMs?: number;
  avSyncSkewMs?: number;
  avSyncCorrections: number;
  videoDecodeGapCount: number;
  videoDecodeMaxGapMs: number;
  decodeErrors: number;
  waitingForKeyframe: boolean;
  lastQoeReportAt?: number;
  qoeReportsSent: number;
  qoeReportsReceived: number;
  qoeAdaptationRequestsReceived: number;
  lastReportedAudioJitterUnderflowFrames: number;
  lastReportedAudioJitterDroppedFrames: number;
  lastTelemetryReportAt?: number;
  telemetryReportsSent: number;
  videoDeltaTransportMode: VideoDeltaTransportMode;
  congestionState: CongestionState;
  congestionStateSince: number;
  congestionTransitionCount: number;
  congestionCandidateState?: CongestionState;
  congestionCandidateSince: number;
  lastCongestionTransitionFrom?: CongestionState;
  lastCongestionTransitionTo?: CongestionState;
  lastCongestionTransitionDwellMs?: number;
  videoProfile: VideoProfileId;
  videoProfileSince: number;
  videoProfileTransitionCount: number;
  lastVideoProfileTransitionFrom?: VideoProfileId;
  lastVideoProfileTransitionTo?: VideoProfileId;
  lastVideoProfileTransitionReason?: "downgrade" | "upgrade" | "initial";
  lastVideoProfileTransitionDwellMs?: number;
  healthyRecoveryScore: number;
  healthyRecoverySince?: number;
  droppedObjects: number;
  droppedVideoDeltaObjects: number;
  dropReasons: Record<DropReason, number>;
  keyframeRequestsSent: number;
  datagramPreferredObjects: number;
  datagramFallbackObjects: number;
  streamSentObjects: number;
  pendingObjects: number;
  pendingBytes: number;
  maxPendingObjects: number;
  lastWriteMs?: number;
  writeP50Ms: number;
  writeP95Ms: number;
  maxWriteMs: number;
  lastObjectAgeMs?: number;
  maxObjectAgeMs: number;
  lastVideoProfileChangeDrops: number;
  lastVideoProfileChangePlaybackGaps: number;
  lastVideoProfileChangeRemoteAdaptations: number;
  lastRemoteAdaptationAt?: number;
  remoteCongestionState?: CongestionState;
  remoteCongestionReason?: string;
  remoteCongestionSource?: string;
  lastCongestionSummaryAt?: number;
};

type QoeTelemetryOptions = {
  state: () => QoeTelemetryState;
  sendSignalingEvent: (event: unknown) => boolean;
  updateDerivedMetrics: () => void;
  scheduleMetricsRender: () => void;
  desiredProfileForCongestion: (state: CongestionState) => VideoProfileId;
  applyVideoProfile: (profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") => void;
  shedSevereCongestion: (reason: string) => void;
  congestionLabel: (state: CongestionState) => string;
  log: (message: string, level?: ClientLogLevel, source?: ClientLogSource) => void;
  qoeReportIntervalMs: number;
  adaptationMinIntervalMs: number;
  publisherTelemetryIntervalMs: number;
};

export class QoeTelemetryController {
  constructor(private readonly options: QoeTelemetryOptions) {}

  maybeSendPublisherTelemetry() {
    const state = this.options.state();
    if (state.sessionRole !== "publisher" || state.clientState !== "publishing") {
      return;
    }
    if (!state.signaling?.isOpen) {
      return;
    }
    const now = performance.now();
    if (state.lastTelemetryReportAt && now - state.lastTelemetryReportAt < this.options.publisherTelemetryIntervalMs) {
      return;
    }
    state.lastTelemetryReportAt = now;
    state.telemetryReportsSent += 1;
    const relayPressure = this.relayPressureForSelectedTrack();
    const browser = state.networkProbe?.browser;
    const report: PublisherTelemetryReport = {
      type: "publisher.telemetry.report",
      session_id: state.session?.session_id,
      publisher_id: state.session?.namespace.publisher_id,
      track: "camera/main/video",
      video_delta_transport_mode: state.videoDeltaTransportMode,
      congestion_state: state.congestionState,
      congestion_state_since_ms: Math.round(now - state.congestionStateSince),
      congestion_transition_count: state.congestionTransitionCount,
      congestion_candidate_state: state.congestionCandidateState,
      congestion_candidate_age_ms: state.congestionCandidateState
        ? Math.round(now - state.congestionCandidateSince)
        : undefined,
      last_congestion_transition_from: state.lastCongestionTransitionFrom,
      last_congestion_transition_to: state.lastCongestionTransitionTo,
      last_congestion_transition_dwell_ms: state.lastCongestionTransitionDwellMs
        ? Math.round(state.lastCongestionTransitionDwellMs)
        : undefined,
      video_profile: state.videoProfile,
      profile_age_ms: Math.round(now - state.videoProfileSince),
      profile_transition_count: state.videoProfileTransitionCount,
      last_profile_transition_from: state.lastVideoProfileTransitionFrom,
      last_profile_transition_to: state.lastVideoProfileTransitionTo,
      last_profile_transition_reason: state.lastVideoProfileTransitionReason,
      last_profile_transition_dwell_ms: state.lastVideoProfileTransitionDwellMs
        ? Math.round(state.lastVideoProfileTransitionDwellMs)
        : undefined,
      healthy_recovery_score: state.healthyRecoveryScore,
      healthy_recovery_age_ms: state.healthyRecoverySince ? Math.round(now - state.healthyRecoverySince) : undefined,
      profile_window_dropped_objects: state.droppedObjects - state.lastVideoProfileChangeDrops,
      profile_window_playback_gaps: state.videoDecodeGapCount - state.lastVideoProfileChangePlaybackGaps,
      profile_window_remote_adaptations:
        state.qoeAdaptationRequestsReceived - state.lastVideoProfileChangeRemoteAdaptations,
      send_kbps: Number(state.derived.sendKbps.toFixed(1)),
      pending_objects: state.pendingObjects,
      pending_bytes: state.pendingBytes,
      max_pending_objects: state.maxPendingObjects,
      last_write_ms: state.lastWriteMs,
      write_p50_ms: Number(state.writeP50Ms.toFixed(1)),
      write_p95_ms: Number(state.writeP95Ms.toFixed(1)),
      max_write_ms: Number(state.maxWriteMs.toFixed(1)),
      last_object_age_ms: state.lastObjectAgeMs,
      max_object_age_ms: Number(state.maxObjectAgeMs.toFixed(1)),
      dropped_objects: state.droppedObjects,
      dropped_video_delta_objects: state.droppedVideoDeltaObjects,
      decoder_queue_drops: state.dropReasons.decoder_queue,
      keyframe_requests_sent: state.keyframeRequestsSent,
      drop_reason_writer_missing: state.dropReasons.writer_missing,
      drop_reason_pending_limit: state.dropReasons.pending_limit,
      drop_reason_object_age: state.dropReasons.object_age,
      drop_reason_writer_slow: state.dropReasons.writer_slow,
      drop_reason_severe_congestion: state.dropReasons.severe_congestion,
      drop_reason_dependency: state.dropReasons.dependency,
      drop_reason_encoder_queue: state.dropReasons.encoder_queue,
      drop_reason_decoder_queue: state.dropReasons.decoder_queue,
      datagram_preferred_objects: state.datagramPreferredObjects,
      datagram_fallback_objects: state.datagramFallbackObjects,
      datagram_fallback_ratio:
        state.datagramPreferredObjects + state.datagramFallbackObjects > 0
          ? Number(
              (
                state.datagramFallbackObjects /
                (state.datagramPreferredObjects + state.datagramFallbackObjects)
              ).toFixed(3),
            )
          : undefined,
      stream_sent_objects: state.streamSentObjects,
      qoe_reports_sent: state.qoeReportsSent,
      qoe_reports_received: state.qoeReportsReceived,
      qoe_adaptation_requests_received: state.qoeAdaptationRequestsReceived,
      first_frame_ms: state.firstFrameMs,
      browser_rtt_ms: browser?.rttMs,
      browser_downlink_mbps: browser?.downlinkMbps,
      media_transport_rtt_ms: state.mediaTransportStats?.rttMs,
      media_transport_smoothed_rtt_ms: state.mediaTransportStats?.smoothedRttMs,
      media_transport_min_rtt_ms: state.mediaTransportStats?.minRttMs,
      media_transport_estimated_send_rate_kbps: state.mediaTransportStats?.estimatedSendRateKbps,
      media_transport_datagrams_sent: state.mediaTransportStats?.datagramsSent,
      media_transport_datagrams_received: state.mediaTransportStats?.datagramsReceived,
      media_transport_bytes_sent: state.mediaTransportStats?.bytesSent,
      media_transport_bytes_received: state.mediaTransportStats?.bytesReceived,
      media_transport_packets_lost: state.mediaTransportStats?.packetsLost,
      media_transport_packets_sent_delta: state.mediaTransportStats?.packetsSentDelta,
      media_transport_packets_lost_delta: state.mediaTransportStats?.packetsLostDelta,
      media_transport_loss_per_mille:
        state.mediaTransportStats?.packetsSentDelta && state.mediaTransportStats.packetsLostDelta !== undefined
          ? Number(
              ((state.mediaTransportStats.packetsLostDelta / state.mediaTransportStats.packetsSentDelta) * 1000)
                .toFixed(1),
            )
          : undefined,
      media_transport_pto_count_delta: state.mediaTransportStats?.ptoCountDelta,
      relay_track_dropped_delta: relayPressure.trackDroppedDelta,
      relay_track_slow_subscribers: relayPressure.trackSlowSubscribers,
      relay_subscriber_queued_objects: relayPressure.subscriberQueuedObjects,
      relay_subscriber_queued_bytes: relayPressure.subscriberQueuedBytes,
      relay_subscriber_slow_strikes: relayPressure.subscriberSlowStrikes,
      remote_congestion_state: state.remoteCongestionState,
      remote_congestion_source: state.remoteCongestionSource,
      remote_congestion_reason: state.remoteCongestionReason,
    };
    this.options.sendSignalingEvent(report);
  }

  maybeSendQoeReport() {
    const state = this.options.state();
    if (state.sessionRole !== "subscriber" || state.clientState !== "subscribing") {
      return;
    }
    if (!state.signaling?.isOpen) {
      return;
    }
    const now = performance.now();
    if (state.lastQoeReportAt && now - state.lastQoeReportAt < this.options.qoeReportIntervalMs) {
      return;
    }
    this.options.updateDerivedMetrics();
    state.lastQoeReportAt = now;
    state.qoeReportsSent += 1;
    const track = this.selectedTrackEntry();
    const relayPressure = this.relayPressureForSelectedTrack();
    const audioQueueMs = state.audioContext
      ? Math.round((state.audioJitterStats.queuedFrames / state.audioContext.sampleRate) * 1000)
      : 0;
    const audioUnderflowFrames = Math.max(
      0,
      state.audioJitterStats.underflowFrames - state.lastReportedAudioJitterUnderflowFrames,
    );
    const audioDroppedFrames = Math.max(
      0,
      state.audioJitterStats.droppedFrames - state.lastReportedAudioJitterDroppedFrames,
    );
    state.lastReportedAudioJitterUnderflowFrames = state.audioJitterStats.underflowFrames;
    state.lastReportedAudioJitterDroppedFrames = state.audioJitterStats.droppedFrames;
    this.options.sendSignalingEvent({
      type: "subscriber.qoe.report",
      session_id: state.session?.session_id,
      publisher_id: track?.namespace.publisher_id,
      track: state.selectedTrack,
      first_frame_ms: state.firstFrameMs,
      receive_kbps: Number(state.derived.receiveKbps.toFixed(1)),
      decode_fps: Number(state.derived.decodeFps.toFixed(1)),
      paint_fps: Number(state.derived.paintFps.toFixed(1)),
      latency_ms: state.lastLatencyMs,
      receive_latency_ms: state.lastReceiveLatencyMs ?? state.lastLatencyMs,
      receive_to_decode_ms: state.lastReceiveToDecodeMs,
      decode_latency_ms: state.lastDecodeLatencyMs,
      paint_latency_ms: state.lastPaintLatencyMs,
      decode_to_paint_ms: state.lastDecodeToPaintMs,
      audio_playout_queue_ms: audioQueueMs,
      audio_playout_latency_ms: state.lastAudioPlayoutLatencyMs,
      av_sync_skew_ms: state.avSyncSkewMs === undefined ? undefined : Math.round(state.avSyncSkewMs),
      av_sync_corrections: state.avSyncCorrections,
      audio_jitter_underflow_frames: audioUnderflowFrames,
      audio_jitter_dropped_frames: audioDroppedFrames,
      video_decode_gap_count: state.videoDecodeGapCount,
      video_decode_max_gap_ms: state.videoDecodeMaxGapMs,
      decode_errors: state.decodeErrors,
      waiting_for_keyframe: state.waitingForKeyframe,
      relay_track_dropped_delta: relayPressure.trackDroppedDelta,
      relay_track_slow_subscribers: relayPressure.trackSlowSubscribers,
      relay_subscriber_queued_objects: relayPressure.subscriberQueuedObjects,
      relay_subscriber_queued_bytes: relayPressure.subscriberQueuedBytes,
      relay_subscriber_slow_strikes: relayPressure.subscriberSlowStrikes,
    });
    this.options.scheduleMetricsRender();
  }

  handleQoeReport(_event: Extract<SignalingEvent<CongestionState>, { type: "subscriber.qoe.report" }>) {
    const state = this.options.state();
    if (state.sessionRole === "publisher" && state.clientState === "publishing") {
      state.qoeReportsReceived += 1;
    }
    this.options.scheduleMetricsRender();
  }

  handleAdaptationRequest(event: Extract<SignalingEvent<CongestionState>, { type: "publisher.adaptation.request" }>) {
    const state = this.options.state();
    if (state.sessionRole !== "publisher" || state.clientState !== "publishing") {
      return;
    }
    if (event.publisher_id !== state.session?.namespace.publisher_id) {
      return;
    }
    if (event.track !== "camera/main/video") {
      return;
    }
    const now = performance.now();
    if (state.lastRemoteAdaptationAt && now - state.lastRemoteAdaptationAt < this.options.adaptationMinIntervalMs) {
      this.options.scheduleMetricsRender();
      return;
    }
    state.lastRemoteAdaptationAt = now;
    state.qoeAdaptationRequestsReceived += 1;
    this.applyRemoteCongestionSuggestion(event.target_state, event.reason, event.source);
    this.options.scheduleMetricsRender();
  }

  maybeLogCongestionSummary() {
    const state = this.options.state();
    if (state.clientState !== "publishing") {
      return;
    }
    const now = performance.now();
    if (state.lastCongestionSummaryAt && now - state.lastCongestionSummaryAt < 5_000) {
      return;
    }
    state.lastCongestionSummaryAt = now;
    const summary =
      `cc summary mode=${state.videoDeltaTransportMode}` +
      ` state=${state.congestionState}` +
      ` profile=${state.videoProfile}` +
      ` send=${state.derived.sendKbps.toFixed(0)}kbps` +
      ` pending=${state.pendingObjects}/${formatBytes(state.pendingBytes)}` +
      ` write_p95=${state.writeP95Ms.toFixed(1)}ms` +
      ` age=${(state.lastObjectAgeMs ?? 0).toFixed(1)}ms` +
      ` drops=${state.droppedObjects}/${state.droppedVideoDeltaObjects}` +
      ` dgram=${state.datagramPreferredObjects}` +
      ` fallback=${state.datagramFallbackObjects}` +
      ` stream=${state.streamSentObjects}`;
    this.options.log(summary, "debug", "cc");
  }

  private relayPressureForSelectedTrack() {
    const state = this.options.state();
    return relayPressureForTrack(
      state.relayStats,
      state.selectedTrack,
      this.selectedTrackEntry()?.namespace,
    );
  }

  private selectedTrackEntry() {
    const state = this.options.state();
    return state.availableTracks.find((track) => track.track === state.selectedTrack);
  }

  private applyRemoteCongestionSuggestion(targetState: CongestionState, reason: string, source = "subscriber_qoe") {
    const state = this.options.state();
    if (!state.videoEncoder) {
      return;
    }
    state.remoteCongestionState = targetState;
    state.remoteCongestionReason = reason;
    state.remoteCongestionSource = source;
    state.congestionCandidateState = targetState;
    state.congestionCandidateSince = performance.now();
    if (targetState === "severe") {
      this.options.shedSevereCongestion(`remote severe congestion: ${reason}`);
    }
    const currentIndex = videoProfileIndex(state.videoProfile);
    const desiredIndex = videoProfileIndex(this.options.desiredProfileForCongestion(targetState));
    if (currentIndex < 0 || desiredIndex <= currentIndex) {
      return;
    }
    const nextProfile = VIDEO_PROFILES[currentIndex + 1];
    if (!nextProfile) {
      return;
    }
    this.options.applyVideoProfile(nextProfile, "downgrade");
    this.options.log(`根据服务端建议降级：${this.options.congestionLabel(targetState)} source=${source} reason=${reason}。`);
  }
}
