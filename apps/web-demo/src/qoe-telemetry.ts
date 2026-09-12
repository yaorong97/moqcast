import {
  relayPressureForTrack,
  type PublisherTelemetryReport,
  type SignalingEvent,
} from "@moqcast/web-sdk";
import type { ClientLogLevel, ClientLogSource } from "./client-logs";
import { formatBytes } from "./display-format";
import type {
  ClientAppState,
} from "./client-state";
import type { CongestionState } from "./publisher-send-controller";
import { videoProfileIndex, VIDEO_PROFILES, type VideoProfile, type VideoProfileId } from "./video-profiles";

export type ClientTelemetryState = {
  keyframeRequestsSent: number;
  keyframeRequestsReceived: number;
  lastKeyframeRequestAt?: number;
  qoeReportsSent: number;
  qoeReportsReceived: number;
  qoeAdaptationRequestsReceived: number;
  telemetryReportsSent: number;
  lastQoeReportAt?: number;
  lastTelemetryReportAt?: number;
  lastReportedAudioJitterUnderflowFrames: number;
  lastReportedAudioJitterDroppedFrames: number;
  lastRemoteAdaptationAt?: number;
  remoteCongestionState?: CongestionState;
  remoteCongestionReason?: string;
  remoteCongestionSource?: string;
};

type QoeTelemetryState =
  Pick<ClientAppState, "session" | "codec" | "audio" | "transport" | "catalog" | "view" | "telemetry" | "adaptation" | "publisherSend">;

export function createQoeTelemetryState(): ClientTelemetryState {
  return {
    keyframeRequestsSent: 0,
    keyframeRequestsReceived: 0,
    qoeReportsSent: 0,
    qoeReportsReceived: 0,
    qoeAdaptationRequestsReceived: 0,
    telemetryReportsSent: 0,
    lastReportedAudioJitterUnderflowFrames: 0,
    lastReportedAudioJitterDroppedFrames: 0,
  };
}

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
    if (state.session.role !== "publisher" || state.session.clientState !== "publishing") {
      return;
    }
    if (!state.session.signaling?.isOpen) {
      return;
    }
    const now = performance.now();
    if (state.telemetry.lastTelemetryReportAt && now - state.telemetry.lastTelemetryReportAt < this.options.publisherTelemetryIntervalMs) {
      return;
    }
    state.telemetry.lastTelemetryReportAt = now;
    state.telemetry.telemetryReportsSent += 1;
    const relayPressure = this.relayPressureForSelectedTrack();
    const browser = state.transport.networkProbe?.browser;
    const report: PublisherTelemetryReport = {
      type: "publisher.telemetry.report",
      session_id: state.session.response?.session_id,
      publisher_id: state.session.response?.namespace.publisher_id,
      track: "camera/main/video",
      video_delta_transport_mode: state.adaptation.videoDeltaTransportMode,
      congestion_state: state.adaptation.congestionState,
      congestion_state_since_ms: Math.round(now - state.adaptation.congestionStateSince),
      congestion_transition_count: state.adaptation.congestionTransitionCount,
      congestion_candidate_state: state.adaptation.congestionCandidateState,
      congestion_candidate_age_ms: state.adaptation.congestionCandidateState
        ? Math.round(now - state.adaptation.congestionCandidateSince)
        : undefined,
      last_congestion_transition_from: state.adaptation.lastCongestionTransitionFrom,
      last_congestion_transition_to: state.adaptation.lastCongestionTransitionTo,
      last_congestion_transition_dwell_ms: state.adaptation.lastCongestionTransitionDwellMs
        ? Math.round(state.adaptation.lastCongestionTransitionDwellMs)
        : undefined,
      video_profile: state.adaptation.videoProfile,
      profile_age_ms: Math.round(now - state.adaptation.videoProfileSince),
      profile_transition_count: state.adaptation.videoProfileTransitionCount,
      last_profile_transition_from: state.adaptation.lastVideoProfileTransitionFrom,
      last_profile_transition_to: state.adaptation.lastVideoProfileTransitionTo,
      last_profile_transition_reason: state.adaptation.lastVideoProfileTransitionReason,
      last_profile_transition_dwell_ms: state.adaptation.lastVideoProfileTransitionDwellMs
        ? Math.round(state.adaptation.lastVideoProfileTransitionDwellMs)
        : undefined,
      healthy_recovery_score: state.adaptation.healthyRecoveryScore,
      healthy_recovery_age_ms: state.adaptation.healthyRecoverySince ? Math.round(now - state.adaptation.healthyRecoverySince) : undefined,
      profile_window_dropped_objects: state.publisherSend.droppedObjects - state.adaptation.lastVideoProfileChangeDrops,
      profile_window_playback_gaps: state.adaptation.videoDecodeGapCount - state.adaptation.lastVideoProfileChangePlaybackGaps,
      profile_window_remote_adaptations:
        state.telemetry.qoeAdaptationRequestsReceived - state.adaptation.lastVideoProfileChangeRemoteAdaptations,
      send_kbps: Number(state.view.derived.sendKbps.toFixed(1)),
      pending_objects: state.publisherSend.pendingObjects,
      pending_bytes: state.publisherSend.pendingBytes,
      max_pending_objects: state.publisherSend.maxPendingObjects,
      last_write_ms: state.publisherSend.lastWriteMs,
      write_p50_ms: Number(state.publisherSend.writeP50Ms.toFixed(1)),
      write_p95_ms: Number(state.publisherSend.writeP95Ms.toFixed(1)),
      max_write_ms: Number(state.publisherSend.maxWriteMs.toFixed(1)),
      last_object_age_ms: state.adaptation.lastObjectAgeMs,
      max_object_age_ms: Number(state.adaptation.maxObjectAgeMs.toFixed(1)),
      dropped_objects: state.publisherSend.droppedObjects,
      dropped_video_delta_objects: state.publisherSend.droppedVideoDeltaObjects,
      decoder_queue_drops: state.publisherSend.dropReasons.decoder_queue,
      keyframe_requests_sent: state.telemetry.keyframeRequestsSent,
      drop_reason_writer_missing: state.publisherSend.dropReasons.writer_missing,
      drop_reason_pending_limit: state.publisherSend.dropReasons.pending_limit,
      drop_reason_object_age: state.publisherSend.dropReasons.object_age,
      drop_reason_writer_slow: state.publisherSend.dropReasons.writer_slow,
      drop_reason_severe_congestion: state.publisherSend.dropReasons.severe_congestion,
      drop_reason_dependency: state.publisherSend.dropReasons.dependency,
      drop_reason_encoder_queue: state.publisherSend.dropReasons.encoder_queue,
      drop_reason_decoder_queue: state.publisherSend.dropReasons.decoder_queue,
      datagram_preferred_objects: state.transport.datagramPreferredObjects,
      datagram_fallback_objects: state.transport.datagramFallbackObjects,
      datagram_fallback_ratio:
        state.transport.datagramPreferredObjects + state.transport.datagramFallbackObjects > 0
          ? Number(
              (
                state.transport.datagramFallbackObjects /
                (state.transport.datagramPreferredObjects + state.transport.datagramFallbackObjects)
              ).toFixed(3),
            )
          : undefined,
      stream_sent_objects: state.transport.streamSentObjects,
      qoe_reports_sent: state.telemetry.qoeReportsSent,
      qoe_reports_received: state.telemetry.qoeReportsReceived,
      qoe_adaptation_requests_received: state.telemetry.qoeAdaptationRequestsReceived,
      first_frame_ms: state.codec.firstFrameMs,
      browser_rtt_ms: browser?.rttMs,
      browser_downlink_mbps: browser?.downlinkMbps,
      media_transport_rtt_ms: state.transport.stats?.rttMs,
      media_transport_smoothed_rtt_ms: state.transport.stats?.smoothedRttMs,
      media_transport_min_rtt_ms: state.transport.stats?.minRttMs,
      media_transport_estimated_send_rate_kbps: state.transport.stats?.estimatedSendRateKbps,
      media_transport_datagrams_sent: state.transport.stats?.datagramsSent,
      media_transport_datagrams_received: state.transport.stats?.datagramsReceived,
      media_transport_bytes_sent: state.transport.stats?.bytesSent,
      media_transport_bytes_received: state.transport.stats?.bytesReceived,
      media_transport_packets_lost: state.transport.stats?.packetsLost,
      media_transport_packets_sent_delta: state.transport.stats?.packetsSentDelta,
      media_transport_packets_lost_delta: state.transport.stats?.packetsLostDelta,
      media_transport_loss_per_mille:
        state.transport.stats?.packetsSentDelta && state.transport.stats.packetsLostDelta !== undefined
          ? Number(
              ((state.transport.stats.packetsLostDelta / state.transport.stats.packetsSentDelta) * 1000)
                .toFixed(1),
            )
          : undefined,
      media_transport_pto_count_delta: state.transport.stats?.ptoCountDelta,
      relay_track_dropped_delta: relayPressure.trackDroppedDelta,
      relay_track_slow_subscribers: relayPressure.trackSlowSubscribers,
      relay_subscriber_queued_objects: relayPressure.subscriberQueuedObjects,
      relay_subscriber_queued_bytes: relayPressure.subscriberQueuedBytes,
      relay_subscriber_slow_strikes: relayPressure.subscriberSlowStrikes,
      remote_congestion_state: state.telemetry.remoteCongestionState,
      remote_congestion_source: state.telemetry.remoteCongestionSource,
      remote_congestion_reason: state.telemetry.remoteCongestionReason,
    };
    this.options.sendSignalingEvent(report);
  }

  maybeSendQoeReport() {
    const state = this.options.state();
    if (state.session.role !== "subscriber" || state.session.clientState !== "subscribing") {
      return;
    }
    if (!state.session.signaling?.isOpen) {
      return;
    }
    const now = performance.now();
    if (state.telemetry.lastQoeReportAt && now - state.telemetry.lastQoeReportAt < this.options.qoeReportIntervalMs) {
      return;
    }
    this.options.updateDerivedMetrics();
    state.telemetry.lastQoeReportAt = now;
    state.telemetry.qoeReportsSent += 1;
    const track = this.selectedTrackEntry();
    const relayPressure = this.relayPressureForSelectedTrack();
    const audioQueueMs = state.audio.context
      ? Math.round((state.audio.jitterStats.queuedFrames / state.audio.context.sampleRate) * 1000)
      : 0;
    const audioUnderflowFrames = Math.max(
      0,
      state.audio.jitterStats.underflowFrames - state.telemetry.lastReportedAudioJitterUnderflowFrames,
    );
    const audioDroppedFrames = Math.max(
      0,
      state.audio.jitterStats.droppedFrames - state.telemetry.lastReportedAudioJitterDroppedFrames,
    );
    state.telemetry.lastReportedAudioJitterUnderflowFrames = state.audio.jitterStats.underflowFrames;
    state.telemetry.lastReportedAudioJitterDroppedFrames = state.audio.jitterStats.droppedFrames;
    this.options.sendSignalingEvent({
      type: "subscriber.qoe.report",
      session_id: state.session.response?.session_id,
      publisher_id: track?.namespace.publisher_id,
      track: state.catalog.selectedTrack,
      first_frame_ms: state.codec.firstFrameMs,
      receive_kbps: Number(state.view.derived.receiveKbps.toFixed(1)),
      decode_fps: Number(state.view.derived.decodeFps.toFixed(1)),
      paint_fps: Number(state.view.derived.paintFps.toFixed(1)),
      latency_ms: state.codec.lastLatencyMs,
      receive_latency_ms: state.codec.lastReceiveLatencyMs ?? state.codec.lastLatencyMs,
      receive_to_decode_ms: state.codec.lastReceiveToDecodeMs,
      decode_latency_ms: state.codec.lastDecodeLatencyMs,
      paint_latency_ms: state.codec.lastPaintLatencyMs,
      decode_to_paint_ms: state.codec.lastDecodeToPaintMs,
      audio_playout_queue_ms: audioQueueMs,
      audio_playout_latency_ms: state.audio.lastPlayoutLatencyMs,
      av_sync_skew_ms: state.audio.avSyncSkewMs === undefined ? undefined : Math.round(state.audio.avSyncSkewMs),
      av_sync_corrections: state.audio.avSyncCorrections,
      audio_jitter_underflow_frames: audioUnderflowFrames,
      audio_jitter_dropped_frames: audioDroppedFrames,
      video_decode_gap_count: state.adaptation.videoDecodeGapCount,
      video_decode_max_gap_ms: state.adaptation.videoDecodeMaxGapMs,
      decode_errors: state.codec.decodeErrors,
      waiting_for_keyframe: state.codec.waitingForKeyframe,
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
    if (state.session.role === "publisher" && state.session.clientState === "publishing") {
      state.telemetry.qoeReportsReceived += 1;
    }
    this.options.scheduleMetricsRender();
  }

  handleAdaptationRequest(event: Extract<SignalingEvent<CongestionState>, { type: "publisher.adaptation.request" }>) {
    const state = this.options.state();
    if (state.session.role !== "publisher" || state.session.clientState !== "publishing") {
      return;
    }
    if (event.publisher_id !== state.session.response?.namespace.publisher_id) {
      return;
    }
    if (event.track !== "camera/main/video") {
      return;
    }
    const now = performance.now();
    if (state.telemetry.lastRemoteAdaptationAt && now - state.telemetry.lastRemoteAdaptationAt < this.options.adaptationMinIntervalMs) {
      this.options.scheduleMetricsRender();
      return;
    }
    state.telemetry.lastRemoteAdaptationAt = now;
    state.telemetry.qoeAdaptationRequestsReceived += 1;
    this.applyRemoteCongestionSuggestion(event.target_state, event.reason, event.source);
    this.options.scheduleMetricsRender();
  }

  maybeLogCongestionSummary() {
    const state = this.options.state();
    if (state.session.clientState !== "publishing") {
      return;
    }
    const now = performance.now();
    if (state.adaptation.lastCongestionSummaryAt && now - state.adaptation.lastCongestionSummaryAt < 5_000) {
      return;
    }
    state.adaptation.lastCongestionSummaryAt = now;
    const summary =
      `cc summary mode=${state.adaptation.videoDeltaTransportMode}` +
      ` state=${state.adaptation.congestionState}` +
      ` profile=${state.adaptation.videoProfile}` +
      ` send=${state.view.derived.sendKbps.toFixed(0)}kbps` +
      ` pending=${state.publisherSend.pendingObjects}/${formatBytes(state.publisherSend.pendingBytes)}` +
      ` write_p95=${state.publisherSend.writeP95Ms.toFixed(1)}ms` +
      ` age=${(state.adaptation.lastObjectAgeMs ?? 0).toFixed(1)}ms` +
      ` drops=${state.publisherSend.droppedObjects}/${state.publisherSend.droppedVideoDeltaObjects}` +
      ` dgram=${state.transport.datagramPreferredObjects}` +
      ` fallback=${state.transport.datagramFallbackObjects}` +
      ` stream=${state.transport.streamSentObjects}`;
    this.options.log(summary, "debug", "cc");
  }

  private relayPressureForSelectedTrack() {
    const state = this.options.state();
    return relayPressureForTrack(
      state.catalog.relayStats,
      state.catalog.selectedTrack,
      this.selectedTrackEntry()?.namespace,
    );
  }

  private selectedTrackEntry() {
    const state = this.options.state();
    return state.catalog.videoTracks.find((track) => track.track === state.catalog.selectedTrack);
  }

  private applyRemoteCongestionSuggestion(targetState: CongestionState, reason: string, source = "subscriber_qoe") {
    const state = this.options.state();
    if (!state.codec.videoEncoder) {
      return;
    }
    state.telemetry.remoteCongestionState = targetState;
    state.telemetry.remoteCongestionReason = reason;
    state.telemetry.remoteCongestionSource = source;
    state.adaptation.congestionCandidateState = targetState;
    state.adaptation.congestionCandidateSince = performance.now();
    if (targetState === "severe") {
      this.options.shedSevereCongestion(`remote severe congestion: ${reason}`);
    }
    const currentIndex = videoProfileIndex(state.adaptation.videoProfile);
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
