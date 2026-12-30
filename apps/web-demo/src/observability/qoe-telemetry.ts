import {
  relayPressureForTrack,
  type PublisherTelemetryReport,
  type SignalingEvent,
} from "@moqcast/web-sdk";
import type { ClientLogLevel, ClientLogSource } from "../ui/client-logs";
import { formatBytes } from "../ui/display-format";
import type { ClientAppState } from "../app/client-state";
import type { CongestionState } from "../media/publisher-send-controller";
import {
  videoProfileIndex,
  videoProfileIsAllowed,
  VIDEO_PROFILES,
  type VideoProfile,
  type VideoProfileId,
} from "../media/video-profiles";

export type ClientTelemetryState = {
  keyframe: {
    sent: number;
    received: number;
    lastRequestAt?: number;
  };
  qoe: {
    reportsSent: number;
    adaptationRequestsReceived: number;
    lastReportAt?: number;
  };
  publisher: {
    reportsSent: number;
    lastReportAt?: number;
  };
  audioJitter: {
    lastReportedUnderflowFrames: number;
    lastReportedDroppedFrames: number;
  };
  remote: {
    lastAdaptationAt?: number;
    congestionState?: CongestionState;
    congestionReason?: string;
    congestionSource?: string;
  };
};

type QoeTelemetryState = Pick<
  ClientAppState,
  | "session"
  | "codec"
  | "audio"
  | "transport"
  | "catalog"
  | "relayStats"
  | "view"
  | "telemetry"
  | "adaptation"
  | "publisherSend"
>;

export function createQoeTelemetryState(): ClientTelemetryState {
  return {
    keyframe: {
      sent: 0,
      received: 0,
    },
    qoe: {
      reportsSent: 0,
      adaptationRequestsReceived: 0,
    },
    publisher: {
      reportsSent: 0,
    },
    audioJitter: {
      lastReportedUnderflowFrames: 0,
      lastReportedDroppedFrames: 0,
    },
    remote: {},
  };
}

type QoeTelemetryOptions = {
  state: () => QoeTelemetryState;
  sendSignalingEvent: (event: unknown) => boolean;
  isSignalingOpen: () => boolean;
  updateDerivedMetrics: () => void;
  scheduleMetricsRender: () => void;
  desiredProfileForCongestion: (state: CongestionState) => VideoProfileId;
  applyVideoProfile: (profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") => void;
  shedSevereCongestion: (reason: string) => void;
  hasVideoEncoder: () => boolean;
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
    if (!this.options.isSignalingOpen()) {
      return;
    }
    const now = performance.now();
    if (
      state.telemetry.publisher.lastReportAt &&
      now - state.telemetry.publisher.lastReportAt < this.options.publisherTelemetryIntervalMs
    ) {
      return;
    }
    state.telemetry.publisher.lastReportAt = now;
    state.telemetry.publisher.reportsSent += 1;
    const relayPressure = this.relayPressureForSelectedTrack();
    const browser = state.transport.media.networkProbe?.browser;
    const report: PublisherTelemetryReport = {
      type: "publisher.telemetry.report",
      session_id: state.session.response?.session_id,
      publisher_id: state.session.response?.namespace.publisher_id,
      track: "camera/main/video",
      video_delta_transport_mode: state.adaptation.video.deltaTransportMode,
      congestion_state: state.adaptation.congestion.current,
      congestion_state_since_ms: Math.round(now - state.adaptation.congestion.since),
      congestion_transition_count: state.adaptation.congestion.transitionCount,
      congestion_candidate_state: state.adaptation.congestion.candidateState,
      congestion_candidate_age_ms: state.adaptation.congestion.candidateState
        ? Math.round(now - state.adaptation.congestion.candidateSince)
        : undefined,
      last_congestion_transition_from: state.adaptation.congestion.lastTransitionFrom,
      last_congestion_transition_to: state.adaptation.congestion.lastTransitionTo,
      last_congestion_transition_dwell_ms: state.adaptation.congestion.lastTransitionDwellMs
        ? Math.round(state.adaptation.congestion.lastTransitionDwellMs)
        : undefined,
      video_profile: state.adaptation.profile.current,
      profile_age_ms: Math.round(now - state.adaptation.profile.since),
      profile_transition_count: state.adaptation.profile.transitionCount,
      last_profile_transition_from: state.adaptation.profile.lastTransitionFrom,
      last_profile_transition_to: state.adaptation.profile.lastTransitionTo,
      last_profile_transition_reason: state.adaptation.profile.lastTransitionReason,
      last_profile_transition_dwell_ms: state.adaptation.profile.lastTransitionDwellMs
        ? Math.round(state.adaptation.profile.lastTransitionDwellMs)
        : undefined,
      healthy_recovery_score: state.adaptation.recovery.healthyScore,
      healthy_recovery_age_ms: state.adaptation.recovery.healthySince
        ? Math.round(now - state.adaptation.recovery.healthySince)
        : undefined,
      profile_window_dropped_objects:
        state.publisherSend.drops.objects - state.adaptation.profile.lastChangeDrops,
      profile_window_playback_gaps:
        state.adaptation.video.decodeGapCount - state.adaptation.profile.lastChangePlaybackGaps,
      profile_window_remote_adaptations:
        state.telemetry.qoe.adaptationRequestsReceived -
        state.adaptation.profile.lastChangeRemoteAdaptations,
      send_kbps: Number(state.view.derived.sendKbps.toFixed(1)),
      pending_objects: state.publisherSend.pending.objects,
      pending_bytes: state.publisherSend.pending.bytes,
      max_pending_objects: state.publisherSend.pending.maxObjects,
      last_write_ms: state.publisherSend.write.lastMs,
      write_p50_ms: Number(state.publisherSend.write.p50Ms.toFixed(1)),
      write_p95_ms: Number(state.publisherSend.write.p95Ms.toFixed(1)),
      max_write_ms: Number(state.publisherSend.write.maxMs.toFixed(1)),
      last_object_age_ms: state.adaptation.congestion.lastObjectAgeMs,
      max_object_age_ms: Number(state.adaptation.congestion.maxObjectAgeMs.toFixed(1)),
      dropped_objects: state.publisherSend.drops.objects,
      dropped_video_delta_objects: state.publisherSend.drops.videoDeltaObjects,
      decoder_queue_drops: state.publisherSend.drops.reasons.decoder_queue,
      keyframe_requests_sent: state.telemetry.keyframe.sent,
      drop_reason_writer_missing: state.publisherSend.drops.reasons.writer_missing,
      drop_reason_pending_limit: state.publisherSend.drops.reasons.pending_limit,
      drop_reason_object_age: state.publisherSend.drops.reasons.object_age,
      drop_reason_writer_slow: state.publisherSend.drops.reasons.writer_slow,
      drop_reason_severe_congestion: state.publisherSend.drops.reasons.severe_congestion,
      drop_reason_dependency: state.publisherSend.drops.reasons.dependency,
      drop_reason_encoder_queue: state.publisherSend.drops.reasons.encoder_queue,
      drop_reason_decoder_queue: state.publisherSend.drops.reasons.decoder_queue,
      datagram_preferred_objects: state.transport.sendPath.datagramPreferredObjects,
      datagram_fallback_objects: state.transport.sendPath.datagramFallbackObjects,
      datagram_fallback_ratio:
        state.transport.sendPath.datagramPreferredObjects +
          state.transport.sendPath.datagramFallbackObjects >
        0
          ? Number(
              (
                state.transport.sendPath.datagramFallbackObjects /
                (state.transport.sendPath.datagramPreferredObjects +
                  state.transport.sendPath.datagramFallbackObjects)
              ).toFixed(3),
            )
          : undefined,
      stream_sent_objects: state.transport.sendPath.streamSentObjects,
      qoe_reports_sent: state.telemetry.qoe.reportsSent,
      qoe_reports_received: 0,
      qoe_adaptation_requests_received: state.telemetry.qoe.adaptationRequestsReceived,
      first_frame_ms: state.codec.video.firstFrameMs,
      browser_rtt_ms: browser?.rttMs,
      browser_downlink_mbps: browser?.downlinkMbps,
      media_transport_rtt_ms: state.transport.media.stats?.rttMs,
      media_transport_smoothed_rtt_ms: state.transport.media.stats?.smoothedRttMs,
      media_transport_min_rtt_ms: state.transport.media.stats?.minRttMs,
      media_transport_estimated_send_rate_kbps: state.transport.media.stats?.estimatedSendRateKbps,
      media_transport_datagrams_sent: state.transport.media.stats?.datagramsSent,
      media_transport_datagrams_received: state.transport.media.stats?.datagramsReceived,
      media_transport_bytes_sent: state.transport.media.stats?.bytesSent,
      media_transport_bytes_received: state.transport.media.stats?.bytesReceived,
      media_transport_packets_lost: state.transport.media.stats?.packetsLost,
      media_transport_packets_sent_delta: state.transport.media.stats?.packetsSentDelta,
      media_transport_packets_lost_delta: state.transport.media.stats?.packetsLostDelta,
      media_transport_loss_per_mille:
        state.transport.media.stats?.packetsSentDelta &&
        state.transport.media.stats.packetsLostDelta !== undefined
          ? Number(
              (
                (state.transport.media.stats.packetsLostDelta /
                  state.transport.media.stats.packetsSentDelta) *
                1000
              ).toFixed(1),
            )
          : undefined,
      media_transport_pto_count_delta: state.transport.media.stats?.ptoCountDelta,
      relay_track_dropped_delta: relayPressure.trackDroppedDelta,
      relay_track_slow_subscribers: relayPressure.trackSlowSubscribers,
      relay_subscriber_queued_objects: relayPressure.subscriberQueuedObjects,
      relay_subscriber_queued_bytes: relayPressure.subscriberQueuedBytes,
      relay_subscriber_slow_strikes: relayPressure.subscriberSlowStrikes,
      remote_congestion_state: state.telemetry.remote.congestionState,
      remote_congestion_source: state.telemetry.remote.congestionSource,
      remote_congestion_reason: state.telemetry.remote.congestionReason,
    };
    this.options.sendSignalingEvent(report);
  }

  maybeSendQoeReport() {
    const state = this.options.state();
    if (state.session.role !== "subscriber" || state.session.clientState !== "subscribing") {
      return;
    }
    if (!this.options.isSignalingOpen()) {
      return;
    }
    const now = performance.now();
    if (
      state.telemetry.qoe.lastReportAt &&
      now - state.telemetry.qoe.lastReportAt < this.options.qoeReportIntervalMs
    ) {
      return;
    }
    this.options.updateDerivedMetrics();
    state.telemetry.qoe.lastReportAt = now;
    state.telemetry.qoe.reportsSent += 1;
    const track = this.selectedTrackEntry();
    const relayPressure = this.relayPressureForSelectedTrack();
    const audioQueueMs = state.audio.sampleRate
      ? Math.round((state.audio.jitterStats.queuedFrames / state.audio.sampleRate) * 1000)
      : 0;
    const audioUnderflowFrames = Math.max(
      0,
      state.audio.jitterStats.underflowFrames -
        state.telemetry.audioJitter.lastReportedUnderflowFrames,
    );
    const audioDroppedFrames = Math.max(
      0,
      state.audio.jitterStats.droppedFrames - state.telemetry.audioJitter.lastReportedDroppedFrames,
    );
    state.telemetry.audioJitter.lastReportedUnderflowFrames =
      state.audio.jitterStats.underflowFrames;
    state.telemetry.audioJitter.lastReportedDroppedFrames = state.audio.jitterStats.droppedFrames;
    this.options.sendSignalingEvent({
      type: "subscriber.qoe.report",
      session_id: state.session.response?.session_id,
      publisher_id: track?.namespace.publisher_id,
      track: state.catalog.selectedTrack,
      first_frame_ms: state.codec.video.firstFrameMs,
      receive_kbps: Number(state.view.derived.receiveKbps.toFixed(1)),
      decode_fps: Number(state.view.derived.decodeFps.toFixed(1)),
      paint_fps: Number(state.view.derived.paintFps.toFixed(1)),
      latency_ms: state.codec.latency.lastMs,
      receive_latency_ms: state.codec.latency.lastReceiveMs ?? state.codec.latency.lastMs,
      receive_to_decode_ms: state.codec.latency.lastReceiveToDecodeMs,
      decode_latency_ms: state.codec.latency.lastDecodeMs,
      paint_latency_ms: state.codec.latency.lastPaintMs,
      decode_to_paint_ms: state.codec.latency.lastDecodeToPaintMs,
      audio_playout_queue_ms: audioQueueMs,
      audio_playout_latency_ms: state.audio.lastPlayoutLatencyMs,
      av_sync_skew_ms:
        state.audio.avSyncSkewMs === undefined ? undefined : Math.round(state.audio.avSyncSkewMs),
      av_sync_corrections: state.audio.avSyncCorrections,
      audio_jitter_underflow_frames: audioUnderflowFrames,
      audio_jitter_dropped_frames: audioDroppedFrames,
      video_decode_gap_count: state.adaptation.video.decodeGapCount,
      video_decode_max_gap_ms: state.adaptation.video.decodeMaxGapMs,
      decode_errors: state.codec.video.decodeErrors,
      waiting_for_keyframe: state.codec.video.waitingForKeyframe,
      relay_track_dropped_delta: relayPressure.trackDroppedDelta,
      relay_track_slow_subscribers: relayPressure.trackSlowSubscribers,
      relay_subscriber_queued_objects: relayPressure.subscriberQueuedObjects,
      relay_subscriber_queued_bytes: relayPressure.subscriberQueuedBytes,
      relay_subscriber_slow_strikes: relayPressure.subscriberSlowStrikes,
    });
    this.options.scheduleMetricsRender();
  }

  handleAdaptationRequest(
    event: Extract<SignalingEvent<CongestionState>, { type: "publisher.adaptation.request" }>,
  ) {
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
    // A suggestion already satisfied by the active profile is not a new
    // failure. Repeated reports must not restart the local recovery hold.
    const desiredIndex = videoProfileIndex(
      this.options.desiredProfileForCongestion(event.target_state),
    );
    if (
      state.adaptation.rateControl.mode === "enforced" &&
      desiredIndex <= videoProfileIndex(state.adaptation.profile.current)
    )
      return;
    const now = performance.now();
    if (
      state.telemetry.remote.lastAdaptationAt &&
      now - state.telemetry.remote.lastAdaptationAt < this.options.adaptationMinIntervalMs
    ) {
      this.options.scheduleMetricsRender();
      return;
    }
    state.telemetry.remote.lastAdaptationAt = now;
    state.telemetry.qoe.adaptationRequestsReceived += 1;
    state.telemetry.remote.congestionState = event.target_state;
    state.telemetry.remote.congestionReason = event.reason;
    state.telemetry.remote.congestionSource = event.source;
    if (state.adaptation.rateControl.mode === "enforced") {
      this.applyRemoteCongestionSuggestion(event.target_state, event.reason, event.source);
    }
    this.options.scheduleMetricsRender();
  }

  maybeLogCongestionSummary() {
    const state = this.options.state();
    if (state.session.clientState !== "publishing") {
      return;
    }
    const now = performance.now();
    if (
      state.adaptation.congestion.lastSummaryAt &&
      now - state.adaptation.congestion.lastSummaryAt < 5_000
    ) {
      return;
    }
    state.adaptation.congestion.lastSummaryAt = now;
    const summary =
      `cc summary mode=${state.adaptation.video.deltaTransportMode}` +
      ` state=${state.adaptation.congestion.current}` +
      ` profile=${state.adaptation.profile.current}` +
      ` rate_control=${state.adaptation.rateControl.mode}` +
      ` target=${
        state.adaptation.rateControl.estimate
          ? `${Math.round(state.adaptation.rateControl.estimate.targetBitrateBps / 1_000)}kbps`
          : "none"
      }` +
      ` signal=${state.adaptation.rateControl.estimate?.source ?? "none"}` +
      ` confidence=${state.adaptation.rateControl.estimate?.confidence ?? "none"}` +
      ` rate_state=${state.adaptation.rateControl.estimate?.state ?? "none"}` +
      ` rate_reason=${state.adaptation.rateControl.estimate?.reasons.join(",") ?? "none"}` +
      ` acked=${state.transport.media.stats?.acknowledgedGoodputKbps?.toFixed(0) ?? "none"}kbps` +
      ` queue_delay=${state.transport.media.stats?.queueDelayMs?.toFixed(1) ?? "none"}ms` +
      ` loss=${state.transport.media.stats?.packetLossPerMille?.toFixed(1) ?? "none"}permille` +
      ` send=${state.view.derived.sendKbps.toFixed(0)}kbps` +
      ` pending=${state.publisherSend.pending.objects}/${formatBytes(state.publisherSend.pending.bytes)}` +
      ` write_p95=${state.publisherSend.write.p95Ms.toFixed(1)}ms` +
      ` age=${(state.adaptation.congestion.lastObjectAgeMs ?? 0).toFixed(1)}ms` +
      ` drops=${state.publisherSend.drops.objects}/${state.publisherSend.drops.videoDeltaObjects}` +
      ` dgram=${state.transport.sendPath.datagramPreferredObjects}` +
      ` fallback=${state.transport.sendPath.datagramFallbackObjects}` +
      ` stream=${state.transport.sendPath.streamSentObjects}`;
    this.options.log(summary, "debug", "cc");
  }

  private relayPressureForSelectedTrack() {
    const state = this.options.state();
    return relayPressureForTrack(
      state.relayStats.snapshot,
      state.catalog.selectedTrack,
      this.selectedTrackEntry()?.namespace,
    );
  }

  private selectedTrackEntry() {
    const state = this.options.state();
    return state.catalog.videoTracks.find((track) => track.track === state.catalog.selectedTrack);
  }

  private applyRemoteCongestionSuggestion(
    targetState: CongestionState,
    reason: string,
    source = "subscriber_qoe",
  ) {
    const state = this.options.state();
    if (!this.options.hasVideoEncoder()) {
      return;
    }
    state.adaptation.congestion.candidateState = targetState;
    state.adaptation.congestion.candidateSince = performance.now();
    if (targetState === "severe") {
      this.options.shedSevereCongestion(`remote severe congestion: ${reason}`);
    }
    const currentIndex = videoProfileIndex(state.adaptation.profile.current);
    const desiredIndex = videoProfileIndex(this.options.desiredProfileForCongestion(targetState));
    if (currentIndex < 0 || desiredIndex <= currentIndex) {
      return;
    }
    const allowlist = state.session.response?.selected.allowed_video_profiles ?? [];
    const nextProfile = VIDEO_PROFILES.slice(currentIndex + 1).find((profile) =>
      videoProfileIsAllowed(profile, allowlist),
    );
    if (!nextProfile) {
      return;
    }
    this.options.applyVideoProfile(nextProfile, "downgrade");
    this.options.log(
      `Reducing quality on server advice: ${this.options.congestionLabel(targetState)} source=${source} reason=${reason}.`,
    );
  }
}
