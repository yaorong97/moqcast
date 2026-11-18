import type {
  MediaRateConfidence,
  MediaRateSource,
  MediaRateState,
  WebMediaRateControlMode,
} from "@moqcast/web-sdk";
import type { ConnectionConfig } from "./client-config";
import { formatLogEntry } from "../ui/client-logs";
import type { ClientAppState } from "./client-state";
import type { VideoProfileId } from "../media/video-profiles";

export type MoqCastTestClientState =
  | "idle"
  | "signaling"
  | "connecting_media"
  | "publishing"
  | "subscribing"
  | "reconnecting"
  | "failed"
  | "closed";

export type PaintLatencySample = {
  sample_id: number;
  phase: string;
  painted_frame: number;
  capture_timestamp_us: number;
  painted_at_epoch_ms: number;
  paint_latency_ms: number;
  received_at_epoch_ms?: number;
  encoded_at_epoch_ms?: number;
  sent_at_epoch_ms?: number;
  decoded_at_epoch_ms?: number;
  relay_ingest_at_epoch_ms?: number;
  relay_fanout_at_epoch_ms?: number;
  capture_to_encode_ms?: number;
  encode_to_send_ms?: number;
  publisher_to_relay_ms?: number;
  relay_queue_ms?: number;
  relay_to_receive_ms?: number;
  send_to_receive_ms?: number;
  receive_latency_ms?: number;
  receive_to_decode_ms?: number;
  decode_latency_ms?: number;
  decode_to_paint_ms?: number;
  object_group_id?: number;
  object_id?: number;
  object_priority?: string;
  decoder_queue_size_at_input?: number;
  decoder_queue_drop_count: number;
  keyframe_requests_sent: number;
  paint_gap_ms?: number;
  congestion_state: "normal" | "guarded" | "congested" | "severe";
  pending_objects: number;
  video_profile: VideoProfileId;
  rate_control_mode?: WebMediaRateControlMode;
  rate_control_target_bps?: number;
  rate_control_capacity_bps?: number;
  rate_control_state?: MediaRateState;
  rate_control_confidence?: MediaRateConfidence;
  rate_control_source?: MediaRateSource;
  acknowledged_goodput_kbps?: number;
  quic_queue_delay_ms?: number;
  quic_loss_per_mille?: number;
  waiting_for_keyframe: boolean;
};

export type MoqCastTestSnapshot = {
  client_state: MoqCastTestClientState;
  session_role?: "publisher" | "subscriber";
  session_id?: string;
  painted_frames: number;
  decoded_frames: number;
  decode_errors: number;
  received_audio_objects: number;
  decoded_audio_frames: number;
  played_audio_frames: number;
  audio_decode_errors: number;
  paired_audio_track?: string;
  audio_jitter_state: string;
  audio_rendered_frames: number;
  audio_playout_latency_ms?: number;
  audio_underflow_frames: number;
  audio_queue_frames: number;
  av_sync_skew_ms?: number;
  first_frame_ms?: number;
  paint_latency_ms?: number;
  pending_objects: number;
  congestion_state: "normal" | "guarded" | "congested" | "severe";
  video_profile: VideoProfileId;
  rate_control_mode: WebMediaRateControlMode;
  rate_control_target_bps?: number;
  rate_control_capacity_bps?: number;
  rate_control_state?: MediaRateState;
  rate_control_confidence?: MediaRateConfidence;
  rate_control_source?: MediaRateSource;
  transport_stats_support: "unknown" | "available" | "unavailable";
  acknowledged_goodput_kbps?: number;
  quic_queue_delay_ms?: number;
  quic_loss_per_mille?: number;
  waiting_for_keyframe: boolean;
  dropped_objects: number;
  dropped_video_delta_objects: number;
  decoder_queue_drops: number;
  keyframe_requests_sent: number;
  sent_objects: number;
  sent_bytes: number;
  encoded_video_bytes: number;
  encoded_audio_bytes: number;
  received_objects: number;
  last_received_track?: string;
  available_tracks: string[];
  logs: string[];
};

export function makeMoqCastTestSnapshot(state: ClientAppState): MoqCastTestSnapshot {
  return {
    client_state: state.session.clientState,
    session_role: state.session.role,
    session_id: state.session.response?.session_id,
    painted_frames: state.counters.paintedFrames,
    decoded_frames: state.codec.video.decodedFrames,
    decode_errors: state.codec.video.decodeErrors,
    received_audio_objects: state.counters.receivedAudioObjects,
    decoded_audio_frames: state.codec.audio.decodedFrames,
    played_audio_frames: state.audio.playedFrames,
    audio_decode_errors: state.codec.audio.decodeErrors,
    paired_audio_track: state.catalog.pairedAudio,
    audio_jitter_state: state.audio.jitterState,
    audio_rendered_frames: state.audio.jitterStats.renderedFrames,
    audio_playout_latency_ms: state.audio.lastPlayoutLatencyMs,
    audio_underflow_frames: state.audio.jitterStats.underflowFrames,
    audio_queue_frames: state.audio.jitterStats.queuedFrames,
    av_sync_skew_ms: state.audio.avSyncSkewMs,
    first_frame_ms: state.codec.video.firstFrameMs,
    paint_latency_ms: state.codec.latency.lastPaintMs,
    pending_objects: state.publisherSend.pending.objects,
    congestion_state: state.adaptation.congestion.current,
    video_profile: state.adaptation.profile.current,
    rate_control_mode: state.adaptation.rateControl.mode,
    rate_control_target_bps: state.adaptation.rateControl.estimate?.targetBitrateBps,
    rate_control_capacity_bps: state.adaptation.rateControl.estimate?.capacityBps,
    rate_control_state: state.adaptation.rateControl.estimate?.state,
    rate_control_confidence: state.adaptation.rateControl.estimate?.confidence,
    rate_control_source: state.adaptation.rateControl.estimate?.source,
    transport_stats_support: state.transport.media.statsSupport,
    acknowledged_goodput_kbps: state.transport.media.stats?.acknowledgedGoodputKbps,
    quic_queue_delay_ms: state.transport.media.stats?.queueDelayMs,
    quic_loss_per_mille: state.transport.media.stats?.packetLossPerMille,
    waiting_for_keyframe: state.codec.video.waitingForKeyframe,
    dropped_objects: state.publisherSend.drops.objects,
    dropped_video_delta_objects: state.publisherSend.drops.videoDeltaObjects,
    decoder_queue_drops: state.publisherSend.drops.reasons.decoder_queue,
    keyframe_requests_sent: state.telemetry.keyframe.sent,
    sent_objects: state.publisherSend.sent.objects,
    sent_bytes: state.publisherSend.sent.bytes,
    encoded_video_bytes: state.counters.encodedVideoBytes,
    encoded_audio_bytes: state.counters.encodedAudioBytes,
    received_objects: state.counters.receivedObjects,
    last_received_track: state.catalog.lastReceivedVideoTrack,
    available_tracks: state.catalog.videoTracks.map((track) => track.track),
    logs: state.view.logs.slice(0, 30).map(formatLogEntry),
  };
}

export type TestBridgeHandlers<Snapshot, Sample, Config> = {
  snapshot: () => Snapshot;
  drainPaintSamples: () => Sample[];
  clearPaintSamples: () => void;
  setPhase: (phase: string) => void;
  publish: () => Promise<void>;
  subscribe: () => Promise<void>;
  stop: (releaseDevices?: boolean) => Promise<void>;
  setConfig: (patch: Partial<Config>) => Config;
};

export function installTestBridge<Snapshot, Sample, Config>(
  handlers: TestBridgeHandlers<Snapshot, Sample, Config>,
) {
  return handlers;
}

declare global {
  interface Window {
    MOQCAST_TEST: TestBridgeHandlers<MoqCastTestSnapshot, PaintLatencySample, ConnectionConfig>;
  }
}
