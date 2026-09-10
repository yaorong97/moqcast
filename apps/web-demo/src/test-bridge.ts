import type { ConnectionConfig } from "./client-config";
import type { VideoProfileId } from "./video-profiles";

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
  object_sequence?: number;
  object_priority?: string;
  decoder_queue_size_at_input?: number;
  decoder_queue_drop_count: number;
  keyframe_requests_sent: number;
  paint_gap_ms?: number;
  congestion_state: "normal" | "guarded" | "congested" | "severe";
  pending_objects: number;
  video_profile: VideoProfileId;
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
  audio_underflow_frames: number;
  audio_queue_frames: number;
  av_sync_skew_ms?: number;
  first_frame_ms?: number;
  paint_latency_ms?: number;
  pending_objects: number;
  congestion_state: "normal" | "guarded" | "congested" | "severe";
  video_profile: VideoProfileId;
  waiting_for_keyframe: boolean;
  dropped_objects: number;
  dropped_video_delta_objects: number;
  decoder_queue_drops: number;
  keyframe_requests_sent: number;
  sent_objects: number;
  received_objects: number;
  last_received_track?: string;
  available_tracks: string[];
  logs: string[];
};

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

export function installTestBridge<Snapshot, Sample, Config>(handlers: TestBridgeHandlers<Snapshot, Sample, Config>) {
  return handlers;
}

declare global {
  interface Window {
    MOQCAST_TEST: TestBridgeHandlers<MoqCastTestSnapshot, PaintLatencySample, ConnectionConfig>;
  }
}
