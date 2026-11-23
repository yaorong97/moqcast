import type { EncodedObjectHeader, ObjectPriority } from "@moqcast/web-sdk";
import type { ClientAppState } from "../../app/client-state";
import type { DropReason } from "../publisher-congestion-policy";
import type { RemoteFrameTiming } from "../video-renderer";
import type { VideoDeltaTransportMode, VideoProfile, VideoProfileId } from "../video-profiles";

export type AudioCodecConfig = {
  codec: string;
  sampleRate: number;
  numberOfChannels: number;
};

export type VideoPresentationTiming = {
  captureTimestampUs: number;
  receivedAtMs: number;
  encodeTimestampUs: number;
  sendTimestampUs: number;
  relayIngestTimestampUs: number;
  relayFanoutTimestampUs: number;
  groupId: bigint;
  objectId: bigint;
  priority: string;
  decoderQueueSizeAtInput: number;
};

type MediaCodecsState = Pick<
  ClientAppState,
  "session" | "catalog" | "codec" | "counters" | "adaptation"
>;

export type MediaCodecsOptions = {
  state: () => MediaCodecsState;
  videoTrack: () => MediaStreamTrack | undefined;
  audioTrack: () => MediaStreamTrack | undefined;
  currentVideoProfile: () => VideoProfile;
  configuredVideoProfileId: () => VideoProfileId;
  sendObject: (
    header: EncodedObjectHeader,
    payload: Uint8Array,
    priority: ObjectPriority,
    createdAt?: number,
  ) => Promise<void>;
  recordDrop: (priority: ObjectPriority, reason: DropReason) => void;
  requestKeyframe: (reason: string) => void;
  promoteCongestionImmediately: (target: "severe", reason: string) => void;
  setDecodedVideoFrame: (frame: VideoFrame, timing: RemoteFrameTiming | undefined) => void;
  playDecodedAudio: (audioData: AudioData) => void;
  onAudioReady?: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  debugMedia: (message: string) => void;
  shouldDebugMedia: (sequence: number, interval: number) => boolean;
  keyframeIntervalMs: number;
  staleVideoReceiveLatencyMs: number;
  videoDebugLogInterval: number;
  audioDebugLogInterval: number;
  videoDecoderQueueDropThresholds: Record<VideoDeltaTransportMode, number>;
};
