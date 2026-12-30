import type { EncodedObjectHeader, ObjectPriority } from "@moqcast/web-sdk";
import type { ClientMediaCountersState } from "../../observability/metrics";
import type { ClientSessionState } from "../../session/state";
import type { DropReason } from "../publisher-congestion-policy";
import type { ClientAdaptationState } from "../publisher/state";
import type { RemoteFrameTiming } from "../video-renderer";
import type { VideoDeltaTransportMode, VideoProfile } from "../video-profiles";
import type { ClientCodecState } from "./state";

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

type MediaCodecsState = {
  session: ClientSessionState;
  codec: ClientCodecState;
  counters: ClientMediaCountersState;
  adaptation: ClientAdaptationState;
};

export type MediaCodecsOptions = {
  state: () => MediaCodecsState;
  videoTrack: () => MediaStreamTrack | undefined;
  audioTrack: () => MediaStreamTrack | undefined;
  currentVideoProfile: () => VideoProfile;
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
