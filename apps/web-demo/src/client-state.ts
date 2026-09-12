import type {
  BrowserConnectionInfo,
  BrowserPublisher,
  BrowserSubscriber,
  MoqCastBrowserSession,
  PublishSource,
  RelayStatsResponse,
  SessionResponse,
  TrackCatalogEntry,
  WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import type { AudioJitterStats } from "./audio-playback";
import type { ConnectionConfig } from "./client-config";
import type { VideoDeltaTransportMode, VideoProfileId } from "./video-profiles";
import type { AudioCodecConfig } from "./media-codecs";
import { makeMetricsSample, type DerivedMetrics, type MetricsSample } from "./metrics";
import type { CongestionState, DropReason, PendingMediaSend } from "./publisher-send-controller";
import type { SignalingChannel } from "./signaling-channel";
import type { ClientLogEntry } from "./client-logs";

export type ClientState =
  | "idle"
  | "signaling"
  | "connecting_media"
  | "publishing"
  | "subscribing"
  | "reconnecting"
  | "failed"
  | "closed";

export type NetworkProbeSnapshot = {
  at: number;
  signalingHealthMs?: number;
  browser?: BrowserConnectionInfo;
};

export type VideoPresentationTiming = {
  captureTimestampUs: number;
  receivedAtMs: number;
  encodeTimestampUs: number;
  sendTimestampUs: number;
  relayIngestTimestampUs: number;
  relayFanoutTimestampUs: number;
  sequence: number;
  priority: string;
  decoderQueueSizeAtInput: number;
};

export type ClientAppState = {
  clientState: ClientState;
  sessionRole?: "publisher" | "subscriber";
  localStream?: MediaStream;
  localStreamSource?: PublishSource;
  session?: SessionResponse;
  browserSession?: MoqCastBrowserSession;
  publisher?: BrowserPublisher;
  subscriber?: BrowserSubscriber;
  signaling?: SignalingChannel<CongestionState>;
  videoEncoder?: VideoEncoder;
  videoDecoder?: VideoDecoder;
  audioEncoder?: AudioEncoder;
  audioDecoder?: AudioDecoder;
  audioDecoderConfig?: AudioCodecConfig;
  videoTrackProcessor?: MediaStreamTrackProcessor<VideoFrame>;
  videoFrameReader?: ReadableStreamDefaultReader<VideoFrame>;
  audioTrackProcessor?: MediaStreamTrackProcessor<AudioData>;
  audioDataReader?: ReadableStreamDefaultReader<AudioData>;
  audioContext?: AudioContext;
  audioGain?: GainNode;
  audioJitterNode?: AudioWorkletNode;
  audioJitterState: "initializing" | "active" | "fallback" | "unsupported";
  audioJitterStats: AudioJitterStats;
  audioContextState: AudioContextState | "none";
  audioPlayheadTime?: number;
  activeAudioSources: Set<AudioBufferSourceNode>;
  mediaTransport?: WebTransport;
  subscriberReconnectTimer?: number;
  subscriberTransportGeneration: number;
  mediaTransportStats?: WebTransportStatsSnapshot;
  networkProbe?: NetworkProbeSnapshot;
  mediaSendQueue: Array<PendingMediaSend>;
  mediaSendDrainActive: boolean;
  receivedObjects: number;
  receivedBytes: number;
  receiveBufferedBytes: number;
  decodedFrames: number;
  paintedFrames: number;
  decodeErrors: number;
  audioDecodeErrors: number;
  lastPaintedFrameAt?: number;
  lastLatencyMs?: number;
  lastReceiveLatencyMs?: number;
  lastReceiveToDecodeMs?: number;
  lastDecodeLatencyMs?: number;
  lastPaintLatencyMs?: number;
  lastDecodeToPaintMs?: number;
  lastAudioPlayoutLatencyMs?: number;
  lastAudioCaptureTimestampUs?: number;
  avSyncSkewMs?: number;
  avSyncCorrections: number;
  lastAvSyncCorrectionAt?: number;
  videoTimingsByPresentationTimestamp: Map<number, VideoPresentationTiming>;
  lastVideoSequence: bigint;
  waitingForKeyframe: boolean;
  subscribeStartedAt?: number;
  firstFrameMs?: number;
  lastReceivedTrack?: string;
  encodedVideoObjects: number;
  encodedVideoBytes: number;
  encodedAudioObjects: number;
  encodedAudioBytes: number;
  receivedAudioObjects: number;
  receivedAudioBytes: number;
  decodedAudioFrames: number;
  playedAudioFrames: number;
  lastAudioConfig?: string;
  lastVideoDebug?: string;
  lastAudioDebug?: string;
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
  congestionCandidateState?: CongestionState;
  congestionCandidateSince: number;
  videoDecodeGapCount: number;
  videoDecodeMaxGapMs: number;
  videoContinuousPlaybackGapThresholdMs: number;
  videoDeltaTransportMode: VideoDeltaTransportMode;
  datagramPreferredObjects: number;
  datagramFallbackObjects: number;
  streamSentObjects: number;
  lastCongestionSummaryAt?: number;
  lastEncodedObjectBytes?: number;
  metricsSample: MetricsSample;
  derived: DerivedMetrics;
  logs: ClientLogEntry[];
  availableTracks: TrackCatalogEntry[];
  availableAudioTracks: TrackCatalogEntry[];
  selectedTrack: string;
  pairedAudioTrack?: string;
  selectedTrackPublisherId?: string;
  relayStats?: RelayStatsResponse;
  relayStatsError?: string;
};

export function createClientAppState(
  config: Pick<ConnectionConfig, "videoProfile" | "videoDeltaTransportMode">,
): ClientAppState {
  const now = performance.now();
  return {
    clientState: "idle",
    encodedVideoObjects: 0,
    encodedVideoBytes: 0,
    encodedAudioObjects: 0,
    encodedAudioBytes: 0,
    receivedAudioObjects: 0,
    receivedAudioBytes: 0,
    sentObjects: 0,
    sentBytes: 0,
    receivedObjects: 0,
    receivedBytes: 0,
    receiveBufferedBytes: 0,
    decodedFrames: 0,
    paintedFrames: 0,
    decodeErrors: 0,
    audioDecodeErrors: 0,
    videoTimingsByPresentationTimestamp: new Map(),
    decodedAudioFrames: 0,
    playedAudioFrames: 0,
    lastVideoSequence: -1n,
    audioContextState: "none",
    audioJitterState: "unsupported",
    audioJitterStats: { queuedFrames: 0, renderedFrames: 0, underflowFrames: 0, droppedFrames: 0 },
    activeAudioSources: new Set<AudioBufferSourceNode>(),
    subscriberTransportGeneration: 0,
    mediaTransportStats: undefined,
    mediaSendQueue: [],
    mediaSendDrainActive: false,
    waitingForKeyframe: true,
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
    keyframeRequestsSent: 0,
    keyframeRequestsReceived: 0,
    qoeReportsSent: 0,
    qoeReportsReceived: 0,
    qoeAdaptationRequestsReceived: 0,
    telemetryReportsSent: 0,
    lastReportedAudioJitterUnderflowFrames: 0,
    lastReportedAudioJitterDroppedFrames: 0,
    avSyncCorrections: 0,
    videoDeltaTransportMode: config.videoDeltaTransportMode,
    datagramPreferredObjects: 0,
    datagramFallbackObjects: 0,
    streamSentObjects: 0,
    videoDecodeGapCount: 0,
    videoDecodeMaxGapMs: 0,
    videoContinuousPlaybackGapThresholdMs: 500,
    metricsSample: makeMetricsSample(),
    derived: {
      encodeFps: 0,
      sendKbps: 0,
      receiveKbps: 0,
      decodeFps: 0,
      paintFps: 0,
    },
    logs: [],
    availableTracks: [],
    availableAudioTracks: [],
    selectedTrack: "camera/main/video",
  };
}
