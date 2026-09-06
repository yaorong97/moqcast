import "./styles.css";
import {
  ENCODED_FRAME_OBJECT_FORMAT,
  MOQ_DRAFT_VERSION,
  MOQ_FETCH_HEADER,
  MOQ_PUBLISH_DONE,
  MOQ_PUBLISH,
  MOQ_REQUEST_OK,
  MOQ_REQUEST_ERROR,
  MOQ_SUBSCRIBE,
  type ObjectPriority,
  type PayloadKind,
} from "./media-protocol";
import {
  MoqCastBrowserClient,
  firstConfiguredValue,
  isPublishSource,
  signalingWebSocketUrl,
  trimTrailingSlash,
  type PublishSource,
  type SessionResponse,
  type SignalingEvent,
  type PublisherTelemetryReport,
  type TrackCatalogEntry,
} from "./sdk/client";
import {
  appendBytes,
  decodeMoqtFetchObjectPrefix,
  decodeMoqtFetchStream,
  decodeMoqtObjectDatagram,
  decodeMoqtSubgroup,
  decodeMoqtSubgroupPrefix,
  encodeMoqtObjectDatagram,
  encodeMoqtSubgroup,
  encodeRequest,
  initializeMoqtSession,
  makeMediaTransportOptions,
  readCompleteStream,
  readMoqtControlMessage,
  readSubscribeOk,
  readVarint,
  requestErrorText,
  requestJoiningFetch,
  writeVarint,
  type EncodedObjectHeader,
} from "./sdk/moqt";

type ClientState =
  | "idle"
  | "signaling"
  | "connecting_media"
  | "publishing"
  | "subscribing"
  | "reconnecting"
  | "failed"
  | "closed";

type MoqCastSignalingEvent = SignalingEvent<CongestionState>;

type CongestionState = "normal" | "guarded" | "congested" | "severe";
type CongestionRank = 0 | 1 | 2 | 3;
type DropReason =
  | "writer_missing"
  | "pending_limit"
  | "object_age"
  | "writer_slow"
  | "severe_congestion"
  | "dependency"
  | "encoder_queue"
  | "decoder_queue";
type VideoProfileId = "p720_high" | "p720_mid" | "p720_low" | "p720_floor";
type VideoDeltaTransportMode = "stream_first" | "datagram_first";

type PaintLatencySample = {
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
  congestion_state: CongestionState;
  pending_objects: number;
  video_profile: VideoProfileId;
  waiting_for_keyframe: boolean;
};

type MoqCastTestSnapshot = {
  client_state: ClientState;
  session_role?: "publisher" | "subscriber";
  session_id?: string;
  painted_frames: number;
  decoded_frames: number;
  decode_errors: number;
  first_frame_ms?: number;
  paint_latency_ms?: number;
  pending_objects: number;
  congestion_state: CongestionState;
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

declare global {
  interface Window {
    MOQCAST_TEST: {
      snapshot: () => MoqCastTestSnapshot;
      drainPaintSamples: () => PaintLatencySample[];
      clearPaintSamples: () => void;
      setPhase: (phase: string) => void;
      publish: () => Promise<void>;
      subscribe: () => Promise<void>;
      stop: (releaseDevices?: boolean) => Promise<void>;
      setConfig: (patch: Partial<ConnectionConfig>) => ConnectionConfig;
    };
  }
}

type VideoProfile = {
  id: VideoProfileId;
  label: string;
  width: number;
  height: number;
  fps: number;
  bitrateBps: number;
};

type ConnectionConfig = {
  signalingBaseUrl: string;
  signalingWsUrl: string;
  relayStatsUrl: string;
  tenantId: string;
  roomId: string;
  userId: string;
  targetPublisherId: string;
  publishSource: PublishSource;
  videoDeltaTransportMode: VideoDeltaTransportMode;
  videoProfile: VideoProfileId;
  videoWidth: number;
  videoHeight: number;
  videoFps: number;
  videoBitrateKbps: number;
};

type RelayStatsResponse = {
  publisher_connections: number;
  subscriber_connections: number;
  active_publishers: number;
  active_subscribers: number;
  ingested_objects: number;
  ingested_bytes: number;
  fanout_objects: number;
  fanout_bytes: number;
  replay_objects: number;
  replay_bytes: number;
  dropped_subscribers: number;
  queued_fanout_objects?: number;
  subscriber_queue_dropped_delta?: number;
  subscriber_queue_dropped_non_delta?: number;
  slow_subscribers?: number;
  slow_subscriber_disconnects?: number;
  ingested_datagram_objects?: number;
  ingested_datagram_bytes?: number;
  fanout_datagram_objects?: number;
  fanout_datagram_send_failures?: number;
  fanout_stream_objects?: number;
  track_stats?: Array<{
    namespace: string;
    track: string;
    ingested_objects: number;
    ingested_bytes: number;
    fanout_objects: number;
    fanout_bytes: number;
    queued_fanout_objects: number;
    subscriber_queue_dropped_delta: number;
    subscriber_queue_dropped_non_delta: number;
    slow_subscribers: number;
    ingested_datagram_objects?: number;
    ingested_datagram_bytes?: number;
    fanout_datagram_objects?: number;
    fanout_datagram_send_failures?: number;
    fanout_stream_objects?: number;
  }>;
  subscriber_stats?: Array<{
    subscriber_id: number;
    namespace: string;
    track: string;
    connected_seconds: number;
    queued_objects: number;
    queued_bytes: number;
    slow_strikes: number;
    total_queued_objects: number;
    dropped_delta: number;
    dropped_non_delta: number;
    slow_events: number;
    closed: boolean;
  }>;
  replay_groups: Array<{
    namespace: string;
    track: string;
    group_id: number;
    objects: number;
    payload_bytes: number;
  }>;
};

type WebTransportStatsSnapshot = {
  timestamp: number;
  rttMs?: number;
  smoothedRttMs?: number;
  minRttMs?: number;
  datagramsSent?: number;
  datagramsReceived?: number;
  bytesSent?: number;
  bytesReceived?: number;
  bytesLost?: number;
  packetsSent?: number;
  packetsReceived?: number;
  packetsLost?: number;
  packetsSentDelta?: number;
  packetsLostDelta?: number;
  estimatedSendRateKbps?: number;
  ptoCount?: number;
  ptoCountDelta?: number;
};

type BrowserConnectionInfo = {
  effectiveType?: string;
  downlinkMbps?: number;
  rttMs?: number;
  saveData?: boolean;
};

type NetworkProbeSnapshot = {
  at: number;
  signalingHealthMs?: number;
  browser?: BrowserConnectionInfo;
};

const state: {
  clientState: ClientState;
  sessionRole?: "publisher" | "subscriber";
  localStream?: MediaStream;
  localStreamSource?: PublishSource;
  session?: SessionResponse;
  socket?: WebSocket;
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
  moqtControlWriter?: WritableStreamDefaultWriter<Uint8Array>;
  moqtControlReader?: ReadableStreamDefaultReader<Uint8Array>;
  moqtPublishedTracks: Map<string, number>;
  moqtPublishRequests: Map<string, WritableStreamDefaultWriter<Uint8Array>>;
  moqtSubgroupWriters: Map<string, WritableStreamDefaultWriter<Uint8Array>>;
  retiringMoqtSubgroupWriters: Set<WritableStreamDefaultWriter<Uint8Array>>;
  moqtSentSubgroupStreams: Map<string, number>;
  moqtNextRequestId: number;
  moqtSubscribedAlias?: number;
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
  videoTimingsByPresentationTimestamp: Map<number, {
    captureTimestampUs: number;
    receivedAtMs: number;
    encodeTimestampUs: number;
    sendTimestampUs: number;
    relayIngestTimestampUs: number;
    relayFanoutTimestampUs: number;
    sequence: number;
    priority: string;
    decoderQueueSizeAtInput: number;
  }>;
  latestRemoteFrameTiming?: {
    captureTimestampUs: number;
    receivedAtMs: number;
    encodeTimestampUs: number;
    sendTimestampUs: number;
    relayIngestTimestampUs: number;
    relayFanoutTimestampUs: number;
    decodedAtMs: number;
    sequence: number;
    priority: string;
    decoderQueueSizeAtInput: number;
  };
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
  logs: string[];
  availableTracks: TrackCatalogEntry[];
  selectedTrack: string;
  relayStats?: RelayStatsResponse;
  relayStatsError?: string;
} = {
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
  moqtPublishedTracks: new Map(),
  moqtPublishRequests: new Map(),
  moqtSubgroupWriters: new Map(),
  retiringMoqtSubgroupWriters: new Set(),
  moqtSentSubgroupStreams: new Map(),
  moqtNextRequestId: 0,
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
  congestionStateSince: performance.now(),
  congestionTransitionCount: 0,
  congestionCandidateSince: performance.now(),
  maxObjectAgeMs: 0,
  videoProfile: "p720_mid",
  useConfiguredVideoSettings: true,
  videoProfileSince: performance.now(),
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
  videoDeltaTransportMode: "stream_first",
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
  selectedTrack: "camera/main/video",
};

type MetricsSample = {
  at: number;
  encodedVideoObjects: number;
  sentBytes: number;
  receivedBytes: number;
  decodedFrames: number;
  paintedFrames: number;
};

type PendingMediaSend = {
  transport: WebTransport;
  header: EncodedObjectHeader;
  payload: Uint8Array;
  priority: ObjectPriority;
  createdAt: number;
};

type DerivedMetrics = {
  encodeFps: number;
  sendKbps: number;
  receiveKbps: number;
  decodeFps: number;
  paintFps: number;
};

type AudioCodecConfig = {
  codec: string;
  sampleRate: number;
  numberOfChannels: number;
};

type AudioJitterStats = {
  queuedFrames: number;
  renderedFrames: number;
  underflowFrames: number;
  droppedFrames: number;
};

type SenderControllerInput = {
  priority: ObjectPriority;
  payloadKind: PayloadKind;
  payloadBytes: number;
  maxDatagramSize: number;
  objectAgeMs: number;
};

type SenderControllerDecision = {
  dropReason?: DropReason;
  preferDatagram: boolean;
  fallbackToStream: boolean;
  profileTarget: VideoProfileId;
};

type CongestionPolicy = NonNullable<SessionResponse["congestion_policy"]>;

type CongestionAction = {
  videoDeltaMaxAgeMs?: number;
  profileDownshiftSteps: number;
};

let hasRenderedShell = false;
let metricsRenderPending = false;
let latestRemoteFrame: VideoFrame | undefined;
let paintScheduled = false;
const MAX_TEST_PAINT_SAMPLES = 20_000;
const testPaintSamples: PaintLatencySample[] = [];
let testPaintSampleId = 0;
let testPhase = "unlabeled";
const RUNTIME_CONFIG = window.MOQCAST_CONFIG ?? {};
const SIGNALING_BASE_URL = trimTrailingSlash(
  firstConfiguredValue(
    RUNTIME_CONFIG.signalingBaseUrl,
    import.meta.env.VITE_SIGNALING_BASE_URL,
    `http://${window.location.hostname || "127.0.0.1"}:8080`,
  ),
);
const SIGNALING_WS_URL = firstConfiguredValue(
  RUNTIME_CONFIG.signalingWsUrl,
  import.meta.env.VITE_SIGNALING_WS_URL,
  signalingWebSocketUrl(SIGNALING_BASE_URL),
);
const RELAY_STATS_URL = (() => {
  const runtime = RUNTIME_CONFIG.relayStatsUrl?.trim();
  if (runtime !== undefined) {
    return runtime;
  }
  const env = import.meta.env.VITE_RELAY_STATS_URL?.trim();
  if (env) {
    return env;
  }
  // Relay stats are intentionally not exposed by the public Caddy endpoint.
  // Keep the direct endpoint only as a local-development default; production
  // observability belongs to the protected admin console.
  return window.location.protocol === "https:"
    ? ""
    : `http://${window.location.hostname || "127.0.0.1"}:4444/stats`;
})();
const KEYFRAME_INTERVAL_MS = 1000;
const KEYFRAME_REQUEST_HOLD_MS = 1000;
// Compatibility fallback for an older Signaling server. Current sessions
// receive this contract from moqcast-core through POST /v1/session.
const DEFAULT_CONGESTION_POLICY: CongestionPolicy = {
  write_sample_window: 64,
  max_pending_objects: 8,
  guarded_write_p95_ms: 60,
  congested_write_p95_ms: 120,
  severe_write_p95_ms: 250,
  guarded_rtt_ms: 250,
  congested_rtt_ms: 500,
  severe_rtt_ms: 1000,
  guarded_loss_per_mille: 10,
  congested_loss_per_mille: 30,
  severe_loss_per_mille: 100,
  severe_pto_count: 3,
  send_rate_safety_margin_per_mille: 800,
  guarded_pending_objects: 4,
  congested_pending_objects: 6,
  severe_pending_objects: 8,
  guarded_pending_limit: 6,
  congested_pending_limit: 4,
  severe_pending_limit: 1,
  guarded_object_age_ms: 300,
  congested_object_age_ms: 600,
  severe_object_age_ms: 1000,
  normal_delta_max_age_ms: 250,
  guarded_delta_max_age_ms: 180,
  congested_delta_max_age_ms: 120,
  severe_delta_max_age_ms: 80,
  guarded_video_profile_downshift_steps: 1,
  congested_video_profile_downshift_steps: 2,
  severe_video_profile_downshift_steps: 3,
  guarded_video_bitrate_scale_per_mille: 800,
  congested_video_bitrate_scale_per_mille: 600,
  severe_video_bitrate_scale_per_mille: 400,
  promote_hold_ms: 500,
  recovery_hold_ms: 15_000,
  profile_min_switch_interval_ms: 1_000,
  profile_downgrade_hold_ms: 500,
  profile_upgrade_hold_ms: 45_000,
};

function congestionPolicy(): CongestionPolicy {
  return state.session?.congestion_policy ?? DEFAULT_CONGESTION_POLICY;
}

function congestionAction(congestionState: CongestionState): CongestionAction {
  const policy = congestionPolicy();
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
const VIDEO_CODEC = "vp8";
const VIDEO_WIDTH = 1280;
const VIDEO_HEIGHT = 720;
const LOCAL_DEFAULT_VIDEO_PROFILE: VideoProfileId = "p720_mid";
const PUBLIC_DEFAULT_VIDEO_PROFILE: VideoProfileId = "p720_low";
const VIDEO_PROFILES: VideoProfile[] = [
  {
    id: "p720_high",
    label: "720p30 1.2Mbps",
    width: VIDEO_WIDTH,
    height: VIDEO_HEIGHT,
    fps: 30,
    bitrateBps: 1_200_000,
  },
  {
    id: "p720_mid",
    label: "720p30 1.0Mbps",
    width: VIDEO_WIDTH,
    height: VIDEO_HEIGHT,
    fps: 30,
    bitrateBps: 1_000_000,
  },
  {
    id: "p720_low",
    label: "720p24 700kbps",
    width: VIDEO_WIDTH,
    height: VIDEO_HEIGHT,
    fps: 24,
    bitrateBps: 700_000,
  },
  {
    id: "p720_floor",
    label: "720p15 400kbps",
    width: VIDEO_WIDTH,
    height: VIDEO_HEIGHT,
    fps: 15,
    bitrateBps: 400_000,
  },
];
const KEYFRAME_REQUEST_MIN_INTERVAL_MS = 800;
const QOE_REPORT_INTERVAL_MS = 2_000;
const AV_SYNC_CORRECTION_MIN_INTERVAL_MS = 1_000;
const AV_SYNC_MAX_SKEW_MS = 120;
const AV_SYNC_AUDIO_TRIM_MS = 10;
const QOE_ADAPTATION_MIN_INTERVAL_MS = 5_000;
const STALE_VIDEO_RECEIVE_LATENCY_MS = 3_000;
const AUDIO_CODEC = "opus";
const AUDIO_SAMPLE_RATE = 48000;
const AUDIO_CHANNELS = 2;
const AUDIO_PAYLOAD_CONFIG_LEN = 8;
const MEDIA_DEBUG_PREFIX_LEN = 12;
const VIDEO_DEBUG_LOG_INTERVAL = 30;
// Reliable stream delivery can tolerate a little more decoder queueing before
// forcing keyframe recovery. Short queue spikes are common on busy browsers,
// and resetting stream-first at 3 amplified tail latency with avoidable gaps.
const VIDEO_DECODER_QUEUE_DROP_THRESHOLDS: Record<VideoDeltaTransportMode, number> = {
  stream_first: 5,
  datagram_first: 3,
};
const AUDIO_DEBUG_LOG_INTERVAL = 50;

const CLIENT_CONFIG_STORAGE_KEY = "moqcast.web.client-config";
let connectionConfig: ConnectionConfig = loadConnectionConfig();
let browserClient = new MoqCastBrowserClient({
  signalingBaseUrl: connectionConfig.signalingBaseUrl,
  signalingWsUrl: connectionConfig.signalingWsUrl,
});
state.videoProfile = connectionConfig.videoProfile;
state.useConfiguredVideoSettings = true;
state.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;

function isPublicDeployment() {
  const host = window.location.hostname.toLowerCase();
  return window.location.protocol === "https:" && host !== "localhost" && host !== "127.0.0.1" && host !== "";
}

function browserConnectionInfo(): BrowserConnectionInfo | undefined {
  const connection = navigator.connection as
    | {
        effectiveType?: string;
        downlink?: number;
        rtt?: number;
        saveData?: boolean;
      }
    | undefined;
  if (!connection) {
    return undefined;
  }
  return {
    effectiveType: connection.effectiveType,
    downlinkMbps: connection.downlink,
    rttMs: connection.rtt,
    saveData: connection.saveData,
  };
}

function formatOptionalNumber(value: number | undefined, suffix = "", digits = 1) {
  return value === undefined ? "--" : `${value.toFixed(digits)}${suffix}`;
}

async function probeSignalingHealth() {
  if (!connectionConfig.signalingBaseUrl) {
    return;
  }
  const startedAt = performance.now();
  try {
    const response = await fetch(`${connectionConfig.signalingBaseUrl}/healthz`, { cache: "no-store" });
    if (!response.ok) {
      throw new Error(`healthz request failed: ${response.status}`);
    }
    state.networkProbe = {
      at: performance.now(),
      signalingHealthMs: performance.now() - startedAt,
      browser: browserConnectionInfo(),
    };
  } catch {
    state.networkProbe = {
      at: performance.now(),
      browser: browserConnectionInfo(),
    };
  }
  scheduleMetricsRender();
}

function updateMediaTransportStats(transport?: WebTransport) {
  if (!transport) {
    state.mediaTransportStats = undefined;
    return;
  }
  void readWebTransportStats(transport)?.then((snapshot) => {
    if (state.mediaTransport === transport) {
      const previousPacketsSent = state.mediaTransportStats?.packetsSent;
      const previousPacketsLost = state.mediaTransportStats?.packetsLost;
      if (snapshot && snapshot.packetsSent !== undefined && previousPacketsSent !== undefined) {
        const sentDelta = Math.max(0, snapshot.packetsSent - previousPacketsSent);
        const lostDelta = previousPacketsLost === undefined || snapshot.packetsLost === undefined
          ? undefined
          : Math.max(0, snapshot.packetsLost - previousPacketsLost);
        snapshot.packetsSentDelta = sentDelta;
        snapshot.packetsLostDelta = lostDelta;
      } else if (snapshot) {
        // Packet counters are cumulative; establish a baseline before using loss.
        snapshot.packetsSentDelta = 0;
        snapshot.packetsLostDelta = 0;
      }
      const previousPtoCount = state.mediaTransportStats?.ptoCount;
      if (snapshot && snapshot.ptoCount !== undefined && previousPtoCount !== undefined) {
        snapshot.ptoCountDelta = Math.max(0, snapshot.ptoCount - previousPtoCount);
      } else if (snapshot && snapshot.ptoCount !== undefined) {
        // PTO is cumulative in browser stats; do not treat the baseline as a new event.
        snapshot.ptoCountDelta = 0;
      }
      state.mediaTransportStats = snapshot;
      scheduleMetricsRender();
    }
  });
}

function readWebTransportStats(transport: WebTransport): Promise<WebTransportStatsSnapshot | undefined> | undefined {
  const statsGetter = (transport as WebTransport & { getStats?: () => Promise<RTCStatsReport> }).getStats;
  if (typeof statsGetter !== "function") {
    return undefined;
  }
  return statsGetter.call(transport).then((report) => extractWebTransportStatsReport(report)).catch(() => undefined);
}

function extractWebTransportStatsReport(report: RTCStatsReport): WebTransportStatsSnapshot | undefined {
  const snapshot: WebTransportStatsSnapshot = { timestamp: performance.now() };
  for (const entry of report.values()) {
    if (!entry || typeof entry !== "object") continue;
    const stat = entry as RTCStats & Record<string, unknown>;
    if (stat.type === "transport") {
      const rtt = stat.roundTripTime;
      const smoothedRtt = stat.smoothedRoundTripTime;
      const minRtt = stat.minRoundTripTime;
      const bytesSent = stat.bytesSent;
      const bytesReceived = stat.bytesReceived;
      const bytesLost = stat.bytesLost;
      const packetsSent = stat.packetsSent;
      const packetsReceived = stat.packetsReceived;
      const packetsLost = stat.packetsLost;
      const estimatedSendRate = stat.estimatedSendRate;
      const ptoCount = stat.ptoCount;
      if (typeof rtt === "number") snapshot.rttMs = rtt * 1000;
      if (typeof smoothedRtt === "number") snapshot.smoothedRttMs = smoothedRtt * 1000;
      if (typeof minRtt === "number") snapshot.minRttMs = minRtt * 1000;
      if (typeof bytesSent === "number") snapshot.bytesSent = bytesSent;
      if (typeof bytesReceived === "number") snapshot.bytesReceived = bytesReceived;
      if (typeof bytesLost === "number") snapshot.bytesLost = bytesLost;
      if (typeof packetsSent === "number") snapshot.packetsSent = packetsSent;
      if (typeof packetsReceived === "number") snapshot.packetsReceived = packetsReceived;
      if (typeof packetsLost === "number") snapshot.packetsLost = packetsLost;
      if (typeof estimatedSendRate === "number") snapshot.estimatedSendRateKbps = (estimatedSendRate * 8) / 1000;
      if (typeof ptoCount === "number") snapshot.ptoCount = ptoCount;
    }
    if (stat.type === "outbound-rtp" && typeof stat.kind === "string" && stat.kind === "video") {
      const bytesSent = stat.bytesSent;
      if (typeof bytesSent === "number") snapshot.bytesSent = bytesSent;
    }
    if (stat.type === "inbound-rtp" && typeof stat.kind === "string" && stat.kind === "video") {
      const bytesReceived = stat.bytesReceived;
      const packetsLost = stat.packetsLost;
      if (typeof bytesReceived === "number") snapshot.bytesReceived = bytesReceived;
      if (typeof packetsLost === "number") snapshot.packetsLost = packetsLost;
    }
  }
  return snapshot;
}

function loadConnectionConfig(): ConnectionConfig {
  const saved = localStorage.getItem(CLIENT_CONFIG_STORAGE_KEY);
  let stored: Partial<ConnectionConfig> = {};
  if (saved) {
    try {
      stored = JSON.parse(saved) as Partial<ConnectionConfig>;
    } catch {
      // Ignore an invalid saved configuration and fall back to runtime defaults.
    }
  }
  const userId = stored.userId?.trim() || localStorage.getItem("moqcast.userId") || `web_${crypto.randomUUID().slice(0, 8)}`;
  localStorage.setItem("moqcast.userId", userId);
  return {
    signalingBaseUrl: SIGNALING_BASE_URL,
    signalingWsUrl: SIGNALING_WS_URL,
    relayStatsUrl: RELAY_STATS_URL,
    tenantId: stored.tenantId?.trim() || "demo",
    roomId: stored.roomId?.trim() || "live_123",
    userId,
    targetPublisherId: stored.targetPublisherId?.trim() || "web_publisher",
    publishSource: isPublishSource(stored.publishSource) ? stored.publishSource : "camera",
    videoDeltaTransportMode: isVideoDeltaTransportMode(stored.videoDeltaTransportMode)
      ? stored.videoDeltaTransportMode
      : "stream_first",
    videoProfile: VIDEO_PROFILES.some((profile) => profile.id === stored.videoProfile)
      ? (stored.videoProfile as VideoProfileId)
      : (isPublicDeployment() ? PUBLIC_DEFAULT_VIDEO_PROFILE : LOCAL_DEFAULT_VIDEO_PROFILE),
    videoWidth: saneNumber(stored.videoWidth, VIDEO_WIDTH),
    videoHeight: saneNumber(stored.videoHeight, VIDEO_HEIGHT),
    videoFps: saneNumber(stored.videoFps, 30),
    videoBitrateKbps: saneNumber(stored.videoBitrateKbps, isPublicDeployment() ? 700 : 1000),
  };
}

function saneNumber(value: unknown, fallback: number) {
  return typeof value === "number" && Number.isFinite(value) && value > 0 ? value : fallback;
}

function isVideoDeltaTransportMode(value: unknown): value is VideoDeltaTransportMode {
  return value === "stream_first" || value === "datagram_first";
}

function connectionNamespace() {
  return {
    tenant_id: connectionConfig.tenantId,
    room_id: connectionConfig.roomId,
  };
}

function wallClockTimestampUs() {
  return Math.round((performance.timeOrigin + performance.now()) * 1000);
}

function currentVideoProfile() {
  if (state.useConfiguredVideoSettings) {
    return configuredVideoProfile();
  }
  return videoProfileById(state.videoProfile);
}

function configuredVideoProfile(): VideoProfile {
  const { videoWidth: width, videoHeight: height, videoFps: fps, videoBitrateKbps } = connectionConfig;
  return {
    id: state.videoProfile,
    label: `${width}×${height} ${fps}fps ${(videoBitrateKbps / 1000).toFixed(videoBitrateKbps % 1000 === 0 ? 0 : 1)}Mbps`,
    width,
    height,
    fps,
    bitrateBps: videoBitrateKbps * 1_000,
  };
}

function advertisedVideoProfiles() {
  const profiles = [...VIDEO_PROFILES, configuredVideoProfile()];
  return profiles.filter(
    (profile, index) =>
      profiles.findIndex(
        (candidate) =>
          candidate.width === profile.width &&
          candidate.height === profile.height &&
          candidate.fps === profile.fps &&
          candidate.bitrateBps === profile.bitrateBps,
      ) === index,
  );
}

function applyServerVideoProfilePolicy() {
  const allowed = state.session?.selected.allowed_video_profiles ?? [];
  if (!allowed.length) {
    log("服务端未返回视频 profile 白名单，继续使用当前本地配置。");
    return;
  }
  const permitted = VIDEO_PROFILES.filter((profile) =>
    allowed.some(
      (limit) =>
        limit.codec.toLowerCase() === VIDEO_CODEC &&
        profile.width <= limit.width &&
        profile.height <= limit.height &&
        profile.fps <= limit.fps &&
        profile.bitrateBps <= limit.bitrate_bps,
    ),
  );
  if (!permitted.length) {
    throw new Error("服务端允许的 profile 不受当前 Web Demo 支持");
  }
  const configured = configuredVideoProfile();
  const configuredAllowed = allowed.some(
    (limit) =>
      limit.codec.toLowerCase() === VIDEO_CODEC &&
      configured.width <= limit.width &&
      configured.height <= limit.height &&
      configured.fps <= limit.fps &&
      configured.bitrateBps <= limit.bitrate_bps,
  );
  if (configuredAllowed) {
    return;
  }
  // VIDEO_PROFILES are ordered from highest to lowest quality. Pick the
  // highest locally supported profile that fits the server ceiling.
  const fallback = permitted[0];
  state.videoProfile = fallback.id;
  state.useConfiguredVideoSettings = false;
  log(`服务端 profile 策略限制为 ${fallback.label} 或更低，已应用该上限。`);
}

function videoProfileById(id: VideoProfileId) {
  return VIDEO_PROFILES.find((profile) => profile.id === id) ?? VIDEO_PROFILES[1];
}

function videoProfileIndex(id: VideoProfileId) {
  return VIDEO_PROFILES.findIndex((profile) => profile.id === id);
}

function selectedTrackEntry() {
  return state.availableTracks.find((track) => track.track === state.selectedTrack);
}

function namespacePath(namespace: { tenant_id: string; room_id: string; publisher_id: string } | undefined) {
  return namespace
    ? `tenant/${namespace.tenant_id}/room/${namespace.room_id}/publisher/${namespace.publisher_id}`
    : undefined;
}

function log(message: string) {
  state.logs.unshift(`[${new Date().toLocaleTimeString()}] ${message}`);
  state.logs = state.logs.slice(0, 80);
  render();
}

function debugMedia(message: string) {
  log(message);
  console.debug(`[MoqCast media] ${message}`);
}

function shouldDebugMedia(sequence: number, interval: number) {
  return sequence < 5 || sequence % interval === 0;
}

function hexPrefix(bytes: Uint8Array, length = MEDIA_DEBUG_PREFIX_LEN) {
  return Array.from(bytes.slice(0, length))
    .map((byte) => byte.toString(16).padStart(2, "0"))
    .join(" ");
}

function mediaObjectDebugSummary(object: ReturnType<typeof decodeMoqtSubgroup>) {
  return `kind=${object.payloadKind} priority=${object.priority} seq=${object.sequence} capture=${object.captureTimestampUs} encode=${object.encodeTimestampUs} send=${object.sendTimestampUs} relay_ingest=${object.relayIngestTimestampUs} relay_fanout=${object.relayFanoutTimestampUs} dur=${object.durationUs ?? "none"} bytes=${object.payloadLen} prefix=${hexPrefix(object.payload)}`;
}

function makeMetricsSample(): MetricsSample {
  return {
    at: performance.now(),
    encodedVideoObjects: 0,
    sentBytes: 0,
    receivedBytes: 0,
    decodedFrames: 0,
    paintedFrames: 0,
  };
}

function resetReceiveMetrics() {
  state.receivedObjects = 0;
  state.receivedBytes = 0;
  state.receiveBufferedBytes = 0;
  state.decodedFrames = 0;
  state.paintedFrames = 0;
  state.decodeErrors = 0;
  state.audioDecodeErrors = 0;
  state.receivedAudioObjects = 0;
  state.receivedAudioBytes = 0;
  state.decodedAudioFrames = 0;
  state.playedAudioFrames = 0;
  state.audioJitterStats = { queuedFrames: 0, renderedFrames: 0, underflowFrames: 0, droppedFrames: 0 };
  state.lastReportedAudioJitterUnderflowFrames = 0;
  state.lastReportedAudioJitterDroppedFrames = 0;
  state.lastAudioConfig = undefined;
  state.audioJitterNode?.port.postMessage({ type: "reset" });
  state.waitingForKeyframe = true;
  state.firstFrameMs = undefined;
  state.lastLatencyMs = undefined;
  state.lastReceiveLatencyMs = undefined;
  state.lastReceiveToDecodeMs = undefined;
  state.lastDecodeLatencyMs = undefined;
  state.lastPaintLatencyMs = undefined;
  state.lastDecodeToPaintMs = undefined;
  state.lastAudioPlayoutLatencyMs = undefined;
  state.lastAudioCaptureTimestampUs = undefined;
  state.avSyncSkewMs = undefined;
  state.avSyncCorrections = 0;
  state.lastAvSyncCorrectionAt = undefined;
  state.videoTimingsByPresentationTimestamp.clear();
  try {
    state.videoDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }
  state.videoDecoder = undefined;
  try {
    state.audioDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }
  state.audioDecoder = undefined;
  state.audioDecoderConfig = undefined;
  state.lastVideoSequence = -1n;
  state.latestRemoteFrameTiming = undefined;
  state.lastReceivedTrack = undefined;
  latestRemoteFrame?.close();
  latestRemoteFrame = undefined;
  const canvas = document.querySelector<HTMLCanvasElement>("#remoteCanvas");
  const context = canvas?.getContext("2d");
  if (canvas && context) {
    context.clearRect(0, 0, canvas.width, canvas.height);
  }
}

function updateDerivedMetrics() {
  const now = performance.now();
  const elapsedSeconds = (now - state.metricsSample.at) / 1000;
  if (elapsedSeconds < 1) {
    return;
  }

  state.derived = {
    encodeFps: (state.encodedVideoObjects - state.metricsSample.encodedVideoObjects) / elapsedSeconds,
    sendKbps: ((state.sentBytes - state.metricsSample.sentBytes) * 8) / elapsedSeconds / 1000,
    receiveKbps: ((state.receivedBytes - state.metricsSample.receivedBytes) * 8) / elapsedSeconds / 1000,
    decodeFps: (state.decodedFrames - state.metricsSample.decodedFrames) / elapsedSeconds,
    paintFps: (state.paintedFrames - state.metricsSample.paintedFrames) / elapsedSeconds,
  };
  state.metricsSample = {
    at: now,
    encodedVideoObjects: state.encodedVideoObjects,
    sentBytes: state.sentBytes,
    receivedBytes: state.receivedBytes,
    decodedFrames: state.decodedFrames,
    paintedFrames: state.paintedFrames,
  };
}

async function fetchRelayStats() {
  if (!connectionConfig.relayStatsUrl) {
    state.relayStats = undefined;
    state.relayStatsError = undefined;
    updateRelayStats();
    return;
  }
  try {
    const response = await fetch(connectionConfig.relayStatsUrl, { cache: "no-store" });
    if (!response.ok) {
      throw new Error(`stats request failed: ${response.status}`);
    }
    state.relayStats = (await response.json()) as RelayStatsResponse;
    state.relayStatsError = undefined;
  } catch (error) {
    state.relayStatsError = String(error);
  }
  updateRelayStats();
}

function currentUserId() {
  return connectionConfig.userId;
}

async function startPreview() {
  state.clientState = "signaling";
  render();

  if (state.localStream && state.localStreamSource !== connectionConfig.publishSource) {
    releaseLocalStream();
  }
  if (state.localStream) {
    state.clientState = "idle";
    render();
    return;
  }

  state.localStream =
    connectionConfig.publishSource === "screen"
      ? await captureScreenStream()
      : await captureCameraStream();
  state.localStreamSource = connectionConfig.publishSource;

  state.clientState = "idle";
  log(
    connectionConfig.publishSource === "screen"
      ? "已获取屏幕画面和麦克风。"
      : "已获取本地摄像头和麦克风。",
  );
}

async function captureCameraStream() {
  return navigator.mediaDevices.getUserMedia({
    video: {
      width: { ideal: currentVideoProfile().width },
      height: { ideal: currentVideoProfile().height },
      frameRate: { ideal: currentVideoProfile().fps, max: currentVideoProfile().fps },
    },
    audio: {
      channelCount: { ideal: 2 },
      sampleRate: { ideal: 48000 },
      echoCancellation: true,
      noiseSuppression: true,
    },
  });
}

async function captureScreenStream() {
  if (!navigator.mediaDevices.getDisplayMedia) {
    throw new Error("当前浏览器不支持屏幕共享");
  }
  const videoProfile = currentVideoProfile();
  const displayStream = await navigator.mediaDevices.getDisplayMedia({
    video: {
      width: { ideal: videoProfile.width },
      height: { ideal: videoProfile.height },
      frameRate: { ideal: videoProfile.fps, max: videoProfile.fps },
    },
    audio: false,
  });
  const stream = new MediaStream(displayStream.getVideoTracks());
  const screenTrack = stream.getVideoTracks()[0];
  screenTrack?.addEventListener("ended", () => {
    log("屏幕共享已停止。");
    if (state.clientState === "publishing") {
      void stopMediaPipeline(true).catch((error) => log(`停止失败：${String(error)}`));
    } else {
      releaseLocalStream();
      render();
    }
  });
  try {
    const micStream = await navigator.mediaDevices.getUserMedia({
      video: false,
      audio: {
        channelCount: { ideal: 2 },
        sampleRate: { ideal: 48000 },
        echoCancellation: true,
        noiseSuppression: true,
      },
    });
    micStream.getAudioTracks().forEach((track) => stream.addTrack(track));
  } catch (error) {
    log(`麦克风获取失败，继续仅发布屏幕画面：${String(error)}`);
  }
  return stream;
}

function releaseLocalStream() {
  state.localStream?.getTracks().forEach((track) => track.stop());
  state.localStream = undefined;
  state.localStreamSource = undefined;
  const preview = document.querySelector<HTMLVideoElement>("#localPreview");
  if (preview) {
    preview.srcObject = null;
  }
}

async function createSession(role: "publisher" | "subscriber") {
  state.clientState = "signaling";
  render();
  const videoProfile = currentVideoProfile();
  const selectedTrack = role === "subscriber" ? selectedTrackEntry() : undefined;

  state.session = await browserClient.createSession({
    role,
    ...connectionNamespace(),
    user_id: currentUserId(),
    // A subscriber may create its session before the signaling room snapshot
    // arrives. Keep the explicitly configured publisher as the fallback so
    // automated clients and fast joins do not accidentally target themselves.
    target_publisher_id:
      role === "subscriber"
        ? selectedTrack?.namespace.publisher_id ?? connectionConfig.targetPublisherId
        : undefined,
    capabilities: {
      transports: ["webtransport"],
      moq_draft: MOQ_DRAFT_VERSION,
      object_formats: [ENCODED_FRAME_OBJECT_FORMAT],
      media_protocols: ["moqt"],
      video_codecs: advertisedVideoProfiles().map((profile) => ({
        codec: VIDEO_CODEC,
        width: profile.width,
        height: profile.height,
        fps: profile.fps,
        bitrate_bps: profile.bitrateBps,
      })),
      audio_codecs: [
        {
          codec: AUDIO_CODEC,
          sample_rate: AUDIO_SAMPLE_RATE,
          channels: AUDIO_CHANNELS,
        },
      ],
      tracks:
        role === "publisher"
          ? ["camera/main/video", "microphone/main/audio"]
          : [],
    },
  });
  const negotiatedMediaProtocol =
    state.session.selected.media_protocol ??
    (state.session.selected as { mediaProtocol?: string }).mediaProtocol ??
    "moqt";
  if (negotiatedMediaProtocol !== "moqt") {
    throw new Error(
      `服务端协商了 ${negotiatedMediaProtocol}，但当前 Web 播放器只实现 MOQT。`,
    );
  }
  if (state.session.selected.media_protocol === undefined) {
    state.session.selected.media_protocol = "moqt";
  }
  state.sessionRole = role;
  if (role === "publisher") {
    applyServerVideoProfilePolicy();
  }
  log(
    `信令 session 创建成功：${state.session.session_id}，媒体端点 ${state.session.endpoint}`,
  );

  connectSignalingSocket();
  return state.session;
}

function connectSignalingSocket() {
  state.socket?.close();
  if (!state.session) {
    return;
  }
  const socket = browserClient.connectSignalingSocket(state.session);
  state.socket = socket;

  socket.addEventListener("open", () => {
    log("WebSocket 信令已连接。");
    if (state.sessionRole === "publisher") {
      announcePublishedTracks();
    } else if (state.sessionRole === "subscriber") {
      requestKeyframe("subscriber_join");
    }
  });
  socket.addEventListener("message", (event) => {
    log(`信令事件：${event.data}`);
    handleSignalingEvent(event.data);
  });
  socket.addEventListener("close", () => {
    log("WebSocket 信令已关闭。");
  });
  socket.addEventListener("error", () => {
    log("WebSocket 信令出错。");
  });
}

async function closeSignalingSession() {
  const session = state.session;
  if (!session) {
    return;
  }
  try {
    const response = await browserClient.closeSession(session);
    if (!response.ok && response.status !== 404) {
      log(`信令 session 关闭失败：${response.status}`);
    }
  } catch (error) {
    log(`信令 session 关闭请求失败：${String(error)}`);
  } finally {
    state.session = undefined;
    state.sessionRole = undefined;
  }
}

function sendSignalingEvent(event: unknown) {
  return browserClient.sendSignalingEvent(state.socket, event);
}

function maybeSendPublisherTelemetry() {
  if (state.sessionRole !== "publisher" || state.clientState !== "publishing") {
    return;
  }
  const socket = state.socket;
  if (!socket || socket.readyState !== WebSocket.OPEN) {
    return;
  }
  const now = performance.now();
  if (state.lastTelemetryReportAt && now - state.lastTelemetryReportAt < 10_000) {
    return;
  }
  state.lastTelemetryReportAt = now;
  state.telemetryReportsSent += 1;
  const relayPressure = relayPressureForSelectedTrack();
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
    healthy_recovery_age_ms: state.healthyRecoverySince
      ? Math.round(now - state.healthyRecoverySince)
      : undefined,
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
  sendSignalingEvent(report);
}

function announcePublishedTracks() {
  const videoProfile = currentVideoProfile();
  const tracks: TrackCatalogEntry[] = [
    {
      namespace: state.session?.namespace ?? {
        ...connectionNamespace(),
        publisher_id: currentUserId(),
      },
      track: "camera/main/video",
      kind: "video",
      codec: VIDEO_CODEC,
      width: videoProfile.width,
      height: videoProfile.height,
      fps: videoProfile.fps,
      bitrate_bps: videoProfile.bitrateBps,
    },
    {
      namespace: state.session?.namespace ?? {
        ...connectionNamespace(),
        publisher_id: currentUserId(),
      },
      track: "microphone/main/audio",
      kind: "audio",
      codec: AUDIO_CODEC,
    },
  ];
  for (const track of tracks) {
    sendSignalingEvent({
      type: "track.published",
      track,
    });
  }
  log("已广播发布 track catalog。");
}

function announceUnpublishedTracks() {
  if (state.sessionRole !== "publisher" || !state.session) {
    return;
  }
  const namespace = state.session.namespace;
  const tracks: TrackCatalogEntry[] = [
    {
      namespace,
      track: "camera/main/video",
      kind: "video",
      codec: VIDEO_CODEC,
    },
    {
      namespace,
      track: "microphone/main/audio",
      kind: "audio",
      codec: AUDIO_CODEC,
    },
  ];
  for (const track of tracks) {
    sendSignalingEvent({
      type: "track.unpublished",
      track,
    });
  }
  log("已广播取消发布 track catalog。");
}

function closeSignalingSocket() {
  const socket = state.socket;
  if (!socket) {
    return;
  }
  if (state.sessionRole === "publisher" && socket.readyState === WebSocket.OPEN) {
    announceUnpublishedTracks();
  }
  socket.close();
  state.socket = undefined;
}

function handleSignalingEvent(data: string) {
  try {
    const event = JSON.parse(data) as MoqCastSignalingEvent;
    if (event.type === "room.snapshot") {
      state.availableTracks = event.tracks.filter((track) => track.kind === "video");
      if (state.availableTracks[0]) {
        state.selectedTrack = state.availableTracks[0].track;
      }
      render();
      return;
    }
    if (event.type === "track.published" && event.track.kind === "video") {
      const exists = state.availableTracks.some((track) => track.track === event.track.track);
      if (!exists) {
        state.availableTracks = [...state.availableTracks, event.track];
      }
      state.selectedTrack = event.track.track;
      render();
      return;
    }
    if (event.type === "track.unpublished" && event.track.kind === "video") {
      state.availableTracks = state.availableTracks.filter(
        (track) => track.track !== event.track.track,
      );
      if (state.selectedTrack === event.track.track) {
        state.selectedTrack = state.availableTracks[0]?.track ?? "camera/main/video";
      }
      render();
      return;
    }
    if (event.type === "session.closed") {
      log(`信令 session 已关闭：${event.session_id} (${event.role})`);
      return;
    }
    if (event.type === "video.keyframe.request") {
      if (state.clientState === "publishing") {
        const now = performance.now();
        if (state.lastKeyframeRequestAt === undefined || now - state.lastKeyframeRequestAt >= KEYFRAME_REQUEST_HOLD_MS) {
          state.forceNextKeyframe = true;
          state.lastKeyframeRequestAt = now;
        }
        state.keyframeRequestsReceived += 1;
        log(`收到关键帧请求：${event.track} (${event.reason})，下一帧将强制关键帧。`);
        scheduleMetricsRender();
      }
      return;
    }
    if (event.type === "subscriber.qoe.report") {
      handleQoeReport(event);
      return;
    }
    if (event.type === "publisher.adaptation.request") {
      handleAdaptationRequest(event);
      return;
    }
  } catch {
    // Echoed dev messages may not be signaling JSON.
  }
}

function isIncompleteMoqtFrameError(error: unknown) {
  const message = String(error);
  return (
    message.includes("truncated MOQT varint") ||
    message.includes("incomplete MOQT subgroup") ||
    message.includes("incomplete MOQT FETCH payload")
  );
}

function consumeDecodedMediaObject(
  header: ReturnType<typeof decodeMoqtSubgroupPrefix>["object"],
  consumed: number,
  receivedAtMs: number,
) {
  if (header.trackAlias !== undefined && header.trackAlias !== state.moqtSubscribedAlias) {
    return;
  }
  state.receivedObjects += 1;
  state.receivedBytes += consumed;
  state.lastReceivedTrack = state.selectedTrack;
  state.lastLatencyMs = latencySinceCaptureMs(header.captureTimestampUs, receivedAtMs);
  decodeMediaObject(header, receivedAtMs);
}

function encodeAudioPayload(chunk: EncodedAudioChunk, config: AudioCodecConfig) {
  const chunkBytes = new Uint8Array(chunk.byteLength);
  chunk.copyTo(chunkBytes);
  const payload = new Uint8Array(AUDIO_PAYLOAD_CONFIG_LEN + chunkBytes.byteLength);
  const view = new DataView(payload.buffer);
  view.setUint8(0, 0x4d);
  view.setUint8(1, 0x43);
  view.setUint8(2, 0x41);
  view.setUint8(3, 0x31);
  view.setUint16(4, config.sampleRate, false);
  view.setUint8(6, config.numberOfChannels);
  view.setUint8(7, 0);
  payload.set(chunkBytes, AUDIO_PAYLOAD_CONFIG_LEN);
  return payload;
}

function decodeAudioPayload(payload: Uint8Array) {
  if (payload.byteLength < AUDIO_PAYLOAD_CONFIG_LEN) {
    throw new Error("audio payload too short");
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  if (
    view.getUint8(0) !== 0x4d ||
    view.getUint8(1) !== 0x43 ||
    view.getUint8(2) !== 0x41 ||
    view.getUint8(3) !== 0x31
  ) {
    throw new Error("invalid audio payload config");
  }
  return {
    config: {
      codec: AUDIO_CODEC,
      sampleRate: view.getUint16(4, false),
      numberOfChannels: view.getUint8(6),
    },
    chunk: payload.slice(AUDIO_PAYLOAD_CONFIG_LEN),
  };
}

async function connectPublisherTransport() {
  const session = state.session;
  if (!session) {
    throw new Error("missing session");
  }
  const endpoint = session.endpoint;
  if (!endpoint) {
    throw new Error("missing media endpoint");
  }
  if (!("WebTransport" in window)) {
    throw new Error("当前浏览器缺少 WebTransport");
  }

  state.mediaTransport?.close();

  const transport = new WebTransport(
    `${endpoint}?token=${encodeURIComponent(session.token)}`,
    makeMediaTransportOptions(session),
  );
  state.mediaTransport = transport;
  await transport.ready;
  const control = await initializeMoqtSession(transport);
  state.moqtControlWriter = control.writer;
  state.moqtControlReader = control.reader;
  state.moqtPublishedTracks.clear();
  state.moqtPublishRequests.clear();
  state.moqtSentSubgroupStreams.clear();
  state.moqtNextRequestId = 0;
  updateMediaTransportStats(transport);
  void readIncomingDatagrams(transport).catch((error) => log(`发布 datagram 接收循环退出：${String(error)}`));
  log("WebTransport 已连接，等待每条 track 的 MOQT PUBLISH。");

  transport.closed
    .then(() => handleTransportClosed(transport, "WebTransport 已关闭。"))
    .catch((error) => handleTransportClosed(transport, `WebTransport 异常关闭：${String(error)}`));
}

async function connectSubscriberTransport() {
  const session = state.session;
  if (!session) {
    throw new Error("missing session");
  }
  const endpoint = session.endpoint;
  if (!endpoint) {
    throw new Error("missing media endpoint");
  }
  if (!("WebTransport" in window)) {
    throw new Error("当前浏览器缺少 WebTransport");
  }

  const generation = ++state.subscriberTransportGeneration;
  state.mediaTransport?.close();
  const transport = new WebTransport(
    `${endpoint}?role=subscriber&token=${encodeURIComponent(session.token)}`,
    makeMediaTransportOptions(session),
  );
  state.mediaTransport = transport;
  await transport.ready;
  const control = await initializeMoqtSession(transport);
  if (generation !== state.subscriberTransportGeneration) {
    transport.close();
    return;
  }
  state.moqtControlWriter = control.writer;
  state.moqtControlReader = control.reader;
  state.moqtNextRequestId = 0;
  const request = await transport.createBidirectionalStream();
  const writer = request.writable.getWriter();
  const subscribeRequestId = nextMoqtRequestId();
  await writer.write(encodeRequest(MOQ_SUBSCRIBE, subscribeRequestId, session.namespace, state.selectedTrack));
  await writer.close();
  state.moqtSubscribedAlias = await readSubscribeOk(request.readable);
  if (generation !== state.subscriberTransportGeneration) {
    transport.close();
    return;
  }
  log(`WebTransport 观看连接已建立，MOQT SUBSCRIBE 已确认（alias=${state.moqtSubscribedAlias}）。`);
  updateMediaTransportStats(transport);

  void readIncomingStreams(transport, generation).catch((error) => {
    if (generation === state.subscriberTransportGeneration) {
      log(`观看接收循环退出：${String(error)}`);
      scheduleSubscriberReconnect();
    }
  });
  void readIncomingDatagrams(transport).catch((error) => log(`观看 datagram 接收循环退出：${String(error)}`));
  void requestJoiningFetch(transport, nextMoqtRequestId(), subscribeRequestId).catch((error) => {
    if (generation === state.subscriberTransportGeneration) {
      // A just-created live track can legitimately have no cached group yet.
      // Its SUBSCRIBE remains valid and will receive the first new keyframe.
      log(`首帧 joining FETCH 未命中：${String(error)}`);
    }
  });
  transport.closed
    .then(() => handleTransportClosed(transport, "观看 WebTransport 已关闭。"))
    .catch((error) =>
      handleTransportClosed(transport, `观看 WebTransport 异常关闭：${String(error)}`),
    );
}

function scheduleSubscriberReconnect() {
  if (state.sessionRole !== "subscriber") {
    return;
  }
  if (state.clientState !== "subscribing" && state.clientState !== "connecting_media") {
    return;
  }
  if (state.subscriberReconnectTimer !== undefined) {
    return;
  }
  state.clientState = "reconnecting";
  render();
  state.subscriberReconnectTimer = window.setTimeout(() => {
    state.subscriberReconnectTimer = undefined;
    if (state.sessionRole !== "subscriber") {
      return;
    }
    if (state.clientState !== "reconnecting") {
      return;
    }
    state.clientState = "connecting_media";
    render();
    void connectSubscriberTransport().then(() => {
      if (state.clientState === "connecting_media") {
        state.clientState = "subscribing";
        render();
      }
    }).catch((error) => {
      log(`观看重连失败：${String(error)}`);
      scheduleSubscriberReconnect();
    });
  }, 1000);
}

function handleTransportClosed(transport: WebTransport, message: string) {
  log(message);
  if (state.mediaTransport !== transport) {
    return;
  }
  state.mediaTransport = undefined;
  state.mediaTransportStats = undefined;
  state.moqtControlWriter = undefined;
  state.moqtControlReader?.releaseLock();
  state.moqtControlReader = undefined;
  state.moqtSubscribedAlias = undefined;
  if (state.clientState === "reconnecting") {
    return;
  }
  if (state.clientState === "publishing" || state.clientState === "subscribing") {
    state.clientState = "closed";
    render();
  }
}

function nextMoqtRequestId() {
  const requestId = state.moqtNextRequestId;
  if (!Number.isSafeInteger(requestId) || requestId > Number.MAX_SAFE_INTEGER - 2) {
    throw new Error("MOQT Request ID exhausted");
  }
  state.moqtNextRequestId += 2;
  return requestId;
}

async function readIncomingStreams(transport: WebTransport, generation: number) {
  const incoming = transport.incomingUnidirectionalStreams.getReader();
  try {
    while (
      generation === state.subscriberTransportGeneration &&
      (state.clientState === "subscribing" || state.clientState === "connecting_media" || state.clientState === "reconnecting")
    ) {
      const { done, value } = await incoming.read();
      if (done) break;
      log("收到 Relay 下发的 unidirectional stream。");
      void readObjectStream(value, generation).catch((error) => {
        if (generation === state.subscriberTransportGeneration) {
          log(`观看 stream 读取失败：${String(error)}`);
          if (!isStreamResetError(error)) {
            requestKeyframe("stream_read_error");
          }
        }
      });
    }
  } finally {
    incoming.releaseLock();
  }
}

function isStreamResetError(error: unknown) {
  return String(error).includes("RESET_STREAM");
}

async function readIncomingDatagrams(transport: WebTransport) {
  const reader = transport.datagrams.readable.getReader();
  try {
    while (state.clientState === "subscribing" || state.clientState === "connecting_media" || state.clientState === "publishing") {
      const { done, value } = await reader.read();
      if (done) break;
      const object = decodeMoqtObjectDatagram(new Uint8Array(value));
      if (object.trackAlias !== state.moqtSubscribedAlias) continue;
      state.receivedObjects += 1;
      state.receivedBytes += value.byteLength;
      state.lastReceivedTrack = state.selectedTrack;
      const receivedAtMs = performance.now() + performance.timeOrigin;
      state.lastLatencyMs = latencySinceCaptureMs(object.captureTimestampUs, receivedAtMs);
      decodeMediaObject(object, receivedAtMs);
      scheduleMetricsRender();
    }
  } finally {
    reader.releaseLock();
  }
}

async function readObjectStream(stream: ReadableStream<Uint8Array>, generation: number) {
  const reader = stream.getReader();
  let buffer: Uint8Array<ArrayBufferLike> = new Uint8Array(0);
  let streamType: bigint | undefined;
  let fetchHeaderConsumed = false;

  while (
    generation === state.subscriberTransportGeneration &&
    (state.clientState === "subscribing" || state.clientState === "connecting_media" || state.clientState === "reconnecting")
  ) {
    const { done, value } = await reader.read();
    if (done) {
      if (buffer.byteLength) {
        const receivedAtMs = performance.now() + performance.timeOrigin;
        try {
          if (streamType === BigInt(MOQ_FETCH_HEADER) || readVarint(buffer, 0).value === BigInt(MOQ_FETCH_HEADER)) {
            if (!fetchHeaderConsumed) {
              const headerCursor = readVarint(buffer, 0);
              const requestIdCursor = readVarint(buffer, headerCursor.offset);
              buffer = buffer.slice(requestIdCursor.offset);
              state.receiveBufferedBytes = buffer.byteLength;
              fetchHeaderConsumed = true;
            }
            while (buffer.byteLength > 0) {
              const decoded = decodeMoqtFetchObjectPrefix(new Uint8Array(buffer));
              buffer = buffer.slice(decoded.consumed);
              state.receiveBufferedBytes = buffer.byteLength;
              consumeDecodedMediaObject(decoded.object, decoded.consumed, receivedAtMs);
            }
          } else {
            while (buffer.byteLength > 0) {
              const decoded = decodeMoqtSubgroupPrefix(new Uint8Array(buffer));
              buffer = buffer.slice(decoded.consumed);
              state.receiveBufferedBytes = buffer.byteLength;
              consumeDecodedMediaObject(decoded.object, decoded.consumed, receivedAtMs);
            }
          }
        } catch (error) {
          if (!isIncompleteMoqtFrameError(error)) throw error;
        }
      }
      scheduleMetricsRender();
      break;
    }
    buffer = appendBytes(buffer, new Uint8Array(value));
    state.receiveBufferedBytes = buffer.byteLength;
    if (streamType === undefined && buffer.byteLength > 0) {
      try {
        streamType = readVarint(buffer, 0).value;
      } catch {
        continue;
      }
    }
    if (streamType === BigInt(MOQ_FETCH_HEADER)) {
      if (!fetchHeaderConsumed) {
        try {
          const headerCursor = readVarint(buffer, 0);
          const requestIdCursor = readVarint(buffer, headerCursor.offset);
          buffer = buffer.slice(requestIdCursor.offset);
          state.receiveBufferedBytes = buffer.byteLength;
          fetchHeaderConsumed = true;
        } catch (error) {
          if (isIncompleteMoqtFrameError(error)) {
            continue;
          }
          throw error;
        }
      }
      while (buffer.byteLength > 0) {
        let decoded: ReturnType<typeof decodeMoqtFetchObjectPrefix>;
        try {
          decoded = decodeMoqtFetchObjectPrefix(new Uint8Array(buffer));
        } catch (error) {
          if (isIncompleteMoqtFrameError(error)) break;
          throw error;
        }
        buffer = buffer.slice(decoded.consumed);
        state.receiveBufferedBytes = buffer.byteLength;
        const receivedAtMs = performance.now() + performance.timeOrigin;
        consumeDecodedMediaObject(decoded.object, decoded.consumed, receivedAtMs);
        scheduleMetricsRender();
      }
      continue;
    }
    while (buffer.byteLength > 0) {
      let decoded: ReturnType<typeof decodeMoqtSubgroupPrefix>;
      try {
        decoded = decodeMoqtSubgroupPrefix(new Uint8Array(buffer));
      } catch (error) {
        if (isIncompleteMoqtFrameError(error)) break;
        throw error;
      }
      buffer = buffer.slice(decoded.consumed);
      state.receiveBufferedBytes = buffer.byteLength;
      const receivedAtMs = performance.now() + performance.timeOrigin;
      consumeDecodedMediaObject(decoded.object, decoded.consumed, receivedAtMs);
      scheduleMetricsRender();
    }
  }
  reader.releaseLock();
}

function latencySinceCaptureMs(captureTimestampUs: number, nowMs = performance.now() + performance.timeOrigin) {
  return Math.max(0, Math.round(nowMs - captureTimestampUs / 1000));
}

function decodeMediaObject(object: ReturnType<typeof decodeMoqtSubgroup>, receivedAtMs: number) {
  if (object.payloadKind === "encoded_video_chunk") {
    decodeVideoObject(object, receivedAtMs);
    return;
  }
  if (object.payloadKind === "encoded_audio_batch") {
    state.receivedAudioObjects += 1;
    state.receivedAudioBytes += object.payloadLen;
    decodeAudioObject(object);
  }
}

function ensureVideoDecoder() {
  if (state.videoDecoder) {
    return state.videoDecoder;
  }
  if (!("VideoDecoder" in window)) {
    throw new Error("当前浏览器缺少 VideoDecoder");
  }

  const decoder = new VideoDecoder({
    output: (frame) => {
      const timing = state.videoTimingsByPresentationTimestamp.get(frame.timestamp);
      state.videoTimingsByPresentationTimestamp.delete(frame.timestamp);
      const decodedAtMs = performance.now() + performance.timeOrigin;
      state.latestRemoteFrameTiming = timing
        ? { ...timing, decodedAtMs }
        : undefined;
      if (timing) {
        state.lastDecodeLatencyMs = latencySinceCaptureMs(timing.captureTimestampUs, decodedAtMs);
      }
      latestRemoteFrame?.close();
      latestRemoteFrame = frame;
      state.decodedFrames += 1;
      if (state.firstFrameMs === undefined && state.subscribeStartedAt !== undefined) {
        state.firstFrameMs = Math.round(performance.now() - state.subscribeStartedAt);
      }
      scheduleRemotePaint();
      scheduleMetricsRender();
    },
    error: (error) => {
      state.decodeErrors += 1;
      state.waitingForKeyframe = true;
      requestKeyframe("decoder_error");
      try {
        state.videoDecoder?.close();
      } catch {
        // Decoder may already be closed by the browser after an error.
      }
      state.videoDecoder = undefined;
      log(`VideoDecoder 错误：${error.message}；last=${state.lastVideoDebug ?? "none"}`);
    },
  });

  decoder.configure({
    codec: VIDEO_CODEC,
    codedWidth: VIDEO_WIDTH,
    codedHeight: VIDEO_HEIGHT,
    optimizeForLatency: true,
  });
  state.videoDecoder = decoder;
  debugMedia(`VideoDecoder configured codec=${VIDEO_CODEC} ${VIDEO_WIDTH}x${VIDEO_HEIGHT}`);
  return decoder;
}

function ensureAudioDecoder(config: AudioCodecConfig) {
  if (
    state.audioDecoder &&
    state.audioDecoderConfig?.sampleRate === config.sampleRate &&
    state.audioDecoderConfig?.numberOfChannels === config.numberOfChannels
  ) {
    return state.audioDecoder;
  }
  if (!("AudioDecoder" in window)) {
    throw new Error("当前浏览器缺少 AudioDecoder");
  }
  try {
    state.audioDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }

  const decoder = new AudioDecoder({
    output: (audioData) => {
      state.decodedAudioFrames += 1;
      playDecodedAudio(audioData);
      scheduleMetricsRender();
    },
    error: (error) => {
      state.audioDecodeErrors += 1;
      try {
        state.audioDecoder?.close();
      } catch {
        // Decoder may already be closed by the browser after an error.
      }
      state.audioDecoder = undefined;
      log(`AudioDecoder 错误：${error.message}；last=${state.lastAudioDebug ?? "none"}`);
    },
  });

  decoder.configure({
    codec: config.codec,
    sampleRate: config.sampleRate,
    numberOfChannels: config.numberOfChannels,
  });
  state.audioDecoder = decoder;
  state.audioDecoderConfig = config;
  debugMedia(`AudioDecoder configured codec=${config.codec} rate=${config.sampleRate} channels=${config.numberOfChannels}`);
  return decoder;
}

function decodeAudioObject(object: ReturnType<typeof decodeMoqtSubgroup>) {
  try {
    const { config, chunk } = decodeAudioPayload(object.payload);
    state.lastAudioConfig = `${config.sampleRate} Hz / ${config.numberOfChannels} ch`;
    state.lastAudioDebug = `${mediaObjectDebugSummary(object)} audio_config=${config.sampleRate}/${config.numberOfChannels} chunk_bytes=${chunk.byteLength} chunk_prefix=${hexPrefix(chunk)}`;
    if (shouldDebugMedia(object.sequence, AUDIO_DEBUG_LOG_INTERVAL)) {
      debugMedia(`音频 decode input：${state.lastAudioDebug}`);
    }
    const decoder = ensureAudioDecoder(config);
    // Keep the source capture time as the WebCodecs timestamp.  Sequence based
    // timestamps cannot be compared with the video object lifecycle timing,
    // which made A/V skew invisible to the player.
    decoder.decode(
      new EncodedAudioChunk({
        type: "key",
        timestamp: Number(object.captureTimestampUs),
        duration: object.durationUs,
        data: chunk,
      }),
    );
  } catch (error) {
    state.audioDecodeErrors += 1;
    log(`音频 object 解码失败：${String(error)}；last=${state.lastAudioDebug ?? mediaObjectDebugSummary(object)}`);
  }
}

function ensureAudioContext() {
  if (!state.audioContext) {
    state.audioContext = new AudioContext({
      latencyHint: "interactive",
    });
    state.audioContext.addEventListener("statechange", () => {
      state.audioContextState = state.audioContext?.state ?? "none";
      scheduleMetricsRender();
    });
    state.audioGain = state.audioContext.createGain();
    state.audioGain.gain.value = 0.85;
    state.audioGain.connect(state.audioContext.destination);
    state.audioPlayheadTime = state.audioContext.currentTime + 0.04;
    void initializeAudioJitterBuffer(state.audioContext);
  }
  state.audioContextState = state.audioContext.state;
  return state.audioContext;
}

async function initializeAudioJitterBuffer(audioContext: AudioContext) {
  if (!audioContext.audioWorklet) {
    state.audioJitterState = "unsupported";
    return;
  }
  state.audioJitterState = "initializing";
  try {
    await audioContext.audioWorklet.addModule("/audio-jitter-worklet.js");
    if (state.audioContext !== audioContext) return;
    const node = new AudioWorkletNode(audioContext, "moqcast-audio-jitter", {
      outputChannelCount: [2],
    });
    node.port.onmessage = ({ data }) => {
      if (data.type !== "stats") return;
      state.audioJitterStats = {
        queuedFrames: data.queued_frames ?? 0,
        renderedFrames: data.rendered_frames ?? 0,
        underflowFrames: data.underflow_frames ?? 0,
        droppedFrames: data.dropped_frames ?? 0,
      };
      scheduleMetricsRender();
    };
    node.connect(state.audioGain ?? audioContext.destination);
    state.audioJitterNode = node;
    state.audioJitterState = "active";
    log("AudioWorklet jitter buffer 已启用（40ms 起播 / 160ms 上限）。");
  } catch (error) {
    state.audioJitterState = "fallback";
    log(`AudioWorklet 不可用，回退 AudioBufferSourceNode：${String(error)}`);
  }
}

async function unlockAudioOutput() {
  const audioContext = ensureAudioContext();
  if (audioContext.state === "suspended") {
    await audioContext.resume();
  }
  state.audioContextState = audioContext.state;
  state.audioPlayheadTime = audioContext.currentTime + 0.04;
  scheduleMetricsRender();
}

function playDecodedAudio(audioData: AudioData) {
  const audioContext = ensureAudioContext();
  try {
    if (audioContext.state !== "running") {
      state.audioContextState = audioContext.state;
      return;
    }
    const captureTimestampUs = audioData.timestamp;
    state.lastAudioCaptureTimestampUs = captureTimestampUs;
    if (state.audioJitterNode) {
      const queuedMs = Math.round(
        (state.audioJitterStats.queuedFrames / audioContext.sampleRate) * 1000,
      );
      // The worklet starts at a 40 ms target and then consumes the queue in
      // real time. This is a conservative playout estimate, used for QoE and
      // A/V drift detection rather than a clock reset.
      state.lastAudioPlayoutLatencyMs = latencySinceCaptureMs(captureTimestampUs) + queuedMs;
      const channels = Array.from({ length: audioData.numberOfChannels }, (_, channel) => {
        const samples = new Float32Array(audioData.numberOfFrames);
        audioData.copyTo(samples, { planeIndex: channel, format: "f32-planar" });
        return samples.buffer;
      });
      state.audioJitterNode.port.postMessage(
        { type: "audio", sampleRate: audioData.sampleRate, channels },
        channels,
      );
      state.playedAudioFrames += 1;
      updateAvSyncSkew();
      return;
    }
    const buffer = audioContext.createBuffer(
      audioData.numberOfChannels,
      audioData.numberOfFrames,
      audioData.sampleRate,
    );
    for (let channel = 0; channel < audioData.numberOfChannels; channel += 1) {
      audioData.copyTo(buffer.getChannelData(channel), {
        planeIndex: channel,
        format: "f32-planar",
      });
    }

    const source = audioContext.createBufferSource();
    source.buffer = buffer;
    source.connect(state.audioGain ?? audioContext.destination);
    source.addEventListener("ended", () => {
      state.activeAudioSources.delete(source);
      scheduleMetricsRender();
    });
    state.activeAudioSources.add(source);

    const startAt = Math.max(
      audioContext.currentTime + 0.03,
      state.audioPlayheadTime ?? audioContext.currentTime,
    );
    source.start(startAt);
    state.audioPlayheadTime = startAt + buffer.duration;
    state.lastAudioPlayoutLatencyMs =
      latencySinceCaptureMs(captureTimestampUs) + Math.round((startAt - audioContext.currentTime) * 1000);
    state.playedAudioFrames += 1;
    updateAvSyncSkew();
    if (shouldDebugMedia(state.playedAudioFrames, AUDIO_DEBUG_LOG_INTERVAL)) {
      debugMedia(
        `音频播放：played=${state.playedAudioFrames} frames=${audioData.numberOfFrames} rate=${audioData.sampleRate} channels=${audioData.numberOfChannels} duration_ms=${Math.round(buffer.duration * 1000)} start_delay_ms=${Math.round((startAt - audioContext.currentTime) * 1000)} active=${state.activeAudioSources.size}`,
      );
    }
  } finally {
    audioData.close();
  }
}

function updateAvSyncSkew() {
  if (state.lastPaintLatencyMs === undefined || state.lastAudioPlayoutLatencyMs === undefined) {
    return;
  }
  // Positive means video is displayed later than audio. Never rewrite video
  // timestamps: keyframe recovery remains safer than discontinuous seeking.
  const skew = state.lastPaintLatencyMs - state.lastAudioPlayoutLatencyMs;
  state.avSyncSkewMs = skew;
  if (Math.abs(skew) < AV_SYNC_MAX_SKEW_MS) {
    return;
  }
  const now = performance.now();
  if (
    skew < 0 &&
    state.audioJitterNode &&
    (!state.lastAvSyncCorrectionAt || now - state.lastAvSyncCorrectionAt >= AV_SYNC_CORRECTION_MIN_INTERVAL_MS)
  ) {
    // Audio is behind video. Trim at most 10 ms of the oldest queued PCM per
    // second, which catches up under sustained pressure without a timestamp
    // reset or a large audible discontinuity.
    state.audioJitterNode.port.postMessage({
      type: "trim_oldest",
      frames: Math.round(state.audioContext!.sampleRate * (AV_SYNC_AUDIO_TRIM_MS / 1000)),
    });
    state.lastAvSyncCorrectionAt = now;
    state.avSyncCorrections += 1;
    debugMedia(`A/V 音频追赶：${Math.round(skew)} ms（video - audio），裁剪 ${AV_SYNC_AUDIO_TRIM_MS} ms 旧 PCM。`);
  } else if (state.avSyncCorrections === 0 || state.avSyncCorrections % 20 === 0) {
    debugMedia(`A/V 偏差告警：${Math.round(skew)} ms（video - audio）；视频侧保持时钟连续，等待 jitter/keyframe 恢复。`);
  }
}

function scheduleRemotePaint() {
  if (paintScheduled) {
    return;
  }
  paintScheduled = true;
  requestAnimationFrame(() => {
    paintScheduled = false;
    paintRemoteFrame();
  });
}

function paintRemoteFrame() {
  const frame = latestRemoteFrame;
  const canvas = document.querySelector<HTMLCanvasElement>("#remoteCanvas");
  const context = canvas?.getContext("2d");
  if (!frame || !canvas || !context) {
    return;
  }

  const now = performance.now();
  let gapMs: number | undefined;
  if (state.lastPaintedFrameAt !== undefined) {
    gapMs = now - state.lastPaintedFrameAt;
    if (gapMs >= state.videoContinuousPlaybackGapThresholdMs) {
      state.videoDecodeGapCount += 1;
      state.videoDecodeMaxGapMs = Math.max(state.videoDecodeMaxGapMs, gapMs);
    }
  }
  state.lastPaintedFrameAt = now;

  const displayWidth = frame.displayWidth || VIDEO_WIDTH;
  const displayHeight = frame.displayHeight || VIDEO_HEIGHT;
  if (canvas.width !== displayWidth || canvas.height !== displayHeight) {
    canvas.width = displayWidth;
    canvas.height = displayHeight;
  }

  context.drawImage(frame, 0, 0, canvas.width, canvas.height);
  state.paintedFrames += 1;
  if (state.latestRemoteFrameTiming) {
    const timing = state.latestRemoteFrameTiming;
    const paintedAtEpochMs = performance.timeOrigin + now;
    state.lastPaintLatencyMs = latencySinceCaptureMs(timing.captureTimestampUs, paintedAtEpochMs);
    const receiveLatencyMs = Math.max(
      0,
      Math.round(timing.receivedAtMs - timing.captureTimestampUs / 1000),
    );
    const receiveToDecodeMs = Math.max(0, Math.round(timing.decodedAtMs - timing.receivedAtMs));
    const decodeLatencyMs = Math.max(
      0,
      Math.round(timing.decodedAtMs - timing.captureTimestampUs / 1000),
    );
    const decodeToPaintMs = Math.max(0, Math.round(paintedAtEpochMs - timing.decodedAtMs));
    state.lastReceiveLatencyMs = receiveLatencyMs;
    state.lastReceiveToDecodeMs = receiveToDecodeMs;
    state.lastDecodeToPaintMs = decodeToPaintMs;
    testPaintSampleId += 1;
    testPaintSamples.push({
      sample_id: testPaintSampleId,
      phase: testPhase,
      painted_frame: state.paintedFrames,
      capture_timestamp_us: state.latestRemoteFrameTiming.captureTimestampUs,
      painted_at_epoch_ms: paintedAtEpochMs,
      paint_latency_ms: state.lastPaintLatencyMs,
      received_at_epoch_ms: timing.receivedAtMs,
      encoded_at_epoch_ms: timing.encodeTimestampUs / 1000,
      sent_at_epoch_ms: timing.sendTimestampUs / 1000,
      relay_ingest_at_epoch_ms: timing.relayIngestTimestampUs
        ? timing.relayIngestTimestampUs / 1000
        : undefined,
      relay_fanout_at_epoch_ms: timing.relayFanoutTimestampUs
        ? timing.relayFanoutTimestampUs / 1000
        : undefined,
      decoded_at_epoch_ms: timing.decodedAtMs,
      capture_to_encode_ms: Math.max(
        0,
        Math.round(timing.encodeTimestampUs / 1000 - timing.captureTimestampUs / 1000),
      ),
      encode_to_send_ms: Math.max(
        0,
        Math.round(timing.sendTimestampUs / 1000 - timing.encodeTimestampUs / 1000),
      ),
      publisher_to_relay_ms: timing.relayIngestTimestampUs
        ? Math.max(0, Math.round(timing.relayIngestTimestampUs / 1000 - timing.sendTimestampUs / 1000))
        : undefined,
      relay_queue_ms: timing.relayIngestTimestampUs && timing.relayFanoutTimestampUs
        ? Math.max(0, Math.round(timing.relayFanoutTimestampUs / 1000 - timing.relayIngestTimestampUs / 1000))
        : undefined,
      relay_to_receive_ms: timing.relayFanoutTimestampUs
        ? Math.max(0, Math.round(timing.receivedAtMs - timing.relayFanoutTimestampUs / 1000))
        : undefined,
      send_to_receive_ms: Math.max(
        0,
        Math.round(timing.receivedAtMs - timing.sendTimestampUs / 1000),
      ),
      receive_latency_ms: receiveLatencyMs,
      receive_to_decode_ms: receiveToDecodeMs,
      decode_latency_ms: decodeLatencyMs,
      decode_to_paint_ms: decodeToPaintMs,
      object_sequence: timing.sequence,
      object_priority: timing.priority,
      decoder_queue_size_at_input: timing.decoderQueueSizeAtInput,
      decoder_queue_drop_count: state.dropReasons.decoder_queue,
      keyframe_requests_sent: state.keyframeRequestsSent,
      paint_gap_ms: gapMs,
      congestion_state: state.congestionState,
      pending_objects: state.pendingObjects,
      video_profile: state.videoProfile,
      waiting_for_keyframe: state.waitingForKeyframe,
    });
    if (testPaintSamples.length > MAX_TEST_PAINT_SAMPLES) {
      testPaintSamples.splice(0, testPaintSamples.length - MAX_TEST_PAINT_SAMPLES);
    }
  }
  updateAvSyncSkew();
  scheduleMetricsRender();
}

function decodeVideoObject(
  object: ReturnType<typeof decodeMoqtSubgroup>,
  receivedAtMs: number,
) {
  if (object.payloadKind !== "encoded_video_chunk") {
    return;
  }
  if (object.sequence <= state.lastVideoSequence) {
    return;
  }
  state.lastVideoDebug = mediaObjectDebugSummary(object);
  if (shouldDebugMedia(object.sequence, VIDEO_DEBUG_LOG_INTERVAL)) {
    debugMedia(`视频 decode input：${state.lastVideoDebug} waiting=${state.waitingForKeyframe}`);
  }
  const receiveLatencyMs = latencySinceCaptureMs(object.captureTimestampUs, receivedAtMs);
  if (
    state.videoDeltaTransportMode === "stream_first" &&
    receiveLatencyMs >= STALE_VIDEO_RECEIVE_LATENCY_MS
  ) {
    state.lastVideoSequence = BigInt(object.sequence);
    state.lastLatencyMs = receiveLatencyMs;
    state.lastReceiveLatencyMs = receiveLatencyMs;
    recordDrop(object.priority, "object_age");
    resetVideoDecoderForKeyframe("stale_media");
    return;
  }
  if (object.priority === "video_keyframe") {
    state.waitingForKeyframe = false;
    debugMedia(`收到视频关键帧：${state.lastVideoDebug}`);
  }
  if (state.waitingForKeyframe) {
    requestKeyframe("waiting_for_keyframe");
    return;
  }

  try {
    const decoder = ensureVideoDecoder();
    const decoderQueueSizeAtInput = decoder.decodeQueueSize;
    const decoderQueueDropThreshold =
      VIDEO_DECODER_QUEUE_DROP_THRESHOLDS[state.videoDeltaTransportMode];
    if (object.priority === "video_delta" && decoderQueueSizeAtInput >= decoderQueueDropThreshold) {
      state.lastVideoSequence = BigInt(object.sequence);
      recordDrop("video_delta", "decoder_queue");
      // VP8 delta frames may depend on the dropped frame. Reset immediately
      // instead of feeding later deltas into a broken reference chain.
      resetVideoDecoderForKeyframe("decoder_queue");
      return;
    }
    const frameDurationUs =
      object.durationUs !== undefined && object.durationUs > 0 ? object.durationUs : 33333;
    const presentationTimestamp = Number(object.captureTimestampUs);
    if (state.videoTimingsByPresentationTimestamp.size >= 256) {
      // A decoder error or permanent keyframe wait can prevent output callbacks
      // from draining this association table. It is only a QoE aid, so bound it.
      state.videoTimingsByPresentationTimestamp.clear();
    }
    state.videoTimingsByPresentationTimestamp.set(presentationTimestamp, {
      captureTimestampUs: object.captureTimestampUs,
      receivedAtMs,
      encodeTimestampUs: object.encodeTimestampUs,
      sendTimestampUs: object.sendTimestampUs,
      relayIngestTimestampUs: object.relayIngestTimestampUs,
      relayFanoutTimestampUs: object.relayFanoutTimestampUs,
      sequence: Number(object.sequence),
      priority: object.priority,
      decoderQueueSizeAtInput,
    });
    decoder.decode(
      new EncodedVideoChunk({
        type: object.priority === "video_keyframe" ? "key" : "delta",
        timestamp: presentationTimestamp,
        duration: frameDurationUs,
        data: object.payload,
      }),
    );
    state.lastVideoSequence = BigInt(object.sequence);
  } catch (error) {
    state.decodeErrors += 1;
    state.waitingForKeyframe = true;
    requestKeyframe("decode_exception");
    log(`视频 object 解码失败：${String(error)}；last=${state.lastVideoDebug ?? "none"}`);
  }
}

function resetVideoDecoderForKeyframe(reason: string) {
  state.waitingForKeyframe = true;
  state.videoTimingsByPresentationTimestamp.clear();
  try {
    state.videoDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }
  state.videoDecoder = undefined;
  requestKeyframe(reason);
}

function requestKeyframe(reason: string) {
  if (state.sessionRole !== "subscriber") {
    return;
  }
  const socket = state.socket;
  if (!socket || socket.readyState !== WebSocket.OPEN) {
    return;
  }
  const now = performance.now();
  if (state.lastKeyframeRequestAt && now - state.lastKeyframeRequestAt < KEYFRAME_REQUEST_MIN_INTERVAL_MS) {
    return;
  }
  state.lastKeyframeRequestAt = now;
  state.keyframeRequestsSent += 1;
  const track = selectedTrackEntry();
  if (
    !sendSignalingEvent({
      type: "video.keyframe.request",
      track: state.selectedTrack,
      publisher_id: track?.namespace.publisher_id,
      reason,
      requested_by: state.session?.session_id,
    })
  ) {
    return;
  }
  log(`已请求发布端发送关键帧：${state.selectedTrack} (${reason})`);
  scheduleMetricsRender();
}

function maybeSendQoeReport() {
  if (state.sessionRole !== "subscriber" || state.clientState !== "subscribing") {
    return;
  }
  const socket = state.socket;
  if (!socket || socket.readyState !== WebSocket.OPEN) {
    return;
  }
  const now = performance.now();
  if (state.lastQoeReportAt && now - state.lastQoeReportAt < QOE_REPORT_INTERVAL_MS) {
    return;
  }
  updateDerivedMetrics();
  state.lastQoeReportAt = now;
  state.qoeReportsSent += 1;
  const track = selectedTrackEntry();
  const relayPressure = relayPressureForSelectedTrack();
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
  sendSignalingEvent({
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
  scheduleMetricsRender();
}

function relayPressureForSelectedTrack() {
  const stats = state.relayStats;
  const trackStats = stats?.track_stats?.find(
    (track) =>
      track.track === state.selectedTrack &&
      track.namespace === namespacePath(selectedTrackEntry()?.namespace),
  );
  const subscriberStats = stats?.subscriber_stats
    ?.filter(
      (subscriber) =>
        subscriber.track === state.selectedTrack &&
        subscriber.namespace === namespacePath(selectedTrackEntry()?.namespace),
    )
    .sort((left, right) => {
      if (right.slow_strikes !== left.slow_strikes) {
        return right.slow_strikes - left.slow_strikes;
      }
      if (right.queued_bytes !== left.queued_bytes) {
        return right.queued_bytes - left.queued_bytes;
      }
      return right.queued_objects - left.queued_objects;
    })[0];
  return {
    trackDroppedDelta: trackStats?.subscriber_queue_dropped_delta ?? 0,
    trackSlowSubscribers: trackStats?.slow_subscribers ?? 0,
    subscriberQueuedObjects: subscriberStats?.queued_objects ?? 0,
    subscriberQueuedBytes: subscriberStats?.queued_bytes ?? 0,
    subscriberSlowStrikes: subscriberStats?.slow_strikes ?? 0,
  };
}

function handleQoeReport(event: Extract<MoqCastSignalingEvent, { type: "subscriber.qoe.report" }>) {
  if (state.sessionRole === "publisher" && state.clientState === "publishing") {
    state.qoeReportsReceived += 1;
  }
  scheduleMetricsRender();
}

function handleAdaptationRequest(event: Extract<MoqCastSignalingEvent, { type: "publisher.adaptation.request" }>) {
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
  if (state.lastRemoteAdaptationAt && now - state.lastRemoteAdaptationAt < QOE_ADAPTATION_MIN_INTERVAL_MS) {
    scheduleMetricsRender();
    return;
  }
  state.lastRemoteAdaptationAt = now;
  state.qoeAdaptationRequestsReceived += 1;
  applyRemoteCongestionSuggestion(event.target_state, event.reason, event.source);
  scheduleMetricsRender();
}

function applyRemoteCongestionSuggestion(targetState: CongestionState, reason: string, source = "subscriber_qoe") {
  if (!state.videoEncoder) {
    return;
  }
  state.remoteCongestionState = targetState;
  state.remoteCongestionReason = reason;
  state.remoteCongestionSource = source;
  state.congestionCandidateState = targetState;
  state.congestionCandidateSince = performance.now();
  if (targetState === "severe") {
    shedSevereCongestion(`remote severe congestion: ${reason}`);
  }
  const currentIndex = videoProfileIndex(state.videoProfile);
  const desiredIndex = videoProfileIndex(desiredProfileForCongestion(targetState));
  if (currentIndex < 0 || desiredIndex <= currentIndex) {
    return;
  }
  const nextProfile = VIDEO_PROFILES[currentIndex + 1];
  if (!nextProfile) {
    return;
  }
  applyVideoProfile(nextProfile, "downgrade");
  log(`根据服务端建议降级：${congestionLabel(targetState)} source=${source} reason=${reason}。`);
}

function maybeLogCongestionSummary() {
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
  log(summary);
  console.debug(`[MoqCast cc] ${summary}`);
}

async function stopMediaPipeline(stopTracks: boolean) {
  state.clientState = "closed";
  closeSignalingSocket();
  await closeSignalingSession();
  while (state.mediaSendDrainActive) {
    await new Promise((resolve) => window.setTimeout(resolve, 10));
  }

  try {
    await state.videoFrameReader?.cancel();
  } catch {
    // Reader may already be closed by the track processor.
  }
  state.videoFrameReader = undefined;
  state.videoTrackProcessor = undefined;

  try {
    await state.audioDataReader?.cancel();
  } catch {
    // Reader may already be closed by the track processor.
  }
  state.audioDataReader = undefined;
  state.audioTrackProcessor = undefined;

  try {
    await state.videoEncoder?.flush();
  } catch {
    // Realtime encoders often reject flush while being closed.
  }
  try {
    state.videoEncoder?.close();
  } catch {
    // Encoder may already be closed.
  }
  state.videoEncoder = undefined;

  try {
    await state.audioEncoder?.flush();
  } catch {
    // Realtime encoders often reject flush while being closed.
  }
  try {
    state.audioEncoder?.close();
  } catch {
    // Encoder may already be closed.
  }
  state.audioEncoder = undefined;

  try {
    state.videoDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }
  state.videoDecoder = undefined;

  try {
    state.audioDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }
  state.audioDecoder = undefined;
  state.audioDecoderConfig = undefined;
  state.activeAudioSources.forEach((source) => {
    try {
      source.stop();
    } catch {
      // Source may already have ended.
    }
  });
  state.activeAudioSources.clear();

  if (state.audioContext && stopTracks) {
    state.audioJitterNode?.disconnect();
    state.audioJitterNode = undefined;
    try {
      await state.audioContext.close();
    } catch {
      // AudioContext may already be closed.
    }
    state.audioContext = undefined;
    state.audioGain = undefined;
    state.audioContextState = "none";
    state.audioPlayheadTime = undefined;
    state.audioJitterState = "unsupported";
  }

  await closeSubgroupWriters();
  await finishMoqtPublishes();
  state.moqtPublishedTracks.clear();
  state.moqtSubgroupWriters.clear();
  state.moqtSubscribedAlias = undefined;
  state.mediaTransport?.close({ closeCode: 0, reason: "client stop" });
  state.mediaTransport = undefined;

  closeSignalingSocket();

  if (stopTracks) {
    releaseLocalStream();
  }

  latestRemoteFrame?.close();
  latestRemoteFrame = undefined;
  state.pendingObjects = 0;
  state.pendingBytes = 0;
  state.mediaSendQueue = [];
  state.mediaSendDrainActive = false;
  state.maxPendingObjects = 0;
  state.lastWriteMs = undefined;
  state.writeP50Ms = 0;
  state.writeP95Ms = 0;
  state.maxWriteMs = 0;
  state.writeSamples = [];
  state.congestionState = "normal";
  state.congestionStateSince = performance.now();
  state.congestionCandidateState = undefined;
  state.congestionCandidateSince = performance.now();
  state.lastObjectAgeMs = undefined;
  state.maxObjectAgeMs = 0;
  state.videoProfile = connectionConfig.videoProfile;
  state.useConfiguredVideoSettings = true;
  state.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;
  state.videoProfileSince = performance.now();
  state.videoProfileTransitionCount = 0;
  state.healthyRecoverySince = undefined;
  state.healthyRecoveryScore = 0;
  state.lastVideoProfileChangeDrops = state.droppedObjects;
  state.lastVideoProfileChangePlaybackGaps = state.videoDecodeGapCount;
  state.lastVideoProfileChangeRemoteAdaptations = state.qoeAdaptationRequestsReceived;
  state.forceNextKeyframe = false;
  state.dropVideoDeltasUntilKeyframe = false;
  state.keyframeRequestsSent = 0;
  state.keyframeRequestsReceived = 0;
  state.lastKeyframeRequestAt = undefined;
  state.qoeReportsSent = 0;
  state.qoeReportsReceived = 0;
  state.qoeAdaptationRequestsReceived = 0;
  state.lastQoeReportAt = undefined;
  state.lastRemoteAdaptationAt = undefined;
  state.remoteCongestionState = undefined;
  state.remoteCongestionReason = undefined;
  state.receiveBufferedBytes = 0;
  state.waitingForKeyframe = true;
  state.audioPlayheadTime = undefined;
  state.datagramPreferredObjects = 0;
  state.datagramFallbackObjects = 0;
  state.streamSentObjects = 0;
  state.videoDecodeGapCount = 0;
  state.videoDecodeMaxGapMs = 0;
  state.lastPaintedFrameAt = undefined;
  state.lastCongestionSummaryAt = undefined;
  state.congestionCandidateState = undefined;
  state.congestionCandidateSince = performance.now();
  log(stopTracks ? "已停止发布/观看并释放设备。" : "已停止发布/观看。");
  state.clientState = stopTracks ? "idle" : "closed";
  render();
}

function closeMediaPipelineOnPageExit() {
  try {
    state.clientState = "closed";
    closeSignalingSocket();
    state.mediaSendQueue = [];
    state.dropVideoDeltasUntilKeyframe = false;
    state.moqtSubgroupWriters.forEach((writer) => {
      void writer.close().catch(() => undefined);
    });
    state.moqtSubgroupWriters.clear();
    state.retiringMoqtSubgroupWriters.forEach((writer) => {
      void writer.abort("page exit").catch(() => undefined);
    });
    state.retiringMoqtSubgroupWriters.clear();
    state.mediaTransport?.close({ closeCode: 0, reason: "page exit" });
    state.mediaTransport = undefined;
    releaseLocalStream();
  } catch {
    // The browser may already be tearing down page resources.
  }
}

async function finishMoqtPublishes() {
  if (state.moqtPublishRequests.size === 0) return;
  const reason = new TextEncoder().encode("publisher stopped");
  const requests = [...state.moqtPublishRequests.entries()];
  state.moqtPublishRequests.clear();
  await Promise.allSettled(requests.map(async ([track, writer]) => {
    const count = state.moqtSentSubgroupStreams.get(track) ?? 0;
    const doneBody: number[] = [];
    writeVarint(2n, doneBody); // TRACK_ENDED
    writeVarint(BigInt(count), doneBody);
    writeVarint(BigInt(reason.byteLength), doneBody);
    doneBody.push(...reason);
    const doneMessage: number[] = [];
    writeVarint(BigInt(MOQ_PUBLISH_DONE), doneMessage);
    doneMessage.push((doneBody.length >> 8) & 0xff, doneBody.length & 0xff, ...doneBody);
    await writer.write(new Uint8Array(doneMessage));
    await writer.close();
  }));
}

async function closeSubgroupWriters() {
  const writers = [
    ...state.moqtSubgroupWriters.values(),
    ...state.retiringMoqtSubgroupWriters.values(),
  ];
  state.moqtSubgroupWriters.clear();
  state.retiringMoqtSubgroupWriters.clear();
  await Promise.allSettled(writers.map((writer) => writer.close()));
}

function recordDrop(priority: ObjectPriority, reason: DropReason) {
  state.droppedObjects += 1;
  state.dropReasons[reason] += 1;
  if (priority === "video_delta") state.droppedVideoDeltaObjects += 1;
  scheduleMetricsRender();
}

function updateCongestionState() {
  const previous = state.congestionState;
  const next = calculateCongestionState();
  const now = performance.now();
  if (next !== previous) {
    if (state.congestionCandidateState !== next) {
      state.congestionCandidateState = next;
      state.congestionCandidateSince = now;
    }
    const candidateAgeMs = now - state.congestionCandidateSince;
    const previousRank = congestionRank(previous);
    const nextRank = congestionRank(next);
    const dwellMs = now - state.congestionStateSince;
    const policy = congestionPolicy();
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
      log(
        `拥塞状态切换：${congestionLabel(previous)} -> ${congestionLabel(next)} ` +
          `(dwell=${Math.round(dwellMs)}ms, transitions=${state.congestionTransitionCount})`,
      );
      if (next === "severe") {
        shedSevereCongestion("local severe congestion");
      }
    }
  } else {
    state.congestionCandidateState = undefined;
  }
  maybeAdaptVideoProfile();
}

function promoteCongestionImmediately(target: CongestionState, reason: string) {
  if (congestionRank(target) <= congestionRank(state.congestionState)) return;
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
  log(`拥塞快速止损：${congestionLabel(previous)} -> ${congestionLabel(target)} (${reason})`);
  if (target === "severe") {
    shedSevereCongestion(reason);
  }
  maybeAdaptVideoProfile();
}

function calculateCongestionState(): CongestionState {
  const policy = congestionPolicy();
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

function congestionRank(value: CongestionState): CongestionRank {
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

function recordWriteSample(writeMs: number) {
  state.writeSamples.push(writeMs);
  if (state.writeSamples.length > congestionPolicy().write_sample_window) {
    state.writeSamples.shift();
  }
  state.writeP50Ms = percentile(state.writeSamples, 0.5);
  state.writeP95Ms = percentile(state.writeSamples, 0.95);
  state.maxWriteMs = Math.max(state.maxWriteMs, writeMs);
  updateCongestionState();
  if (writeMs >= congestionPolicy().severe_write_p95_ms) {
    promoteCongestionImmediately("severe", `write=${writeMs.toFixed(1)}ms`);
    pruneMediaSendQueue(performance.now());
  }
}

function percentile(values: number[], quantile: number) {
  if (!values.length) {
    return 0;
  }
  const sorted = [...values].sort((left, right) => left - right);
  const index = Math.min(sorted.length - 1, Math.ceil(sorted.length * quantile) - 1);
  return sorted[index];
}

function shouldDropBeforeSend(priority: ObjectPriority, objectAgeMs: number) {
  updateCongestionState();
  return senderControllerDecision({
    priority,
    payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk",
    payloadBytes: 0,
    maxDatagramSize: Number.POSITIVE_INFINITY,
    objectAgeMs,
  }).dropReason;
}

function pendingLimitForState(congestionState: CongestionState) {
  const policy = congestionPolicy();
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

function congestionLabel(value: CongestionState) {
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

function transportModeLabel(value: VideoDeltaTransportMode) {
  return value === "datagram_first" ? "Datagram-first" : "Stream-first";
}

function desiredProfileForCongestion(congestionState: CongestionState): VideoProfileId {
  const nominalIndex = videoProfileIndex(LOCAL_DEFAULT_VIDEO_PROFILE);
  let targetIndex = Math.min(
    VIDEO_PROFILES.length - 1,
    nominalIndex + congestionAction(congestionState).profileDownshiftSteps,
  );
  const sendRateKbps = state.mediaTransportStats?.estimatedSendRateKbps;
  if (sendRateKbps !== undefined && sendRateKbps > 0) {
    const capacityKbps = sendRateKbps * (congestionPolicy().send_rate_safety_margin_per_mille / 1000);
    const capacityIndex = VIDEO_PROFILES.findIndex((profile) => profile.bitrateBps / 1000 <= capacityKbps);
    targetIndex = Math.max(targetIndex, capacityIndex < 0 ? VIDEO_PROFILES.length - 1 : capacityIndex);
  }
  return VIDEO_PROFILES[targetIndex]?.id ?? LOCAL_DEFAULT_VIDEO_PROFILE;
}

function updateHealthyRecoveryScore(now = performance.now()) {
  const policy = congestionPolicy();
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

function senderControllerDecision(input: SenderControllerInput): SenderControllerDecision {
  const profileTarget = desiredProfileForCongestion(state.congestionState);
  let dropReason: DropReason | undefined;
  if (input.priority === "video_delta") {
    const maxAge = congestionAction(state.congestionState).videoDeltaMaxAgeMs;
    if (maxAge !== undefined && input.objectAgeMs >= maxAge) {
      dropReason = "object_age";
    } else if (state.pendingObjects >= pendingLimitForState(state.congestionState)) {
      dropReason = "pending_limit";
    }
  } else if (state.pendingObjects >= congestionPolicy().max_pending_objects) {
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

function maybeAdaptVideoProfile() {
  if (state.clientState !== "publishing" || !state.videoEncoder) {
    return;
  }
  if (state.useConfiguredVideoSettings && state.congestionState === "normal") {
    return;
  }
  const now = performance.now();
  updateHealthyRecoveryScore(now);
  const policy = congestionPolicy();
  if (now - state.videoProfileSince < policy.profile_min_switch_interval_ms) {
    return;
  }

  const currentIndex = videoProfileIndex(state.videoProfile);
  const desiredIndex = videoProfileIndex(
    senderControllerDecision({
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
  applyVideoProfile(nextProfile, isDowngrade ? "downgrade" : "upgrade");
}

function applyVideoProfile(profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") {
  try {
    const previousProfile = currentVideoProfile();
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
      requireFreshVideoKeyframe("camera/main/video", "video profile changed");
      discardQueuedVideoDeltas("dependency", false);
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
      log(
        `视频 profile ${reason === "downgrade" ? "降级" : "升级"}：${previousProfile.label} -> ${profile.label}`,
      );
    }
  } catch (error) {
    log(`视频 profile 切换失败：${String(error)}`);
  }
}

function videoEncoderConfig(profile: VideoProfile): VideoEncoderConfig {
  return {
    codec: VIDEO_CODEC,
    width: profile.width,
    height: profile.height,
    bitrate: profile.bitrateBps,
    framerate: profile.fps,
    latencyMode: "realtime",
  };
}

function resetReliableTrackWriter(track: string, reason: string) {
  const writer = state.moqtSubgroupWriters.get(track);
  if (!writer) return;
  state.moqtSubgroupWriters.delete(track);
  void writer.abort(reason).catch(() => undefined);
}

function resetRetiringReliableTrackWriters(reason: string) {
  const writers = [...state.retiringMoqtSubgroupWriters];
  state.retiringMoqtSubgroupWriters.clear();
  writers.forEach((writer) => {
    void writer.abort(reason).catch(() => undefined);
  });
}

function finishReliableTrackWriter(track: string) {
  const writer = state.moqtSubgroupWriters.get(track);
  if (!writer) return;
  state.moqtSubgroupWriters.delete(track);
  state.retiringMoqtSubgroupWriters.add(writer);
  void writer.close()
    .catch(() => undefined)
    .finally(() => state.retiringMoqtSubgroupWriters.delete(writer));
}

function requireFreshVideoKeyframe(track: string, reason: string) {
  state.dropVideoDeltasUntilKeyframe = true;
  state.forceNextKeyframe = true;
  resetReliableTrackWriter(track, reason);
  resetRetiringReliableTrackWriters(reason);
}

function shedSevereCongestion(reason: string) {
  if (state.videoDeltaTransportMode !== "stream_first") {
    return;
  }
  const queued = state.mediaSendQueue.splice(0);
  let droppedBytes = 0;
  for (const item of queued) {
    droppedBytes += item.payload.byteLength;
    recordDrop(item.priority, "severe_congestion");
  }
  state.pendingObjects = Math.max(0, state.pendingObjects - queued.length);
  state.pendingBytes = Math.max(0, state.pendingBytes - droppedBytes);
  state.dropVideoDeltasUntilKeyframe = true;
  state.forceNextKeyframe = true;
  resetReliableTrackWriter("camera/main/video", reason);
  resetRetiringReliableTrackWriters(reason);
  log(
    `严重拥塞止损：丢弃待发送媒体 ${queued.length} 个 / ${formatBytes(droppedBytes)}，下一帧强制关键帧。`,
  );
  scheduleMetricsRender();
}

async function sendObject(
  header: EncodedObjectHeader,
  payload: Uint8Array,
  priority: ObjectPriority,
  createdAt = performance.now(),
) {
  const transport = state.mediaTransport;
  if (!transport) {
    recordDrop(priority, "writer_missing");
    if (priority === "video_delta" || priority === "video_keyframe") {
      requireFreshVideoKeyframe(header.track, "media transport missing");
    }
    return;
  }
  const now = performance.now();
  pruneMediaSendQueue(now);
  if (priority === "video_keyframe") {
    // Give every GOP its own reliable stream so a new keyframe is not ordered
    // behind the previous GOP. Under congestion/recovery, reset that preceding
    // stream as well so its unacknowledged bytes become obsolete.
    const discardPreviousStream =
      state.dropVideoDeltasUntilKeyframe ||
      congestionRank(state.congestionState) >= 2 ||
      state.mediaSendQueue.some((item) => item.priority === "video_delta");
    state.dropVideoDeltasUntilKeyframe = true;
    if (discardPreviousStream) {
      resetReliableTrackWriter(header.track, "superseded by a recovery keyframe");
      resetRetiringReliableTrackWriters("superseded by a recovery keyframe");
    } else {
      finishReliableTrackWriter(header.track);
    }
    discardQueuedVideoDeltas("dependency", false);
    makeRoomForProtectedMedia();
  } else if (priority !== "video_delta") {
    makeRoomForProtectedMedia();
  } else if (state.dropVideoDeltasUntilKeyframe) {
    recordDrop(priority, "dependency");
    return;
  } else {
    enforceLatestVideoDeltaWins();
  }
  const objectAgeMs = now - createdAt;
  state.lastObjectAgeMs = objectAgeMs;
  state.maxObjectAgeMs = Math.max(state.maxObjectAgeMs, objectAgeMs);
  const dropReason = shouldDropBeforeSend(priority, objectAgeMs);
  if (dropReason) {
    recordDrop(priority, dropReason);
    if (priority === "video_delta" || priority === "video_keyframe") {
      requireFreshVideoKeyframe(header.track, `media object dropped: ${dropReason}`);
    }
    return;
  }

  state.pendingObjects += 1;
  state.mediaSendQueue.push({ transport, header, payload, priority, createdAt });
  state.pendingBytes += payload.byteLength;
  state.maxPendingObjects = Math.max(state.maxPendingObjects, state.pendingObjects);
  updateCongestionState();
  void drainMediaSendQueue();
  scheduleMetricsRender();
}

function removeQueuedMediaAt(index: number, reason: DropReason, requireKeyframe = true) {
  const [removed] = state.mediaSendQueue.splice(index, 1);
  if (!removed) return false;
  state.pendingObjects = Math.max(0, state.pendingObjects - 1);
  state.pendingBytes = Math.max(0, state.pendingBytes - removed.payload.byteLength);
  recordDrop(removed.priority, reason);
  if (
    requireKeyframe &&
    (removed.priority === "video_delta" || removed.priority === "video_keyframe")
  ) {
    requireFreshVideoKeyframe(removed.header.track, `queued media dropped: ${reason}`);
  }
  return true;
}

function pruneMediaSendQueue(now = performance.now()) {
  const maxAgeMs = congestionAction(state.congestionState).videoDeltaMaxAgeMs
    ?? congestionPolicy().normal_delta_max_age_ms;
  for (let index = state.mediaSendQueue.length - 1; index >= 0; index -= 1) {
    const item = state.mediaSendQueue[index];
    if (item.priority === "video_delta" && now - item.createdAt >= maxAgeMs) {
      removeQueuedMediaAt(index, "object_age");
    }
  }
}

function makeRoomForProtectedMedia() {
  const hardLimit = congestionPolicy().max_pending_objects;
  while (state.pendingObjects >= hardLimit) {
    const deltaIndex = state.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
    if (deltaIndex < 0 || !removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
  }
}

function discardQueuedVideoDeltas(reason: DropReason, requireKeyframe = true) {
  for (let index = state.mediaSendQueue.length - 1; index >= 0; index -= 1) {
    if (state.mediaSendQueue[index].priority === "video_delta") {
      removeQueuedMediaAt(index, reason, requireKeyframe);
    }
  }
}

function enforceLatestVideoDeltaWins() {
  const maxQueuedDeltas = Math.max(2, Math.min(4, pendingLimitForState(state.congestionState) - 1));
  while (
    state.mediaSendQueue.filter((item) => item.priority === "video_delta").length >= maxQueuedDeltas
  ) {
    const deltaIndex = state.mediaSendQueue.findIndex((item) => item.priority === "video_delta");
    if (deltaIndex < 0 || !removeQueuedMediaAt(deltaIndex, "pending_limit")) break;
  }
}

function nextMediaSendIndex() {
  for (const priority of ["audio", "video_keyframe", "metadata", "video_delta"] as const) {
    const index = state.mediaSendQueue.findIndex((item) => item.priority === priority);
    if (index >= 0) return index;
  }
  return 0;
}

async function drainMediaSendQueue() {
  if (state.mediaSendDrainActive) {
    return;
  }
  state.mediaSendDrainActive = true;
  try {
    while (state.mediaSendQueue.length > 0) {
      pruneMediaSendQueue(performance.now());
      const [item] = state.mediaSendQueue.splice(nextMediaSendIndex(), 1);
      if (!item) continue;
      const { transport, header, payload, priority, createdAt } = item;
      if (priority === "video_delta" && state.dropVideoDeltasUntilKeyframe) {
        recordDrop(priority, "dependency");
        state.pendingObjects = Math.max(0, state.pendingObjects - 1);
        state.pendingBytes = Math.max(0, state.pendingBytes - payload.byteLength);
        updateCongestionState();
        scheduleMetricsRender();
        continue;
      }
      const maxAgeMs = congestionAction(state.congestionState).videoDeltaMaxAgeMs;
      if (
        priority === "video_delta" &&
        maxAgeMs !== undefined &&
        performance.now() - createdAt >= maxAgeMs
      ) {
        recordDrop(priority, "object_age");
        requireFreshVideoKeyframe(header.track, "media object expired before write");
        state.pendingObjects = Math.max(0, state.pendingObjects - 1);
        state.pendingBytes = Math.max(0, state.pendingBytes - payload.byteLength);
        updateCongestionState();
        scheduleMetricsRender();
        continue;
      }
      try {
        const encoded = await encodeMoqtObjectForSend(transport, header, payload);
        const frame = encoded.frame;
        const writeStartedAt = performance.now();
        if (encoded.datagram && frame.byteLength <= transport.datagrams.maxDatagramSize) {
          const writer = transport.datagrams.writable.getWriter();
          try {
            await writer.write(frame);
          } finally {
            writer.releaseLock();
          }
          state.datagramPreferredObjects += 1;
        } else {
          await writeReliableFrameWithDeadline(transport, header.track, frame);
          if (encoded.fallbackToStream) {
            state.datagramFallbackObjects += 1;
          } else {
            state.streamSentObjects += 1;
          }
        }
        const writeMs = performance.now() - writeStartedAt;
        const completedObjectAgeMs = performance.now() - createdAt;
        state.lastWriteMs = writeMs;
        state.lastObjectAgeMs = completedObjectAgeMs;
        state.maxObjectAgeMs = Math.max(state.maxObjectAgeMs, completedObjectAgeMs);
        recordWriteSample(writeMs);
        state.sentObjects += 1;
        state.sentBytes += frame.byteLength;
        if (priority === "video_keyframe") {
          state.dropVideoDeltasUntilKeyframe = false;
        }
      } catch (error) {
        log(`媒体 object 发送失败：${String(error)}`);
        recordDrop(priority, "writer_slow");
        if (priority === "video_delta" || priority === "video_keyframe") {
          requireFreshVideoKeyframe(header.track, "reliable media write failed");
        }
      } finally {
        state.pendingObjects -= 1;
        state.pendingBytes = Math.max(0, state.pendingBytes - payload.byteLength);
        updateCongestionState();
        scheduleMetricsRender();
      }
    }
  } finally {
    state.mediaSendDrainActive = false;
  }
}

async function encodeMoqtObjectForSend(
  transport: WebTransport,
  header: EncodedObjectHeader,
  payload: Uint8Array,
) {
  let alias = state.moqtPublishedTracks.get(header.track);
  if (alias === undefined) {
    alias = state.moqtPublishedTracks.size;
    const request = await transport.createBidirectionalStream();
    const writer = request.writable.getWriter();
    const namespace = state.session?.namespace;
    if (!namespace) {
      throw new Error("missing MOQT namespace");
    }
    await writer.write(encodeRequest(MOQ_PUBLISH, nextMoqtRequestId(), namespace, header.track, alias));
    const response = await readMoqtControlMessage(request.readable);
    let cursor = readVarint(response, 0);
    if (cursor.value === BigInt(MOQ_REQUEST_ERROR)) throw new Error(requestErrorText(response));
    if (cursor.value !== BigInt(MOQ_REQUEST_OK)) throw new Error("Relay 未接受 MOQT PUBLISH");
    state.moqtPublishRequests.set(header.track, writer);
    state.moqtPublishedTracks.set(header.track, alias);
  }
  const decision = senderControllerDecision({
    priority: header.priority,
    payloadKind: header.payloadKind,
    payloadBytes: payload.byteLength,
    maxDatagramSize: transport.datagrams.maxDatagramSize,
    objectAgeMs: 0,
  });
  const sendHeader = {
    ...header,
    sendTimestampUs: BigInt(wallClockTimestampUs()),
  };
  if (decision.preferDatagram && !decision.fallbackToStream) {
    return { frame: encodeMoqtObjectDatagram(sendHeader, alias, payload), datagram: true, fallbackToStream: false };
  }
  return {
    frame: encodeMoqtSubgroup(sendHeader, alias, payload),
    datagram: false,
    fallbackToStream: decision.fallbackToStream,
  };
}

async function subgroupWriterForTrack(transport: WebTransport, track: string) {
  const existing = state.moqtSubgroupWriters.get(track);
  if (existing) {
    return existing;
  }
  const stream = await transport.createUnidirectionalStream();
  const writer = stream.getWriter();
  state.moqtSubgroupWriters.set(track, writer);
  state.moqtSentSubgroupStreams.set(
    track,
    (state.moqtSentSubgroupStreams.get(track) ?? 0) + 1,
  );
  return writer;
}

async function writeReliableFrameWithDeadline(
  transport: WebTransport,
  track: string,
  frame: Uint8Array,
) {
  const writer = await subgroupWriterForTrack(transport, track);
  const timeoutMs = congestionPolicy().severe_write_p95_ms;
  let timeoutId: number | undefined;
  try {
    await new Promise<void>((resolve, reject) => {
      timeoutId = window.setTimeout(
        () => reject(new Error(`reliable media write exceeded ${timeoutMs}ms`)),
        timeoutMs,
      );
      writer.write(frame).then(resolve, reject);
    });
  } catch (error) {
    if (state.moqtSubgroupWriters.get(track) === writer) {
      state.moqtSubgroupWriters.delete(track);
    }
    void writer.abort("reliable media write exceeded live latency budget").catch(() => undefined);
    throw error;
  } finally {
    if (timeoutId !== undefined) {
      window.clearTimeout(timeoutId);
    }
  }
}

async function startVideoEncoder() {
  const videoTrack = state.localStream?.getVideoTracks()[0];
  if (!videoTrack) {
    throw new Error("missing local video track");
  }
  if (!("VideoEncoder" in window) || !("MediaStreamTrackProcessor" in window)) {
    throw new Error("当前浏览器缺少 WebCodecs 或 MediaStreamTrackProcessor");
  }

  state.videoEncoder?.close();
  const processor = new MediaStreamTrackProcessor<VideoFrame>({ track: videoTrack });
  state.videoTrackProcessor = processor;
  state.videoProfile = connectionConfig.videoProfile;
  state.useConfiguredVideoSettings = true;
  state.videoProfileSince = performance.now();
  state.forceNextKeyframe = true;
  state.dropVideoDeltasUntilKeyframe = false;

  let groupId = 0n;
  let objectId = 0n;
  let sequence = 0n;
  let lastKeyframeAt = 0;
  const captureTimestampsUs = new Map<number, bigint>();

  const encoder = new VideoEncoder({
    output: (chunk) => {
      const createdAt = performance.now();
      const encodeTimestampUs = BigInt(wallClockTimestampUs());
      const captureTimestampUs = captureTimestampsUs.get(chunk.timestamp) ?? encodeTimestampUs;
      captureTimestampsUs.delete(chunk.timestamp);
      const payload = new Uint8Array(chunk.byteLength);
      chunk.copyTo(payload);

      if (chunk.type === "key") {
        groupId += 1n;
        objectId = 0n;
      }
      const priority: ObjectPriority = chunk.type === "key" ? "video_keyframe" : "video_delta";

      const header = {
        track: "camera/main/video",
        groupId,
        objectId,
        sequence,
        captureTimestampUs,
        encodeTimestampUs,
        sendTimestampUs: 0n,
        durationUs: chunk.duration === null ? undefined : BigInt(chunk.duration),
        priority,
        payloadKind: "encoded_video_chunk" as const,
      };

      objectId += 1n;
      sequence += 1n;
      state.encodedVideoObjects += 1;
      state.encodedVideoBytes += payload.byteLength;
      state.lastEncodedObjectBytes = payload.byteLength;
      void sendObject(header, payload, priority, createdAt);
      scheduleMetricsRender();
    },
    error: (error) => {
      log(`VideoEncoder 错误：${error.message}`);
    },
  });

  encoder.configure(videoEncoderConfig(currentVideoProfile()));
  state.videoEncoder = encoder;

  const reader = processor.readable.getReader();
  state.videoFrameReader = reader;
  const pump = async () => {
    while (state.clientState === "publishing") {
      const { done, value } = await reader.read();
      if (done) break;
      const now = performance.now();
      const shouldKeyframe = state.forceNextKeyframe || now - lastKeyframeAt >= KEYFRAME_INTERVAL_MS;
      if (!shouldKeyframe && encoder.encodeQueueSize >= 3) {
        recordDrop("video_delta", "encoder_queue");
        if (encoder.encodeQueueSize >= 5) {
          state.forceNextKeyframe = true;
          promoteCongestionImmediately("severe", `encoder_queue=${encoder.encodeQueueSize}`);
        }
        value.close();
        continue;
      }
      if (captureTimestampsUs.size >= 64) {
        captureTimestampsUs.clear();
      }
      captureTimestampsUs.set(value.timestamp, BigInt(wallClockTimestampUs()));
      encoder.encode(value, { keyFrame: shouldKeyframe });
      if (shouldKeyframe) {
        lastKeyframeAt = now;
        state.forceNextKeyframe = false;
      }
      value.close();
    }
    if (state.videoFrameReader === reader) {
      state.videoFrameReader = undefined;
    }
    reader.releaseLock();
  };
  void pump().catch((error) => log(`视频编码循环退出：${String(error)}`));
  log("WebCodecs 视频编码已启动，当前先编码并打包为 MoqCast object。");
}

async function startAudioEncoder() {
  const audioTrack = state.localStream?.getAudioTracks()[0];
  if (!audioTrack) {
    log("没有可用麦克风 track，跳过音频发布。");
    return;
  }
  if (!("AudioEncoder" in window) || !("MediaStreamTrackProcessor" in window)) {
    log("当前浏览器缺少 AudioEncoder 或 MediaStreamTrackProcessor，跳过音频发布。");
    return;
  }

  state.audioEncoder?.close();
  const processor = new MediaStreamTrackProcessor<AudioData>({ track: audioTrack });
  state.audioTrackProcessor = processor;
  const reader = processor.readable.getReader();
  state.audioDataReader = reader;
  const firstRead = await reader.read();
  if (firstRead.done) {
    reader.releaseLock();
    state.audioDataReader = undefined;
    log("麦克风没有输出音频帧，跳过音频发布。");
    return;
  }
  const firstAudioData = firstRead.value;
  const audioConfig = {
    codec: AUDIO_CODEC,
    sampleRate: firstAudioData.sampleRate,
    numberOfChannels: firstAudioData.numberOfChannels,
  };
  let encoderClosed = false;

  let objectId = 0n;
  let sequence = 0n;
  const groupId = 0n;
  const captureTimestampsUs: bigint[] = [];

  const encoder = new AudioEncoder({
    output: (chunk) => {
      if (encoderClosed) {
        return;
      }
      const createdAt = performance.now();
      const encodeTimestampUs = BigInt(wallClockTimestampUs());
      const captureTimestampUs = captureTimestampsUs.shift() ?? encodeTimestampUs;
      const payload = encodeAudioPayload(chunk, audioConfig);
      const header = {
        track: "microphone/main/audio",
        groupId,
        objectId,
        sequence,
        captureTimestampUs,
        encodeTimestampUs,
        sendTimestampUs: 0n,
        durationUs: chunk.duration === null ? undefined : BigInt(chunk.duration),
        priority: "audio" as const,
        payloadKind: "encoded_audio_batch" as const,
      };

      objectId += 1n;
      sequence += 1n;
      state.encodedAudioObjects += 1;
      state.encodedAudioBytes += payload.byteLength;
      void sendObject(header, payload, "audio", createdAt);
      scheduleMetricsRender();
    },
    error: (error) => {
      encoderClosed = true;
      if (state.audioEncoder === encoder) {
        state.audioEncoder = undefined;
      }
      log(`AudioEncoder 错误：${error.message}`);
    },
  });

  encoder.configure({
    codec: audioConfig.codec,
    sampleRate: audioConfig.sampleRate,
    numberOfChannels: audioConfig.numberOfChannels,
    bitrate: 64_000,
  });
  state.audioEncoder = encoder;

  captureTimestampsUs.push(BigInt(wallClockTimestampUs()));
  encoder.encode(firstAudioData);
  firstAudioData.close();
  const pump = async () => {
    while (state.clientState === "publishing" && !encoderClosed) {
      const { done, value } = await reader.read();
      if (done) break;
      try {
        captureTimestampsUs.push(BigInt(wallClockTimestampUs()));
        encoder.encode(value);
      } catch (error) {
        encoderClosed = true;
        log(`音频编码停止：${String(error)}`);
      } finally {
        value.close();
      }
    }
    if (state.audioDataReader === reader) {
      state.audioDataReader = undefined;
    }
    reader.releaseLock();
  };
  void pump().catch((error) => log(`音频编码循环退出：${String(error)}`));
  log(
    `WebCodecs Opus 音频编码已启动：${audioConfig.sampleRate} Hz / ${audioConfig.numberOfChannels} ch。`,
  );
}

async function publish() {
  try {
    if (state.clientState === "publishing" || state.clientState === "subscribing") {
      await stopMediaPipeline(false);
    }
    saveConnectionConfig({ silent: true, forceStateSync: true });
    if (!state.localStream || state.localStreamSource !== connectionConfig.publishSource) {
      await startPreview();
    }

    await createSession("publisher");
    state.clientState = "connecting_media";
    await connectPublisherTransport();
    state.clientState = "publishing";
    state.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;
    state.datagramPreferredObjects = 0;
    state.datagramFallbackObjects = 0;
    state.streamSentObjects = 0;
    state.lastCongestionSummaryAt = undefined;
    await startVideoEncoder();
    await startAudioEncoder();
    log(`开始编码音视频并通过 WebTransport 发送 MoqCast object，视频 delta=${transportModeLabel(state.videoDeltaTransportMode)}。`);
    render();
  } catch (error) {
    state.clientState = "failed";
    log(`发布启动失败：${String(error)}`);
    render();
    throw error;
  }
}

async function subscribe() {
  try {
    if (state.clientState === "publishing" || state.clientState === "subscribing") {
      await stopMediaPipeline(false);
    }
    resetReceiveMetrics();
    await unlockAudioOutput();
    await createSession("subscriber");
    state.clientState = "connecting_media";
    state.subscribeStartedAt = performance.now();
    state.firstFrameMs = undefined;
    state.waitingForKeyframe = true;
    await connectSubscriberTransport();
    state.clientState = "subscribing";
    log("开始通过 WebTransport 接收 Relay 下发的 MoqCast object。");
    render();
  } catch (error) {
    state.clientState = "failed";
    log(`观看启动失败：${String(error)}`);
    render();
    throw error;
  }
}

function render() {
  const app = document.querySelector<HTMLDivElement>("#app");
  if (!app) return;

  if (!hasRenderedShell) {
    app.innerHTML = `
    <section class="shell">
      <header>
        <div>
          <p class="eyebrow">MoqCast Web MVP</p>
          <h1>Media over QUIC 发布与观看 Demo</h1>
        </div>
        <span id="clientStatus" class="status"></span>
      </header>

      <section class="stage">
        <div class="remote-pane video-pane">
          <div class="pane-heading"><span>远端观看</span><span id="watchTrackLabel">${escapeHtml(state.selectedTrack)}</span></div>
          <canvas id="remoteCanvas" width="${VIDEO_WIDTH}" height="${VIDEO_HEIGHT}" aria-label="远端视频画面"></canvas>
          <div class="local-preview video-pane">
            <span>本地预览</span>
            <video id="localPreview" autoplay playsinline muted></video>
          </div>
        </div>
        <aside class="control-panel">
          <label class="field">
            <span>发布源</span>
            <select id="publishSource">
              <option value="camera">摄像头</option>
              <option value="screen">共享屏幕</option>
            </select>
          </label>
          <div class="controls">
            <button id="preview">预览设备</button>
            <button id="publish">开始发布</button>
            <button id="subscribe">开始观看</button>
            <button id="stop">停止媒体</button>
            <button id="release">释放设备</button>
          </div>
          <label class="field">
            <span>观看 Track</span>
            <select id="trackSelect"></select>
          </label>
          <dl>
            <div><dt>目标</dt><dd id="videoProfileSummary">${transportModeLabel(state.videoDeltaTransportMode)}, ${currentVideoProfile().label}</dd></div>
            <div><dt>媒体</dt><dd>WebTransport + WebCodecs + MOQT</dd></div>
            <div><dt>对象</dt><dd>encoded frame per object</dd></div>
            <div><dt>信令</dt><dd id="sessionId">未连接</dd></div>
            <div><dt>Track Catalog</dt><dd id="trackCatalog">等待发布</dd></div>
          </dl>
        </aside>
      </section>

      <section class="config-panel">
        <div class="panel-heading">
          <div><h2>推流 / 拉流配置</h2><p>修改后保存；正在进行的会话需停止后重新发起。</p></div>
          <button id="saveConfig" type="button">保存配置</button>
        </div>
        <div class="config-grid">
          <label class="field"><span>信令 HTTP 地址</span><input id="signalingBaseUrl" type="url" required></label>
          <label class="field"><span>信令 WebSocket 地址</span><input id="signalingWsUrl" type="url" required></label>
          <label class="field"><span>Relay Stats 地址（本地可选）</span><input id="relayStatsUrl" type="url"></label>
          <label class="field"><span>租户 ID</span><input id="tenantId" type="text" required></label>
          <label class="field"><span>房间 ID</span><input id="roomId" type="text" required></label>
          <label class="field"><span>发布者 ID</span><input id="userId" type="text" required></label>
          <label class="field"><span>拉流目标发布者 ID</span><input id="targetPublisherId" type="text" required></label>
          <label class="field">
            <span>视频 Delta 传输</span>
            <select id="videoDeltaTransportMode">
              <option value="stream_first">Stream-first</option>
              <option value="datagram_first">Datagram-first 实验</option>
            </select>
          </label>
          <label class="field"><span>视频分辨率宽度</span><input id="videoWidth" type="number" min="160" max="3840" step="2" required></label>
          <label class="field"><span>视频分辨率高度</span><input id="videoHeight" type="number" min="120" max="2160" step="2" required></label>
          <label class="field"><span>视频帧率</span><input id="videoFps" type="number" min="1" max="60" step="1" required></label>
          <label class="field"><span>视频码率 (kbps)</span><input id="videoBitrateKbps" type="number" min="100" max="20000" step="50" required></label>
        </div>
      </section>

      <details class="advanced-options">
        <summary>高级选项 <span>统计信息、Relay 状态与运行日志</span></summary>
        <div class="advanced-content">
      <section class="metrics">
        <div><span>信令 RTT</span><strong id="signalHealthMs">-- ms</strong></div>
        <div><span>浏览器网络</span><strong id="browserNetworkType">--</strong></div>
        <div><span>浏览器 RTT</span><strong id="browserNetworkRtt">-- ms</strong></div>
        <div><span>浏览器下行</span><strong id="browserNetworkDownlink">-- Mbps</strong></div>
        <div><span>Save-Data</span><strong id="browserNetworkSaveData">--</strong></div>
        <div><span>WT RTT</span><strong id="mediaTransportRtt">-- ms</strong></div>
        <div><span>WT 平滑 RTT</span><strong id="mediaTransportSmoothedRtt">-- ms</strong></div>
        <div><span>WT 最小 RTT</span><strong id="mediaTransportMinRtt">-- ms</strong></div>
        <div><span>WT 估算发送</span><strong id="mediaTransportSendRate">-- kbps</strong></div>
        <div><span>WT Datagram</span><strong id="mediaTransportDatagrams">-- / --</strong></div>
        <div><span>WT 丢包</span><strong id="mediaTransportLoss">--</strong></div>
      </section>
      <section class="metrics">
        <div><span>首帧</span><strong id="firstFrameMs">-- ms</strong></div>
        <div><span>接收延迟</span><strong id="latencyMs">-- ms</strong></div>
        <div><span>解码延迟</span><strong id="decodeLatencyMs">-- ms</strong></div>
        <div><span>绘制延迟</span><strong id="paintLatencyMs">-- ms</strong></div>
        <div><span>A/V 偏差</span><strong id="avSyncSkewMs">-- ms</strong></div>
        <div><span>A/V 恢复提示</span><strong id="avSyncCorrections">0</strong></div>
        <div><span>视频 Profile</span><strong id="videoProfile">p720_mid</strong></div>
        <div><span>Profile 持续</span><strong id="videoProfileAge">0s</strong></div>
        <div><span>Delta 传输</span><strong id="videoDeltaTransportModeMetric">Stream-first</strong></div>
        <div><span>Datagram 首选</span><strong id="datagramPreferredObjects">0</strong></div>
        <div><span>Datagram 回退</span><strong id="datagramFallbackObjects">0</strong></div>
        <div><span>Stream 发送</span><strong id="streamSentObjects">0</strong></div>
        <div><span>编码 FPS</span><strong id="encodeFps">0.0</strong></div>
        <div><span>绘制 FPS</span><strong id="paintFps">0.0</strong></div>
        <div><span>发送码率</span><strong id="sendKbps">0 kbps</strong></div>
        <div><span>接收码率</span><strong id="receiveKbps">0 kbps</strong></div>
        <div><span>视频对象</span><strong id="encodedVideoObjects">0</strong></div>
        <div><span>音频对象</span><strong id="encodedAudioObjects">0</strong></div>
        <div><span>发送对象</span><strong id="sentObjects">0</strong></div>
        <div><span>发送字节</span><strong id="sentBytes">0 KB</strong></div>
        <div><span>接收对象</span><strong id="receivedObjects">0</strong></div>
        <div><span>接收字节</span><strong id="receivedBytes">0 KB</strong></div>
        <div><span>接收缓冲</span><strong id="receiveBufferedBytes">0 B</strong></div>
        <div><span>最近 Track</span><strong id="lastReceivedTrack">--</strong></div>
        <div><span>解码帧</span><strong id="decodedFrames">0</strong></div>
        <div><span>解码 FPS</span><strong id="decodeFps">0.0</strong></div>
        <div><span>绘制帧</span><strong id="paintedFrames">0</strong></div>
        <div><span>解码错误</span><strong id="decodeErrors">0</strong></div>
        <div><span>收到音频</span><strong id="receivedAudioObjects">0</strong></div>
        <div><span>音频字节</span><strong id="receivedAudioBytes">0 KB</strong></div>
        <div><span>音频解码</span><strong id="decodedAudioFrames">0</strong></div>
        <div><span>音频播放</span><strong id="playedAudioFrames">0</strong></div>
        <div><span>音频输出</span><strong id="audioContextState">none</strong></div>
        <div><span>音频配置</span><strong id="lastAudioConfig">--</strong></div>
        <div><span>播放队列</span><strong id="activeAudioSources">0</strong></div>
        <div><span>Jitter Buffer</span><strong id="audioJitterState">unsupported</strong></div>
        <div><span>Jitter 队列</span><strong id="audioJitterQueue">0 ms</strong></div>
        <div><span>Jitter 欠载</span><strong id="audioJitterUnderflows">0</strong></div>
        <div><span>Jitter 丢帧</span><strong id="audioJitterDropped">0</strong></div>
        <div><span>音频错误</span><strong id="audioDecodeErrors">0</strong></div>
        <div><span>待发送</span><strong id="pendingObjects">0</strong></div>
        <div><span>待发送字节</span><strong id="pendingBytes">0 KB</strong></div>
        <div><span>最高待发送</span><strong id="maxPendingObjects">0</strong></div>
        <div><span>写入耗时</span><strong id="lastWriteMs">-- ms</strong></div>
        <div><span>写入 P50</span><strong id="writeP50Ms">0 ms</strong></div>
        <div><span>写入 P95</span><strong id="writeP95Ms">0 ms</strong></div>
        <div><span>最高写入</span><strong id="maxWriteMs">0 ms</strong></div>
        <div><span>Object Age</span><strong id="lastObjectAgeMs">-- ms</strong></div>
        <div><span>最高 Age</span><strong id="maxObjectAgeMs">0 ms</strong></div>
        <div><span>拥塞状态</span><strong id="congestionState">Normal</strong></div>
        <div><span>候选状态</span><strong id="congestionCandidateState">--</strong></div>
        <div><span>状态持续</span><strong id="congestionStateAge">0s</strong></div>
        <div><span>丢弃对象</span><strong id="droppedObjects">0</strong></div>
        <div><span>丢弃 Delta</span><strong id="droppedVideoDeltaObjects">0</strong></div>
        <div><span>丢弃原因</span><strong id="dropReasons">--</strong></div>
        <div><span>关键帧请求</span><strong id="keyframeRequestsSent">0</strong></div>
        <div><span>收到请求</span><strong id="keyframeRequestsReceived">0</strong></div>
        <div><span>QoE 上报</span><strong id="qoeReportsSent">0</strong></div>
        <div><span>QoE 接收</span><strong id="qoeReportsReceived">0</strong></div>
        <div><span>QoE 建议</span><strong id="qoeAdaptationRequestsReceived">0</strong></div>
        <div><span>远端压力</span><strong id="remoteCongestion">--</strong></div>
      </section>

      <section class="relay-panel">
        <div class="relay-heading">
          <h2>Relay Stats</h2>
          <span id="relayStatsStatus">等待统计</span>
        </div>
        <div class="relay-grid">
          <div><span>活跃发布者</span><strong id="relayActivePublishers">0</strong></div>
          <div><span>活跃观看者</span><strong id="relayActiveSubscribers">0</strong></div>
          <div><span>Ingest 对象</span><strong id="relayIngestedObjects">0</strong></div>
          <div><span>Ingest 字节</span><strong id="relayIngestedBytes">0 KB</strong></div>
          <div><span>Fanout 对象</span><strong id="relayFanoutObjects">0</strong></div>
          <div><span>Fanout 字节</span><strong id="relayFanoutBytes">0 KB</strong></div>
          <div><span>Replay 对象</span><strong id="relayReplayObjects">0</strong></div>
          <div><span>Replay 缓存</span><strong id="relayReplayGroups">0 groups</strong></div>
          <div><span>断开的观看者</span><strong id="relayDroppedSubscribers">0</strong></div>
          <div><span>Fanout 入队</span><strong id="relayQueuedFanoutObjects">0</strong></div>
          <div><span>队列丢 Delta</span><strong id="relayQueueDroppedDelta">0</strong></div>
          <div><span>队列丢关键</span><strong id="relayQueueDroppedNonDelta">0</strong></div>
          <div><span>慢观看者</span><strong id="relaySlowSubscribers">0</strong></div>
          <div><span>慢观看断开</span><strong id="relaySlowSubscriberDisconnects">0</strong></div>
          <div><span>Datagram 上行</span><strong id="relayDatagramIngest">0</strong></div>
          <div><span>Datagram 下发</span><strong id="relayDatagramFanout">0</strong></div>
          <div><span>Datagram 失败</span><strong id="relayDatagramFailures">0</strong></div>
          <div><span>Stream 下发</span><strong id="relayStreamFanout">0</strong></div>
        </div>
        <div class="relay-details">
          <div>
            <h3>Track 明细</h3>
            <div id="relayTrackStats" class="detail-list">等待 track</div>
          </div>
          <div>
            <h3>Subscriber 明细</h3>
            <div id="relaySubscriberStats" class="detail-list">等待 subscriber</div>
          </div>
        </div>
      </section>

      <section class="logs-panel">
        <div class="logs-heading"><h2>运行日志</h2><button id="clearLogs" type="button">清空</button></div>
        <div id="logs" class="logs" role="log" aria-live="polite"></div>
      </section>
        </div>
      </details>
    </section>
  `;
    hasRenderedShell = true;

    document.querySelector("#preview")?.addEventListener("click", () => {
      startPreview().catch((error) => log(`设备预览失败：${String(error)}`));
    });
    document.querySelector("#publish")?.addEventListener("click", () => {
      publish().catch((error) => log(`发布失败：${String(error)}`));
    });
    document.querySelector("#subscribe")?.addEventListener("click", () => {
      subscribe().catch((error) => log(`观看失败：${String(error)}`));
    });
    document.querySelector("#stop")?.addEventListener("click", () => {
      stopMediaPipeline(false).catch((error) => log(`停止失败：${String(error)}`));
    });
    document.querySelector("#release")?.addEventListener("click", () => {
      stopMediaPipeline(true).catch((error) => log(`释放设备失败：${String(error)}`));
    });
    document.querySelector("#trackSelect")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      state.selectedTrack = select.value;
      log(`已选择观看 Track：${state.selectedTrack}`);
      render();
    });
    document.querySelector("#publishSource")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      if (!isPublishSource(select.value) || connectionConfig.publishSource === select.value) {
        return;
      }
      connectionConfig = { ...connectionConfig, publishSource: select.value };
      localStorage.setItem(CLIENT_CONFIG_STORAGE_KEY, JSON.stringify(connectionConfig));
      if (
        state.localStream &&
        (state.clientState === "idle" || state.clientState === "closed" || state.clientState === "failed")
      ) {
        releaseLocalStream();
      }
      log(`发布源已切换为：${select.value === "screen" ? "共享屏幕" : "摄像头"}。`);
      render();
    });
    document.querySelector("#videoDeltaTransportMode")?.addEventListener("change", () => {
      if (state.clientState === "publishing") {
        log("视频 Delta 传输配置已修改；当前发布会话不会热切换，停止后重新发布生效。");
      }
    });
    document.querySelector("#saveConfig")?.addEventListener("click", () => saveConnectionConfig());
    document.querySelector("#clearLogs")?.addEventListener("click", () => {
      state.logs = [];
      render();
    });
  }

  const preview = document.querySelector<HTMLVideoElement>("#localPreview");
  if (preview && state.localStream && preview.srcObject !== state.localStream) {
    preview.srcObject = state.localStream;
  }

  updateText("#clientStatus", state.clientState);
  updateText("#sessionId", state.session?.session_id ?? "未连接");
  updateText("#videoProfileSummary", `${transportModeLabel(state.videoDeltaTransportMode)}, ${currentVideoProfile().label}`);
  updateText("#trackCatalog", trackCatalogText());
  updateText("#watchTrackLabel", state.selectedTrack);
  updateTrackSelect();
  updateConnectionConfigForm();
  updateButtonState();
  updateMetrics();
  updateRelayStats();
  const logs = document.querySelector<HTMLElement>("#logs");
  if (logs) {
    logs.innerHTML =
      state.logs.map((item) => `<p>${escapeHtml(item)}</p>`).join("") || "<p>等待操作...</p>";
  }
}

function updateButtonState() {
  const busy = state.clientState === "signaling" || state.clientState === "connecting_media";
  const active = state.clientState === "publishing" || state.clientState === "subscribing";
  setButtonDisabled("#preview", busy || active);
  setButtonDisabled("#publish", busy || state.clientState === "publishing");
  setButtonDisabled("#subscribe", busy || state.clientState === "subscribing");
  setButtonDisabled("#stop", !active);
  setButtonDisabled("#release", busy);
}

function updateTrackSelect() {
  const select = document.querySelector<HTMLSelectElement>("#trackSelect");
  if (!select) {
    return;
  }
  const tracks = state.availableTracks.length
    ? state.availableTracks
    : [
        {
          namespace: { ...connectionNamespace(), publisher_id: connectionConfig.targetPublisherId },
          track: state.selectedTrack,
          kind: "video" as const,
          codec: VIDEO_CODEC,
        },
      ];
  const nextHtml = tracks
    .map(
      (track) =>
        `<option value="${escapeHtml(track.track)}">${escapeHtml(track.track)} (${escapeHtml(track.codec)})</option>`,
    )
    .join("");
  if (select.innerHTML !== nextHtml) {
    select.innerHTML = nextHtml;
  }
  if (select.value !== state.selectedTrack) {
    select.value = state.selectedTrack;
  }
}

function updateConnectionConfigForm() {
  const values: Array<[string, string]> = [
    ["#signalingBaseUrl", connectionConfig.signalingBaseUrl],
    ["#signalingWsUrl", connectionConfig.signalingWsUrl],
    ["#relayStatsUrl", connectionConfig.relayStatsUrl],
    ["#tenantId", connectionConfig.tenantId],
    ["#roomId", connectionConfig.roomId],
    ["#userId", connectionConfig.userId],
    ["#targetPublisherId", connectionConfig.targetPublisherId],
    ["#publishSource", connectionConfig.publishSource],
    ["#videoDeltaTransportMode", connectionConfig.videoDeltaTransportMode],
    ["#videoWidth", String(connectionConfig.videoWidth)],
    ["#videoHeight", String(connectionConfig.videoHeight)],
    ["#videoFps", String(connectionConfig.videoFps)],
    ["#videoBitrateKbps", String(connectionConfig.videoBitrateKbps)],
  ];
  for (const [selector, value] of values) {
    const input = document.querySelector<HTMLInputElement | HTMLSelectElement>(selector);
    if (input && document.activeElement !== input && input.value !== value) {
      input.value = value;
    }
  }
}

function requiredConfigValue(selector: string, label: string) {
  const input = document.querySelector<HTMLInputElement>(selector);
  const value = input?.value.trim();
  if (!value) {
    throw new Error(`${label}不能为空`);
  }
  return value;
}

function requiredPositiveInteger(selector: string, label: string, min: number, max: number) {
  const value = Number(requiredConfigValue(selector, label));
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new Error(`${label}需为 ${min} 至 ${max} 的整数`);
  }
  return value;
}

function saveConnectionConfig(options: { silent?: boolean; forceStateSync?: boolean } = {}) {
  try {
    const signalingBaseUrl = trimTrailingSlash(requiredConfigValue("#signalingBaseUrl", "信令 HTTP 地址"));
    const signalingWsUrl = requiredConfigValue("#signalingWsUrl", "信令 WebSocket 地址");
    const relayStatsUrl = document.querySelector<HTMLInputElement>("#relayStatsUrl")?.value.trim() ?? "";
    new URL(signalingBaseUrl);
    new URL(signalingWsUrl);
    if (relayStatsUrl) new URL(relayStatsUrl);
    const videoWidth = requiredPositiveInteger("#videoWidth", "视频分辨率宽度", 160, 3840);
    const videoHeight = requiredPositiveInteger("#videoHeight", "视频分辨率高度", 120, 2160);
    const videoFps = requiredPositiveInteger("#videoFps", "视频帧率", 1, 60);
    const videoBitrateKbps = requiredPositiveInteger("#videoBitrateKbps", "视频码率", 100, 20_000);
    const publishSource = document.querySelector<HTMLSelectElement>("#publishSource")?.value;
    const videoDeltaTransportMode = document.querySelector<HTMLSelectElement>("#videoDeltaTransportMode")?.value;
    connectionConfig = {
      signalingBaseUrl,
      signalingWsUrl,
      relayStatsUrl,
      tenantId: requiredConfigValue("#tenantId", "租户 ID"),
      roomId: requiredConfigValue("#roomId", "房间 ID"),
      userId: requiredConfigValue("#userId", "发布者 ID"),
      targetPublisherId: requiredConfigValue("#targetPublisherId", "拉流目标发布者 ID"),
      publishSource: isPublishSource(publishSource) ? publishSource : connectionConfig.publishSource,
      videoDeltaTransportMode: isVideoDeltaTransportMode(videoDeltaTransportMode)
        ? videoDeltaTransportMode
        : connectionConfig.videoDeltaTransportMode,
      videoProfile: connectionConfig.videoProfile,
      videoWidth,
      videoHeight,
      videoFps,
      videoBitrateKbps,
    };
    connectionConfig.videoProfile = VIDEO_PROFILES.some((profile) => profile.id === connectionConfig.videoProfile)
      ? connectionConfig.videoProfile
      : (isPublicDeployment() ? PUBLIC_DEFAULT_VIDEO_PROFILE : LOCAL_DEFAULT_VIDEO_PROFILE);
    browserClient = new MoqCastBrowserClient({
      signalingBaseUrl: connectionConfig.signalingBaseUrl,
      signalingWsUrl: connectionConfig.signalingWsUrl,
    });
    localStorage.setItem(CLIENT_CONFIG_STORAGE_KEY, JSON.stringify(connectionConfig));
    localStorage.setItem("moqcast.userId", connectionConfig.userId);
    if (
      options.forceStateSync ||
      state.clientState === "idle" ||
      state.clientState === "closed" ||
      state.clientState === "failed"
    ) {
      state.videoProfile = connectionConfig.videoProfile;
      state.useConfiguredVideoSettings = true;
      state.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;
    }
    if (!options.silent) {
      log("推流 / 拉流配置已保存。");
    }
    void fetchRelayStats();
    render();
  } catch (error) {
    log(`配置保存失败：${String(error)}`);
    if (options.silent) {
      throw error;
    }
  }
}

function trackCatalogText() {
  if (!state.availableTracks.length) {
    return "等待发布";
  }
  return `${state.availableTracks.length} 个可观看 track`;
}

function setButtonDisabled(selector: string, disabled: boolean) {
  const button = document.querySelector<HTMLButtonElement>(selector);
  if (button) {
    button.disabled = disabled;
  }
}

function scheduleMetricsRender() {
  if (metricsRenderPending) {
    return;
  }
  metricsRenderPending = true;
  window.setTimeout(() => {
    metricsRenderPending = false;
    updateMetrics();
  }, 250);
}

function updateMetrics() {
  updateDerivedMetrics();
  updateText("#signalHealthMs", formatOptionalNumber(state.networkProbe?.signalingHealthMs, " ms"));
  updateText("#browserNetworkType", state.networkProbe?.browser?.effectiveType ?? "--");
  updateText("#browserNetworkRtt", formatOptionalNumber(state.networkProbe?.browser?.rttMs, " ms"));
  updateText(
    "#browserNetworkDownlink",
    state.networkProbe?.browser?.downlinkMbps === undefined ? "-- Mbps" : `${state.networkProbe.browser.downlinkMbps.toFixed(1)} Mbps`,
  );
  updateText("#browserNetworkSaveData", state.networkProbe?.browser?.saveData === undefined ? "--" : String(state.networkProbe.browser.saveData));
  updateText("#mediaTransportRtt", formatOptionalNumber(state.mediaTransportStats?.rttMs, " ms"));
  updateText("#mediaTransportSmoothedRtt", formatOptionalNumber(state.mediaTransportStats?.smoothedRttMs, " ms"));
  updateText("#mediaTransportMinRtt", formatOptionalNumber(state.mediaTransportStats?.minRttMs, " ms"));
  updateText(
    "#mediaTransportSendRate",
    state.mediaTransportStats?.estimatedSendRateKbps === undefined
      ? "-- kbps"
      : `${state.mediaTransportStats.estimatedSendRateKbps.toFixed(1)} kbps`,
  );
  updateText(
    "#mediaTransportDatagrams",
    `${state.mediaTransportStats?.datagramsSent ?? "--"} / ${state.mediaTransportStats?.datagramsReceived ?? "--"}`,
  );
  updateText(
    "#mediaTransportLoss",
    state.mediaTransportStats?.packetsLost === undefined
      ? "--"
      : `${state.mediaTransportStats.packetsLost} packets`,
  );
  updateText("#encodedVideoObjects", String(state.encodedVideoObjects));
  updateText("#encodedAudioObjects", String(state.encodedAudioObjects));
  updateText("#sentObjects", String(state.sentObjects));
  updateText("#sentBytes", `${Math.round(state.sentBytes / 1024)} KB`);
  updateText("#receivedObjects", String(state.receivedObjects));
  updateText("#receivedBytes", `${Math.round(state.receivedBytes / 1024)} KB`);
  updateText("#receiveBufferedBytes", `${state.receiveBufferedBytes} B`);
  updateText("#lastReceivedTrack", state.lastReceivedTrack ?? "--");
  updateText("#decodedFrames", String(state.decodedFrames));
  updateText("#paintedFrames", String(state.paintedFrames));
  updateText("#decodeErrors", String(state.decodeErrors));
  updateText("#receivedAudioObjects", String(state.receivedAudioObjects));
  updateText("#receivedAudioBytes", formatBytes(state.receivedAudioBytes));
  updateText("#decodedAudioFrames", String(state.decodedAudioFrames));
  updateText("#playedAudioFrames", String(state.playedAudioFrames));
  updateText("#audioContextState", state.audioContextState);
  updateText("#lastAudioConfig", state.lastAudioConfig ?? "--");
  const audioQueueMs = state.audioContext
    ? Math.round((state.audioJitterStats.queuedFrames / state.audioContext.sampleRate) * 1000)
    : 0;
  updateText(
    "#activeAudioSources",
    state.audioJitterState === "active" ? `${audioQueueMs} ms` : String(state.activeAudioSources.size),
  );
  updateText("#audioJitterState", state.audioJitterState);
  updateText("#audioJitterQueue", `${audioQueueMs} ms`);
  updateText("#audioJitterUnderflows", String(state.audioJitterStats.underflowFrames));
  updateText("#audioJitterDropped", String(state.audioJitterStats.droppedFrames));
  updateText("#audioDecodeErrors", String(state.audioDecodeErrors));
  updateText("#firstFrameMs", state.firstFrameMs === undefined ? "-- ms" : `${state.firstFrameMs} ms`);
  updateText("#latencyMs", state.lastLatencyMs === undefined ? "-- ms" : `${state.lastLatencyMs} ms`);
  updateText(
    "#decodeLatencyMs",
    state.lastDecodeLatencyMs === undefined ? "-- ms" : `${state.lastDecodeLatencyMs} ms`,
  );
  updateText(
    "#paintLatencyMs",
    state.lastPaintLatencyMs === undefined ? "-- ms" : `${state.lastPaintLatencyMs} ms`,
  );
  updateText(
    "#avSyncSkewMs",
    state.avSyncSkewMs === undefined ? "-- ms" : `${Math.round(state.avSyncSkewMs)} ms`,
  );
  updateText("#avSyncCorrections", String(state.avSyncCorrections));
  updateText("#videoProfile", currentVideoProfile().label);
  updateText("#videoProfileAge", `${((performance.now() - state.videoProfileSince) / 1000).toFixed(1)}s`);
  updateText("#videoDeltaTransportModeMetric", transportModeLabel(state.videoDeltaTransportMode));
  updateText("#datagramPreferredObjects", String(state.datagramPreferredObjects));
  updateText("#datagramFallbackObjects", String(state.datagramFallbackObjects));
  updateText("#streamSentObjects", String(state.streamSentObjects));
  updateText("#encodeFps", state.derived.encodeFps.toFixed(1));
  updateText("#decodeFps", state.derived.decodeFps.toFixed(1));
  updateText("#paintFps", state.derived.paintFps.toFixed(1));
  updateText("#sendKbps", `${formatMetric(state.derived.sendKbps)} kbps`);
  updateText("#receiveKbps", `${formatMetric(state.derived.receiveKbps)} kbps`);
  updateText("#pendingObjects", String(state.pendingObjects));
  updateText("#pendingBytes", formatBytes(state.pendingBytes));
  updateText("#maxPendingObjects", String(state.maxPendingObjects));
  updateText("#lastWriteMs", state.lastWriteMs === undefined ? "-- ms" : `${state.lastWriteMs.toFixed(1)} ms`);
  updateText("#writeP50Ms", `${state.writeP50Ms.toFixed(1)} ms`);
  updateText("#writeP95Ms", `${state.writeP95Ms.toFixed(1)} ms`);
  updateText("#maxWriteMs", `${state.maxWriteMs.toFixed(1)} ms`);
  updateText("#lastObjectAgeMs", state.lastObjectAgeMs === undefined ? "-- ms" : `${state.lastObjectAgeMs.toFixed(1)} ms`);
  updateText("#maxObjectAgeMs", `${state.maxObjectAgeMs.toFixed(1)} ms`);
  updateText("#congestionState", congestionLabel(state.congestionState));
  updateText(
    "#congestionCandidateState",
    state.congestionCandidateState ? congestionLabel(state.congestionCandidateState) : "--",
  );
  updateText("#congestionStateAge", `${((performance.now() - state.congestionStateSince) / 1000).toFixed(1)}s`);
  updateText("#droppedObjects", String(state.droppedObjects));
  updateText("#droppedVideoDeltaObjects", String(state.droppedVideoDeltaObjects));
  updateText("#dropReasons", dropReasonText());
  updateText("#keyframeRequestsSent", String(state.keyframeRequestsSent));
  updateText("#keyframeRequestsReceived", String(state.keyframeRequestsReceived));
  updateText("#qoeReportsSent", String(state.qoeReportsSent));
  updateText("#qoeReportsReceived", String(state.qoeReportsReceived));
  updateText("#qoeAdaptationRequestsReceived", String(state.qoeAdaptationRequestsReceived));
  updateText(
    "#remoteCongestion",
    state.remoteCongestionState
      ? `${congestionLabel(state.remoteCongestionState)} / ${state.remoteCongestionSource ?? "--"} / ${state.remoteCongestionReason ?? "--"}`
      : "--",
  );
}

function updateRelayStats() {
  const stats = state.relayStats;
  if (!stats) {
    updateText(
      "#relayStatsStatus",
      connectionConfig.relayStatsUrl ? (state.relayStatsError ? "统计不可用" : "等待统计") : "未配置",
    );
    return;
  }

  updateText("#relayStatsStatus", "已连接");
  updateText("#relayActivePublishers", String(stats.active_publishers));
  updateText("#relayActiveSubscribers", String(stats.active_subscribers));
  updateText("#relayIngestedObjects", String(stats.ingested_objects));
  updateText("#relayIngestedBytes", formatBytes(stats.ingested_bytes));
  updateText("#relayFanoutObjects", String(stats.fanout_objects));
  updateText("#relayFanoutBytes", formatBytes(stats.fanout_bytes));
  updateText("#relayReplayObjects", String(stats.replay_objects));
  updateText("#relayReplayGroups", replayGroupText(stats));
  updateText("#relayDroppedSubscribers", String(stats.dropped_subscribers));
  updateText("#relayQueuedFanoutObjects", String(stats.queued_fanout_objects ?? 0));
  updateText("#relayQueueDroppedDelta", String(stats.subscriber_queue_dropped_delta ?? 0));
  updateText("#relayQueueDroppedNonDelta", String(stats.subscriber_queue_dropped_non_delta ?? 0));
  updateText("#relaySlowSubscribers", String(stats.slow_subscribers ?? 0));
  updateText("#relaySlowSubscriberDisconnects", String(stats.slow_subscriber_disconnects ?? 0));
  updateText(
    "#relayDatagramIngest",
    `${stats.ingested_datagram_objects ?? 0} / ${formatBytes(stats.ingested_datagram_bytes ?? 0)}`,
  );
  updateText("#relayDatagramFanout", String(stats.fanout_datagram_objects ?? 0));
  updateText("#relayDatagramFailures", String(stats.fanout_datagram_send_failures ?? 0));
  updateText("#relayStreamFanout", String(stats.fanout_stream_objects ?? 0));
  updateHtml("#relayTrackStats", relayTrackStatsHtml(stats));
  updateHtml("#relaySubscriberStats", relaySubscriberStatsHtml(stats));
}

function relayTrackStatsHtml(stats: RelayStatsResponse) {
  const tracks = stats.track_stats ?? [];
  if (!tracks.length) {
    return `<p>等待 track</p>`;
  }
  return tracks
    .map(
      (track) => `
        <p>
          <strong>${escapeHtml(track.namespace)} / ${escapeHtml(track.track)}</strong>
          ingest ${track.ingested_objects} / ${formatBytes(track.ingested_bytes)}，
          fanout ${track.fanout_objects} / ${formatBytes(track.fanout_bytes)}，
          datagram ${track.ingested_datagram_objects ?? 0} -> ${track.fanout_datagram_objects ?? 0}，
          stream ${track.fanout_stream_objects ?? 0}，
          drop delta ${track.subscriber_queue_dropped_delta}，
          dgram fail ${track.fanout_datagram_send_failures ?? 0}，
          slow ${track.slow_subscribers}
        </p>
      `,
    )
    .join("");
}

function relaySubscriberStatsHtml(stats: RelayStatsResponse) {
  const subscribers = stats.subscriber_stats ?? [];
  if (!subscribers.length) {
    return `<p>等待 subscriber</p>`;
  }
  return subscribers
    .map(
      (subscriber) => `
        <p>
          <strong>#${subscriber.subscriber_id}</strong>
          ${escapeHtml(subscriber.namespace)} / ${escapeHtml(subscriber.track)}，
          queue ${subscriber.queued_objects} / ${formatBytes(subscriber.queued_bytes)}，
          slow strikes ${subscriber.slow_strikes}，
          drop delta ${subscriber.dropped_delta}，
          ${subscriber.connected_seconds}s
        </p>
      `,
    )
    .join("");
}

function updateText(selector: string, value: string) {
  const element = document.querySelector<HTMLElement>(selector);
  if (element && element.textContent !== value) {
    element.textContent = value;
  }
}

function updateHtml(selector: string, value: string) {
  const element = document.querySelector<HTMLElement>(selector);
  if (element && element.innerHTML !== value) {
    element.innerHTML = value;
  }
}

function formatMetric(value: number) {
  if (!Number.isFinite(value)) {
    return "0";
  }
  if (value >= 100) {
    return value.toFixed(0);
  }
  return value.toFixed(1);
}

function formatBytes(value: number) {
  if (value >= 1024 * 1024) {
    return `${(value / 1024 / 1024).toFixed(1)} MB`;
  }
  return `${Math.round(value / 1024)} KB`;
}

function dropReasonText() {
  const entries = [
    ["writer", state.dropReasons.writer_missing],
    ["pending", state.dropReasons.pending_limit],
    ["age", state.dropReasons.object_age],
    ["slow", state.dropReasons.writer_slow],
    ["severe", state.dropReasons.severe_congestion],
    ["dependency", state.dropReasons.dependency],
    ["encoder", state.dropReasons.encoder_queue],
    ["decoder", state.dropReasons.decoder_queue],
  ] satisfies Array<[string, number]>;
  const activeEntries = entries.filter(([, count]) => count > 0);
  if (!activeEntries.length) {
    return "--";
  }
  return activeEntries.map(([reason, count]) => `${reason}:${count}`).join(" / ");
}

function replayGroupText(stats: RelayStatsResponse) {
  const objects = stats.replay_groups.reduce((sum, group) => sum + group.objects, 0);
  const bytes = stats.replay_groups.reduce((sum, group) => sum + group.payload_bytes, 0);
  return `${stats.replay_groups.length} groups / ${objects} objects / ${formatBytes(bytes)}`;
}

function escapeHtml(value: string | undefined | null) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

function testSnapshot(): MoqCastTestSnapshot {
  return {
    client_state: state.clientState,
    session_role: state.sessionRole,
    session_id: state.session?.session_id,
    painted_frames: state.paintedFrames,
    decoded_frames: state.decodedFrames,
    decode_errors: state.decodeErrors,
    first_frame_ms: state.firstFrameMs,
    paint_latency_ms: state.lastPaintLatencyMs,
    pending_objects: state.pendingObjects,
    congestion_state: state.congestionState,
    video_profile: state.videoProfile,
    waiting_for_keyframe: state.waitingForKeyframe,
    dropped_objects: state.droppedObjects,
    dropped_video_delta_objects: state.droppedVideoDeltaObjects,
    decoder_queue_drops: state.dropReasons.decoder_queue,
    keyframe_requests_sent: state.keyframeRequestsSent,
    sent_objects: state.sentObjects,
    received_objects: state.receivedObjects,
    last_received_track: state.lastReceivedTrack,
    available_tracks: state.availableTracks.map((track) => track.track),
    logs: state.logs.slice(-30),
  };
}

window.MOQCAST_TEST = {
  snapshot: testSnapshot,
  drainPaintSamples: () => testPaintSamples.splice(0, testPaintSamples.length),
  clearPaintSamples: () => {
    testPaintSamples.length = 0;
  },
  setPhase: (phase) => {
    testPhase = phase.trim() || "unlabeled";
  },
  publish,
  subscribe,
  stop: (releaseDevices = false) => stopMediaPipeline(releaseDevices),
  setConfig: (patch) => {
    connectionConfig = { ...connectionConfig, ...patch };
    localStorage.setItem(CLIENT_CONFIG_STORAGE_KEY, JSON.stringify(connectionConfig));
    render();
    return { ...connectionConfig };
  },
};

render();
void probeSignalingHealth();
void fetchRelayStats();
window.setInterval(() => {
  void probeSignalingHealth();
  void fetchRelayStats();
  updateMediaTransportStats(state.mediaTransport);
  maybeSendQoeReport();
  maybeSendPublisherTelemetry();
  maybeLogCongestionSummary();
  updateMetrics();
}, 1000);
window.addEventListener("pagehide", closeMediaPipelineOnPageExit);
window.addEventListener("beforeunload", closeMediaPipelineOnPageExit);
