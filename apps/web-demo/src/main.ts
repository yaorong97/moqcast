import "./styles.css";
import {
  BrowserPublisher,
  BrowserSubscriber,
  DEFAULT_CONGESTION_POLICY,
  type DecodedMoqtObject,
  ENCODED_FRAME_OBJECT_FORMAT,
  MoqCastBrowserClient,
  MOQ_DRAFT_VERSION,
  browserConnectionInfo,
  isPublishSource,
  latencySinceCaptureMs,
  relayPressureForTrack,
  readWebTransportStats,
  trimTrailingSlash,
  type EncodedObjectHeader,
  type BrowserConnectionInfo,
  type CongestionPolicy,
  type MoqCastBrowserSession,
  type ObjectPriority,
  type PublishSource,
  type PublisherTelemetryReport,
  type RelayStatsResponse,
  type SessionResponse,
  type SignalingEvent,
  type TrackCatalogEntry,
  type WebTransportStatsSnapshot,
} from "@moqcast/web-sdk";
import { AudioPlayback, type AudioJitterStats } from "./audio-playback";
import {
  AUDIO_CHANNELS,
  AUDIO_CODEC,
  AUDIO_SAMPLE_RATE,
  CLIENT_CONFIG_STORAGE_KEY,
  advertisedVideoProfiles,
  connectionNamespace,
  configuredVideoProfile,
  defaultVideoProfileId,
  isVideoDeltaTransportMode,
  loadConnectionConfig,
  videoProfileById,
  videoProfileIndex,
  VIDEO_CODEC,
  VIDEO_PROFILES,
  type ConnectionConfig,
  type VideoDeltaTransportMode,
  type VideoProfile,
  type VideoProfileId,
} from "./app-config";
import {
  formatBytes,
} from "./demo-format";
import { DemoRenderer } from "./demo-render";
import type { ClientState } from "./demo-state";
import { MediaCaptureController } from "./media-capture";
import { MediaCodecsController, type AudioCodecConfig } from "./media-codecs";
import {
  calculateDerivedMetrics,
  makeMetricsSample,
  type DerivedMetrics,
  type MetricsSample,
} from "./metrics";
import {
  PublisherSendController,
  type CongestionRank,
  type CongestionState,
  type DropReason,
  type PendingMediaSend,
} from "./publisher-send-controller";
import { SignalingChannel } from "./signaling-channel";
import {
  installTestBridge,
  type MoqCastTestSnapshot,
  type PaintLatencySample,
} from "./test-bridge";
import { VideoRenderer } from "./video-renderer";

type MoqCastSignalingEvent = SignalingEvent<CongestionState>;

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

const MAX_TEST_PAINT_SAMPLES = 20_000;
let testPhase = "unlabeled";
const KEYFRAME_INTERVAL_MS = 1000;
const KEYFRAME_REQUEST_HOLD_MS = 1000;
function congestionPolicy(): CongestionPolicy {
  return state.session?.congestion_policy ?? DEFAULT_CONGESTION_POLICY;
}

const KEYFRAME_REQUEST_MIN_INTERVAL_MS = 800;
const QOE_REPORT_INTERVAL_MS = 2_000;
const AV_SYNC_CORRECTION_MIN_INTERVAL_MS = 1_000;
const AV_SYNC_MAX_SKEW_MS = 120;
const AV_SYNC_AUDIO_TRIM_MS = 10;
const QOE_ADAPTATION_MIN_INTERVAL_MS = 5_000;
const STALE_VIDEO_RECEIVE_LATENCY_MS = 3_000;
const VIDEO_DEBUG_LOG_INTERVAL = 30;
// Reliable stream delivery can tolerate a little more decoder queueing before
// forcing keyframe recovery. Short queue spikes are common on busy browsers,
// and resetting stream-first at 3 amplified tail latency with avoidable gaps.
const VIDEO_DECODER_QUEUE_DROP_THRESHOLDS: Record<VideoDeltaTransportMode, number> = {
  stream_first: 5,
  datagram_first: 3,
};
const AUDIO_DEBUG_LOG_INTERVAL = 50;

let connectionConfig: ConnectionConfig = loadConnectionConfig();
let browserClient = new MoqCastBrowserClient({
  signalingBaseUrl: connectionConfig.signalingBaseUrl,
  signalingWsUrl: connectionConfig.signalingWsUrl,
});
state.videoProfile = connectionConfig.videoProfile;
state.useConfiguredVideoSettings = true;
state.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;

const audioPlayback = new AudioPlayback({
  state: () => state,
  debugInterval: AUDIO_DEBUG_LOG_INTERVAL,
  correctionMinIntervalMs: AV_SYNC_CORRECTION_MIN_INTERVAL_MS,
  maxSkewMs: AV_SYNC_MAX_SKEW_MS,
  trimMs: AV_SYNC_AUDIO_TRIM_MS,
  log,
  debugMedia,
  shouldDebugMedia,
  scheduleMetricsRender,
});

const videoRenderer = new VideoRenderer({
  maxPaintSamples: MAX_TEST_PAINT_SAMPLES,
  state: () => state,
  phase: () => testPhase,
  onPaint: () => {
    audioPlayback.updateAvSyncSkew();
    scheduleMetricsRender();
  },
});

const publisherSendController = new PublisherSendController({
  state: () => state,
  congestionPolicy,
  currentVideoProfile,
  log,
  scheduleMetricsRender,
});

const mediaCapture = new MediaCaptureController({
  state: () => state,
  config: () => connectionConfig,
  currentVideoProfile,
  render,
  log,
  stopMediaPipeline,
});

const mediaCodecs = new MediaCodecsController({
  state: () => state,
  currentVideoProfile,
  configuredVideoProfileId: () => connectionConfig.videoProfile,
  sendObject,
  recordDrop,
  requestKeyframe,
  promoteCongestionImmediately,
  setDecodedVideoFrame: (frame, timing) => videoRenderer.setFrame(frame, timing),
  playDecodedAudio: (audioData) => audioPlayback.playDecodedAudio(audioData),
  scheduleMetricsRender,
  log,
  debugMedia,
  shouldDebugMedia,
  keyframeIntervalMs: KEYFRAME_INTERVAL_MS,
  staleVideoReceiveLatencyMs: STALE_VIDEO_RECEIVE_LATENCY_MS,
  videoDebugLogInterval: VIDEO_DEBUG_LOG_INTERVAL,
  audioDebugLogInterval: AUDIO_DEBUG_LOG_INTERVAL,
  videoDecoderQueueDropThresholds: VIDEO_DECODER_QUEUE_DROP_THRESHOLDS,
});

const demoRenderer = new DemoRenderer({
  state: () => state,
  config: () => connectionConfig,
  currentVideoProfile,
  congestionLabel,
  transportModeLabel,
  saveConnectionConfig: () => saveConnectionConfig(),
  updateDerivedMetrics,
  startPreview,
  publish,
  subscribe,
  stopMediaPipeline,
  releaseLocalStream,
  updatePublishSource: (source) => {
    connectionConfig = { ...connectionConfig, publishSource: source };
    localStorage.setItem(CLIENT_CONFIG_STORAGE_KEY, JSON.stringify(connectionConfig));
  },
  clearLogs: () => {
    state.logs = [];
  },
  log,
  isIdleForDeviceRelease: () =>
    state.clientState === "idle" || state.clientState === "closed" || state.clientState === "failed",
});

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

function currentVideoProfile() {
  if (state.useConfiguredVideoSettings) {
    return configuredVideoProfile(connectionConfig, state.videoProfile);
  }
  return videoProfileById(state.videoProfile);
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
  const configured = configuredVideoProfile(connectionConfig, state.videoProfile);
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

function selectedTrackEntry() {
  return state.availableTracks.find((track) => track.track === state.selectedTrack);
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
  audioPlayback.resetJitterBuffer();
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
  state.lastReceivedTrack = undefined;
  videoRenderer.reset();
}

function updateDerivedMetrics() {
  const result = calculateDerivedMetrics(state.metricsSample, {
    encodedVideoObjects: state.encodedVideoObjects,
    sentBytes: state.sentBytes,
    receivedBytes: state.receivedBytes,
    decodedFrames: state.decodedFrames,
    paintedFrames: state.paintedFrames,
  });
  if (result.derived) {
    state.derived = result.derived;
    state.metricsSample = result.sample;
  }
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
  await mediaCapture.startPreview();
}

function releaseLocalStream() {
  mediaCapture.releaseLocalStream();
}

async function createSession(role: "publisher" | "subscriber") {
  state.clientState = "signaling";
  render();
  const videoProfile = currentVideoProfile();
  const selectedTrack = role === "subscriber" ? selectedTrackEntry() : undefined;

  const browserSession = await browserClient.openSession({
    role,
    ...connectionNamespace(connectionConfig),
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
      video_codecs: advertisedVideoProfiles(connectionConfig, state.videoProfile).map((profile) => ({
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
  state.browserSession = browserSession;
  state.session = browserSession.session;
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
  state.signaling?.close();
  if (!state.session) {
    return;
  }
  const signaling = new SignalingChannel<CongestionState>();
  state.signaling = signaling;
  signaling.connect(state.session, (session) => browserClient.connectSignalingSocket(session), {
    onOpen: () => {
      log("WebSocket 信令已连接。");
      if (state.sessionRole === "publisher") {
        announcePublishedTracks();
      } else if (state.sessionRole === "subscriber") {
        requestKeyframe("subscriber_join");
      }
    },
    onEvent: (event, raw) => {
      log(`信令事件：${raw}`);
      handleSignalingEvent(event);
    },
    onClose: () => log("WebSocket 信令已关闭。"),
    onError: () => log("WebSocket 信令出错。"),
  });
}

async function closeSignalingSession() {
  const session = state.session;
  if (!session) {
    return;
  }
  try {
    const response = state.browserSession
      ? await state.browserSession.close()
      : await browserClient.closeSession(session);
    if (response && !response.ok && response.status !== 404) {
      log(`信令 session 关闭失败：${response.status}`);
    }
  } catch (error) {
    log(`信令 session 关闭请求失败：${String(error)}`);
  } finally {
    state.session = undefined;
    state.browserSession = undefined;
    state.sessionRole = undefined;
  }
}

function sendSignalingEvent(event: unknown) {
  return state.signaling?.send(event) ?? false;
}

function maybeSendPublisherTelemetry() {
  if (state.sessionRole !== "publisher" || state.clientState !== "publishing") {
    return;
  }
  if (!state.signaling?.isOpen) {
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
        ...connectionNamespace(connectionConfig),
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
        ...connectionNamespace(connectionConfig),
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
  const signaling = state.signaling;
  if (!signaling) {
    return;
  }
  if (state.sessionRole === "publisher" && signaling.isOpen) {
    announceUnpublishedTracks();
  }
  signaling.close();
  state.signaling = undefined;
}

function handleSignalingEvent(event: MoqCastSignalingEvent) {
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
  }
}

function consumeDecodedMediaObject(
  header: DecodedMoqtObject,
  consumed: number,
  receivedAtMs: number,
) {
  state.receivedObjects += 1;
  state.receivedBytes += consumed;
  state.lastReceivedTrack = state.selectedTrack;
  state.lastLatencyMs = latencySinceCaptureMs(header.captureTimestampUs, receivedAtMs);
  decodeMediaObject(header, receivedAtMs);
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
  state.mediaTransport?.close();
  const browserSession = state.browserSession;
  if (!browserSession) throw new Error("missing browser session");
  const media = await browserSession.connectMedia("publisher");
  const transport = media.transport;
  state.mediaTransport = transport;
  state.publisher = await browserSession.openPublisher({
    videoDeltaTransportMode: state.videoDeltaTransportMode,
    writeTimeoutMs: congestionPolicy().severe_write_p95_ms,
    onSend: (result) => {
      if (result.transport === "datagram") {
        state.datagramPreferredObjects += 1;
      } else if (result.fallbackToStream) {
        state.datagramFallbackObjects += 1;
      } else {
        state.streamSentObjects += 1;
      }
    },
  });
  updateMediaTransportStats(transport);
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
  const generation = ++state.subscriberTransportGeneration;
  state.mediaTransport?.close();
  const browserSession = state.browserSession;
  if (!browserSession) throw new Error("missing browser session");
  const media = await browserSession.connectMedia("subscriber");
  const transport = media.transport;
  state.mediaTransport = transport;
  if (generation !== state.subscriberTransportGeneration) {
    transport.close();
    return;
  }
  state.subscriber = await browserSession.openSubscriber({
    onObject: (object) => {
      if (generation !== state.subscriberTransportGeneration) return;
      const receivedAtMs = performance.now() + performance.timeOrigin;
      consumeDecodedMediaObject(object, object.payloadLen, receivedAtMs);
      scheduleMetricsRender();
    },
    onError: (error) => {
      if (generation === state.subscriberTransportGeneration) {
        log(`观看接收循环退出：${String(error)}`);
        scheduleSubscriberReconnect();
      }
    },
  });
  const subscribedAlias = await state.subscriber.subscribeTrack(state.selectedTrack);
  const subscribeRequestId = state.subscriber.subscribeRequestId;
  if (generation !== state.subscriberTransportGeneration) {
    transport.close();
    return;
  }
  log(`WebTransport 观看连接已建立，MOQT SUBSCRIBE 已确认（alias=${subscribedAlias}）。`);
  updateMediaTransportStats(transport);

  void state.subscriber.fetchJoining(subscribeRequestId).catch((error) => {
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
  if (state.clientState === "reconnecting") {
    return;
  }
  if (state.clientState === "publishing" || state.clientState === "subscribing") {
    state.clientState = "closed";
    render();
  }
}

function decodeMediaObject(object: DecodedMoqtObject, receivedAtMs: number) {
  mediaCodecs.decodeMediaObject(object, receivedAtMs);
}

function resetVideoDecoderForKeyframe(reason: string) {
  mediaCodecs.resetVideoDecoderForKeyframe(reason);
}

function requestKeyframe(reason: string) {
  if (state.sessionRole !== "subscriber") {
    return;
  }
  if (!state.signaling?.isOpen) {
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
  if (!state.signaling?.isOpen) {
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
  return relayPressureForTrack(
    state.relayStats,
    state.selectedTrack,
    selectedTrackEntry()?.namespace,
  );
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
  await audioPlayback.stop(stopTracks);

  await state.publisher?.close();
  state.publisher = undefined;
  state.subscriber?.close();
  state.subscriber = undefined;
  state.mediaTransport?.close({ closeCode: 0, reason: "client stop" });
  state.mediaTransport = undefined;

  closeSignalingSocket();

  if (stopTracks) {
    releaseLocalStream();
  }

  videoRenderer.closeLatestFrame();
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
    state.publisher?.close().catch(() => undefined);
    state.publisher = undefined;
    state.subscriber?.close();
    state.subscriber = undefined;
    state.mediaTransport?.close({ closeCode: 0, reason: "page exit" });
    state.mediaTransport = undefined;
    releaseLocalStream();
  } catch {
    // The browser may already be tearing down page resources.
  }
}

function recordDrop(priority: ObjectPriority, reason: DropReason) {
  publisherSendController.recordDrop(priority, reason);
}

function updateCongestionState() {
  publisherSendController.updateCongestionState();
}

function promoteCongestionImmediately(target: CongestionState, reason: string) {
  publisherSendController.promoteCongestionImmediately(target, reason);
}

function congestionRank(value: CongestionState): CongestionRank {
  return publisherSendController.congestionRank(value);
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
  return publisherSendController.desiredProfileForCongestion(congestionState);
}

function applyVideoProfile(profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") {
  publisherSendController.applyVideoProfile(profile, reason);
}

function requireFreshVideoKeyframe(track: string, reason: string) {
  publisherSendController.requireFreshVideoKeyframe(track, reason);
}

function shedSevereCongestion(reason: string) {
  publisherSendController.shedSevereCongestion(reason);
}

async function sendObject(
  header: EncodedObjectHeader,
  payload: Uint8Array,
  priority: ObjectPriority,
  createdAt = performance.now(),
) {
  await publisherSendController.sendObject(header, payload, priority, createdAt);
}

async function startVideoEncoder() {
  await mediaCodecs.startVideoEncoder();
}

async function startAudioEncoder() {
  await mediaCodecs.startAudioEncoder();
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
    await audioPlayback.unlockAudioOutput();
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
  demoRenderer.render();
}

function scheduleMetricsRender() {
  demoRenderer.scheduleMetricsRender();
}

function updateMetrics() {
  demoRenderer.updateMetrics();
}

function updateRelayStats() {
  demoRenderer.updateRelayStats();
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
      : defaultVideoProfileId();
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

window.MOQCAST_TEST = installTestBridge<MoqCastTestSnapshot, PaintLatencySample, ConnectionConfig>({
  snapshot: testSnapshot,
  drainPaintSamples: () => videoRenderer.drainPaintSamples(),
  clearPaintSamples: () => videoRenderer.clearPaintSamples(),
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
});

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
