import "./styles.css";
import {
  DEFAULT_CONGESTION_POLICY,
  MoqCastBrowserClient,
  browserConnectionInfo,
  isPublishSource,
  trimTrailingSlash,
  type EncodedObjectHeader,
  type CongestionPolicy,
  type ObjectPriority,
  type RelayStatsResponse,
} from "@moqcast/web-sdk";
import { AudioPlayback } from "./audio-playback";
import {
  CLIENT_CONFIG_STORAGE_KEY,
  loadConnectionConfig,
  type ConnectionConfig,
} from "./client-config";
import {
  configuredVideoProfile,
  defaultVideoProfileId,
  isVideoDeltaTransportMode,
  videoProfileById,
  VIDEO_CODEC,
  VIDEO_PROFILES,
  type VideoDeltaTransportMode,
  type VideoProfile,
  type VideoProfileId,
} from "./video-profiles";
import { UiRenderer } from "./ui-renderer";
import {
  createClientAppState,
  type ClientAppState,
} from "./client-state";
import {
  createClientLogEntry,
  downloadLogs,
  writeConsoleLog,
  type ClientLogLevel,
  type ClientLogSource,
} from "./client-logs";
import { MediaCaptureController } from "./media-capture";
import { MediaCodecsController } from "./media-codecs";
import { MediaTransportController } from "./media-transport-controller";
import { calculateDerivedMetrics } from "./metrics";
import {
  PublisherSendController,
  type CongestionRank,
  type CongestionState,
  type DropReason,
} from "./publisher-send-controller";
import { QoeTelemetryController } from "./qoe-telemetry";
import { SessionSignalingController } from "./session-signaling-controller";
import {
  installTestBridge,
  makeMoqCastTestSnapshot,
  type PaintLatencySample,
  type MoqCastTestSnapshot,
} from "./test-bridge";
import { VideoRenderer } from "./video-renderer";

const MAX_TEST_PAINT_SAMPLES = 20_000;
let testPhase = "unlabeled";
const KEYFRAME_INTERVAL_MS = 1000;
const KEYFRAME_REQUEST_HOLD_MS = 1000;
function congestionPolicy(): CongestionPolicy {
  return state.session.response?.congestion_policy ?? DEFAULT_CONGESTION_POLICY;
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
const state: ClientAppState = createClientAppState(connectionConfig);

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
  onPaint: (captureTimestampUs) => {
    if (captureTimestampUs !== undefined) audioPlayback.observeVideoFrame(captureTimestampUs);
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

let sessionSignaling: SessionSignalingController;
let qoeTelemetry: QoeTelemetryController;

const mediaCodecs = new MediaCodecsController({
  state: () => state,
  currentVideoProfile,
  configuredVideoProfileId: () => connectionConfig.videoProfile,
  sendObject,
  recordDrop,
  requestKeyframe: (reason) => sessionSignaling.requestKeyframe(reason),
  promoteCongestionImmediately,
  setDecodedVideoFrame: (frame, timing) => videoRenderer.setFrame(frame, timing),
  playDecodedAudio: (audioData) => audioPlayback.playDecodedAudio(audioData),
  onAudioReady: () => sessionSignaling.markAudioTrackReady(),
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

sessionSignaling = new SessionSignalingController({
  state: () => state,
  browserClient: () => browserClient,
  config: () => connectionConfig,
  currentVideoProfile,
  applyServerVideoProfilePolicy,
  onQoeReport: (event) => qoeTelemetry.handleQoeReport(event),
  onAdaptationRequest: (event) => qoeTelemetry.handleAdaptationRequest(event),
  render,
  scheduleMetricsRender,
  log,
  onAudioTracksChanged: () => { void mediaTransport.updateAudioSubscription(); },
  keyframeRequestHoldMs: KEYFRAME_REQUEST_HOLD_MS,
  keyframeRequestMinIntervalMs: KEYFRAME_REQUEST_MIN_INTERVAL_MS,
});

qoeTelemetry = new QoeTelemetryController({
  state: () => state,
  sendSignalingEvent: (event) => sessionSignaling.sendSignalingEvent(event),
  updateDerivedMetrics,
  scheduleMetricsRender,
  desiredProfileForCongestion,
  applyVideoProfile,
  shedSevereCongestion,
  congestionLabel,
  log,
  qoeReportIntervalMs: QOE_REPORT_INTERVAL_MS,
  adaptationMinIntervalMs: QOE_ADAPTATION_MIN_INTERVAL_MS,
  publisherTelemetryIntervalMs: 10_000,
});

const mediaTransport = new MediaTransportController({
  state: () => state,
  writeTimeoutMs: () => congestionPolicy().severe_write_p95_ms,
  decodeMediaObject: (object, receivedAtMs) => mediaCodecs.decodeMediaObject(object, receivedAtMs),
  resetVideoReception: () => mediaCodecs.resetVideoReception(),
  resetAudioReception: () => { mediaCodecs.resetAudioReception(); audioPlayback.resetJitterBuffer(); },
  requestKeyframe: (reason) => sessionSignaling.requestKeyframe(reason),
  render,
  scheduleMetricsRender,
  log,
  markPublisherTracksReady: () => sessionSignaling.markPublisherTracksReady(),
  subscriberReconnectDelayMs: 1_000,
});

const uiRenderer = new UiRenderer({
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
    state.view.logs = [];
    render();
  },
  exportLogs,
  log,
  isIdleForDeviceRelease: () =>
    state.session.clientState === "idle" || state.session.clientState === "closed" || state.session.clientState === "failed",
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
    state.transport.networkProbe = {
      at: performance.now(),
      signalingHealthMs: performance.now() - startedAt,
      browser: browserConnectionInfo(),
    };
  } catch {
    state.transport.networkProbe = {
      at: performance.now(),
      browser: browserConnectionInfo(),
    };
  }
  scheduleMetricsRender();
}

function currentVideoProfile() {
  if (state.adaptation.useConfiguredVideoSettings) {
    return configuredVideoProfile(connectionConfig, state.adaptation.videoProfile);
  }
  return videoProfileById(state.adaptation.videoProfile);
}

function applyServerVideoProfilePolicy() {
  const allowed = state.session.response?.selected.allowed_video_profiles ?? [];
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
  const configured = configuredVideoProfile(connectionConfig, state.adaptation.videoProfile);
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
  state.adaptation.videoProfile = fallback.id;
  state.adaptation.useConfiguredVideoSettings = false;
  log(`服务端 profile 策略限制为 ${fallback.label} 或更低，已应用该上限。`);
}

function log(message: string, level: ClientLogLevel = "info", source: ClientLogSource = "web-demo") {
  const entry = createClientLogEntry(message, level, source);
  state.view.logs.unshift(entry);
  state.view.logs = state.view.logs.slice(0, 300);
  writeConsoleLog(entry);
  render();
}

function debugMedia(message: string) {
  log(message, "debug", "media");
}

function exportLogs() {
  if (!state.view.logs.length) {
    log("当前没有可导出的日志。", "warn");
    return;
  }
  downloadLogs(state.view.logs);
}

function shouldDebugMedia(sequence: number, interval: number) {
  return sequence < 5 || sequence % interval === 0;
}

function resetReceiveMetrics() {
  mediaCodecs.resetVideoReception();
  state.counters.receivedObjects = 0;
  state.counters.receivedBytes = 0;
  state.counters.receiveBufferedBytes = 0;
  state.codec.decodedFrames = 0;
  state.counters.paintedFrames = 0;
  state.codec.decodeErrors = 0;
  state.codec.audioDecodeErrors = 0;
  state.counters.receivedAudioObjects = 0;
  state.counters.receivedAudioBytes = 0;
  state.codec.decodedAudioFrames = 0;
  state.audio.playedFrames = 0;
  state.audio.jitterStats = { queuedFrames: 0, renderedFrames: 0, underflowFrames: 0, droppedFrames: 0 };
  state.telemetry.lastReportedAudioJitterUnderflowFrames = 0;
  state.telemetry.lastReportedAudioJitterDroppedFrames = 0;
  state.codec.lastAudioConfig = undefined;
  audioPlayback.resetJitterBuffer();
  state.codec.firstFrameMs = undefined;
  state.codec.lastLatencyMs = undefined;
  state.codec.lastReceiveLatencyMs = undefined;
  state.codec.lastReceiveToDecodeMs = undefined;
  state.codec.lastDecodeLatencyMs = undefined;
  state.codec.lastPaintLatencyMs = undefined;
  state.codec.lastDecodeToPaintMs = undefined;
  state.audio.lastPlayoutLatencyMs = undefined;
  state.audio.lastCaptureTimestampUs = undefined;
  state.audio.avSyncSkewMs = undefined;
  state.audio.avSyncCorrections = 0;
  state.audio.lastAvSyncCorrectionAt = undefined;
  try {
    state.codec.audioDecoder?.close();
  } catch {
    // Decoder may already be closed.
  }
  state.codec.audioDecoder = undefined;
  state.codec.audioDecoderConfig = undefined;
  state.catalog.lastReceivedVideoTrack = undefined;
  videoRenderer.reset();
}

function updateDerivedMetrics() {
  const result = calculateDerivedMetrics(state.view.metricsSample, {
    encodedVideoObjects: state.counters.encodedVideoObjects,
    sentBytes: state.publisherSend.sentBytes,
    receivedBytes: state.counters.receivedBytes,
    decodedFrames: state.codec.decodedFrames,
    paintedFrames: state.counters.paintedFrames,
  });
  if (result.derived) {
    state.view.derived = result.derived;
    state.view.metricsSample = result.sample;
  }
}

async function fetchRelayStats() {
  if (!connectionConfig.relayStatsUrl) {
    state.catalog.relayStats = undefined;
    state.catalog.relayStatsError = undefined;
    updateRelayStats();
    return;
  }
  try {
    const response = await fetch(connectionConfig.relayStatsUrl, { cache: "no-store" });
    if (!response.ok) {
      throw new Error(`stats request failed: ${response.status}`);
    }
    state.catalog.relayStats = (await response.json()) as RelayStatsResponse;
    state.catalog.relayStatsError = undefined;
  } catch (error) {
    state.catalog.relayStatsError = String(error);
  }
  updateRelayStats();
}

async function startPreview() {
  await mediaCapture.startPreview();
}

function releaseLocalStream() {
  mediaCapture.releaseLocalStream();
}

async function stopMediaPipeline(stopTracks: boolean) {
  state.session.clientState = "closed";
  mediaTransport.stopSubscriberTracks();
  sessionSignaling.closeSignalingSocket();
  await sessionSignaling.closeSignalingSession();
  while (state.publisherSend.mediaSendDrainActive) {
    await new Promise((resolve) => window.setTimeout(resolve, 10));
  }

  await mediaCodecs.stop();
  await audioPlayback.stop(stopTracks);

  await state.transport.publisher?.close();
  state.transport.publisher = undefined;
  state.transport.subscriber?.close();
  state.transport.subscriber = undefined;
  state.transport.media?.close({ closeCode: 0, reason: "client stop" });
  state.transport.media = undefined;

  sessionSignaling.closeSignalingSocket();

  if (stopTracks) {
    releaseLocalStream();
  }

  videoRenderer.closeLatestFrame();
  state.publisherSend.pendingObjects = 0;
  state.publisherSend.pendingBytes = 0;
  state.publisherSend.mediaSendQueue = [];
  state.publisherSend.mediaSendDrainActive = false;
  state.publisherSend.maxPendingObjects = 0;
  state.publisherSend.lastWriteMs = undefined;
  state.publisherSend.writeP50Ms = 0;
  state.publisherSend.writeP95Ms = 0;
  state.publisherSend.maxWriteMs = 0;
  state.publisherSend.writeSamples = [];
  state.adaptation.congestionState = "normal";
  state.adaptation.congestionStateSince = performance.now();
  state.adaptation.congestionCandidateState = undefined;
  state.adaptation.congestionCandidateSince = performance.now();
  state.adaptation.lastObjectAgeMs = undefined;
  state.adaptation.maxObjectAgeMs = 0;
  state.adaptation.videoProfile = connectionConfig.videoProfile;
  state.adaptation.useConfiguredVideoSettings = true;
  state.adaptation.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;
  state.adaptation.videoProfileSince = performance.now();
  state.adaptation.videoProfileTransitionCount = 0;
  state.adaptation.healthyRecoverySince = undefined;
  state.adaptation.healthyRecoveryScore = 0;
  state.adaptation.lastVideoProfileChangeDrops = state.publisherSend.droppedObjects;
  state.adaptation.lastVideoProfileChangePlaybackGaps = state.adaptation.videoDecodeGapCount;
  state.adaptation.lastVideoProfileChangeRemoteAdaptations = state.telemetry.qoeAdaptationRequestsReceived;
  state.adaptation.forceNextKeyframe = false;
  state.adaptation.dropVideoDeltasUntilKeyframe = false;
  state.telemetry.keyframeRequestsSent = 0;
  state.telemetry.keyframeRequestsReceived = 0;
  state.telemetry.lastKeyframeRequestAt = undefined;
  state.telemetry.qoeReportsSent = 0;
  state.telemetry.qoeReportsReceived = 0;
  state.telemetry.qoeAdaptationRequestsReceived = 0;
  state.telemetry.lastQoeReportAt = undefined;
  state.telemetry.lastRemoteAdaptationAt = undefined;
  state.telemetry.remoteCongestionState = undefined;
  state.telemetry.remoteCongestionReason = undefined;
  state.counters.receiveBufferedBytes = 0;
  state.codec.waitingForKeyframe = true;
  state.audio.playheadTime = undefined;
  state.transport.datagramPreferredObjects = 0;
  state.transport.datagramFallbackObjects = 0;
  state.transport.streamSentObjects = 0;
  state.adaptation.videoDecodeGapCount = 0;
  state.adaptation.videoDecodeMaxGapMs = 0;
  state.publisherSend.lastPaintedFrameAt = undefined;
  state.adaptation.lastCongestionSummaryAt = undefined;
  state.adaptation.congestionCandidateState = undefined;
  state.adaptation.congestionCandidateSince = performance.now();
  log(stopTracks ? "已停止发布/观看并释放设备。" : "已停止发布/观看。");
  state.session.clientState = stopTracks ? "idle" : "closed";
  render();
}

function closeMediaPipelineOnPageExit() {
  try {
    state.session.clientState = "closed";
    mediaTransport.stopSubscriberTracks();
    sessionSignaling.closeSignalingSocket();
    state.publisherSend.mediaSendQueue = [];
    state.adaptation.dropVideoDeltasUntilKeyframe = false;
    state.transport.publisher?.close().catch(() => undefined);
    state.transport.publisher = undefined;
    state.transport.subscriber?.close();
    state.transport.subscriber = undefined;
    state.transport.media?.close({ closeCode: 0, reason: "page exit" });
    state.transport.media = undefined;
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
    if (state.session.clientState === "publishing" || state.session.clientState === "subscribing") {
      await stopMediaPipeline(false);
    }
    saveConnectionConfig({ silent: true, forceStateSync: true });
    if (!state.capture.localStream || state.capture.localStreamSource !== connectionConfig.publishSource) {
      await startPreview();
    }

    await sessionSignaling.createSession("publisher");
    state.session.clientState = "connecting_media";
    await mediaTransport.connectPublisherTransport();
    state.session.clientState = "publishing";
    state.adaptation.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;
    state.transport.datagramPreferredObjects = 0;
    state.transport.datagramFallbackObjects = 0;
    state.transport.streamSentObjects = 0;
    state.adaptation.lastCongestionSummaryAt = undefined;
    await startVideoEncoder();
    try {
      await startAudioEncoder();
    } catch (error) {
      await mediaCodecs.stopAudioEncoder();
      log(`音频发布不可用，视频继续发布：${String(error)}`);
    }
    log(`开始编码音视频并通过 WebTransport 发送 MoqCast object，视频 delta=${transportModeLabel(state.adaptation.videoDeltaTransportMode)}。`);
    render();
  } catch (error) {
    state.session.clientState = "failed";
    log(`发布启动失败：${String(error)}`);
    render();
    throw error;
  }
}

async function subscribe() {
  try {
    if (state.session.clientState === "publishing" || state.session.clientState === "subscribing") {
      await stopMediaPipeline(false);
    }
    resetReceiveMetrics();
    await audioPlayback.unlockAudioOutput();
    await sessionSignaling.createSession("subscriber");
    await sessionSignaling.bindSubscriberSessionToDiscoveredTrack();
    state.session.clientState = "connecting_media";
    state.codec.subscribeStartedAt = performance.now();
    state.codec.firstFrameMs = undefined;
    state.codec.waitingForKeyframe = true;
    await mediaTransport.connectSubscriberTransport();
    state.session.clientState = "subscribing";
    void mediaTransport.updateAudioSubscription();
    log("开始通过 WebTransport 接收 Relay 下发的 MoqCast object。");
    render();
  } catch (error) {
    state.session.clientState = "failed";
    log(`观看启动失败：${String(error)}`);
    render();
    throw error;
  }
}

function render() {
  uiRenderer.render();
}

function scheduleMetricsRender() {
  uiRenderer.scheduleMetricsRender();
}

function updateMetrics() {
  uiRenderer.updateMetrics();
}

function updateRelayStats() {
  uiRenderer.updateRelayStats();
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
      state.session.clientState === "idle" ||
      state.session.clientState === "closed" ||
      state.session.clientState === "failed"
    ) {
      state.adaptation.videoProfile = connectionConfig.videoProfile;
      state.adaptation.useConfiguredVideoSettings = true;
      state.adaptation.videoDeltaTransportMode = connectionConfig.videoDeltaTransportMode;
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
  return makeMoqCastTestSnapshot(state);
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
  mediaTransport.updateStats();
  qoeTelemetry.maybeSendQoeReport();
  qoeTelemetry.maybeSendPublisherTelemetry();
  qoeTelemetry.maybeLogCongestionSummary();
  updateMetrics();
}, 1000);
window.addEventListener("pagehide", closeMediaPipelineOnPageExit);
window.addEventListener("beforeunload", closeMediaPipelineOnPageExit);
