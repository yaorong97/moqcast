import { RelayStatsController } from "./observability/relay-stats";
import "./styles.css";
import {
  type EncodedObjectHeader,
  type CongestionPolicy,
  type ObjectPriority,
} from "@moqcast/web-sdk";
import { AudioPlayback } from "./media/audio-playback";
import type { ConnectionConfig } from "./app/client-config";
import { ClientConfigStore } from "./ui/client-config-store";
import {
  configuredVideoProfile,
  transportModeLabel,
  videoProfileById,
  VIDEO_CODEC,
  VIDEO_PROFILES,
  type VideoDeltaTransportMode,
  type VideoProfile,
  type VideoProfileId,
} from "./media/video-profiles";
import { UiRenderer } from "./ui/ui-renderer";
import {
  createClientAppState,
  type ClientAppState,
} from "./app/client-state";
import {
  createClientLogEntry,
  downloadLogs,
  writeConsoleLog,
  type ClientLogLevel,
  type ClientLogSource,
} from "./ui/client-logs";
import { MediaCaptureController } from "./media/media-capture";
import { MediaCodecsController } from "./media/media-codecs";
import { MediaPipelineController } from "./media/media-pipeline-controller";
import { MediaTransportController } from "./media/media-transport-controller";
import { calculateDerivedMetrics } from "./observability/metrics";
import {
  congestionLabel,
  PublisherSendController,
  type CongestionState,
  type DropReason,
} from "./media/publisher-send-controller";
import { QoeTelemetryController } from "./observability/qoe-telemetry";
import { SessionSignalingController } from "./session/session-signaling-controller";
import {
  installTestBridge,
  makeMoqCastTestSnapshot,
  type PaintLatencySample,
  type MoqCastTestSnapshot,
} from "./app/test-bridge";
import { VideoRenderer } from "./media/video-renderer";
import { RuntimeScheduler } from "./app/runtime-scheduler";

const MAX_TEST_PAINT_SAMPLES = 20_000;
let testPhase = "unlabeled";
const KEYFRAME_INTERVAL_MS = 1000;
const KEYFRAME_REQUEST_HOLD_MS = 1000;
function congestionPolicy(): CongestionPolicy {
  return state.session.response?.congestion_policy ?? (() => { throw new Error("session 缺少拥塞策略"); })();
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

const configStore = new ClientConfigStore();
const state: ClientAppState = createClientAppState(configStore.current);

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

let mediaCodecs: MediaCodecsController;
let mediaTransport: MediaTransportController;
const publisherSendController = new PublisherSendController({
  state: () => state,
  congestionPolicy,
  currentVideoProfile,
  hasVideoEncoder: () => mediaCodecs?.hasVideoEncoder() ?? false,
  configureVideoEncoder: (profile, reset) => mediaCodecs?.configureVideoEncoder(profile, reset) ?? false,
  hasMediaConnection: () => mediaTransport?.hasMediaConnection() ?? false,
  sendMediaObject: (object) => mediaTransport.send(object),
  resetReliableTrackWriter: (track, reason) => mediaTransport?.resetReliableTrackWriter(track, reason),
  resetRetiringReliableTrackWriters: (reason) => mediaTransport?.resetRetiringReliableTrackWriters(reason),
  finishReliableTrackWriter: (track) => mediaTransport?.finishReliableTrackWriter(track),
  log,
  scheduleMetricsRender,
});

const mediaCapture = new MediaCaptureController({
  state: () => state,
  config: () => configStore.current,
  currentVideoProfile,
  render,
  log,
  stopMediaPipeline,
});

let sessionSignaling: SessionSignalingController;
let qoeTelemetry: QoeTelemetryController;

mediaCodecs = new MediaCodecsController({
  state: () => state,
  videoTrack: () => mediaCapture.videoTrack,
  audioTrack: () => mediaCapture.audioTrack,
  currentVideoProfile,
  configuredVideoProfileId: () => configStore.current.videoProfile,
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

const relayStats = new RelayStatsController({
  state: () => state.relayStats,
  url: () => configStore.current.relayStatsUrl,
  render: updateRelayStats,
  onStatsUpdated: (stats) => publisherSendController.observeRelayStats(stats),
});

sessionSignaling = new SessionSignalingController({
  state: () => state,
  browserClient: () => configStore.browserClient,
  config: () => configStore.current,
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
  isSignalingOpen: () => sessionSignaling.isSignalingOpen,
  updateDerivedMetrics,
  scheduleMetricsRender,
  desiredProfileForCongestion,
  applyVideoProfile,
  shedSevereCongestion,
  hasVideoEncoder: () => mediaCodecs.hasVideoEncoder(),
  congestionLabel,
  log,
  qoeReportIntervalMs: QOE_REPORT_INTERVAL_MS,
  adaptationMinIntervalMs: QOE_ADAPTATION_MIN_INTERVAL_MS,
  publisherTelemetryIntervalMs: 10_000,
});

mediaTransport = new MediaTransportController({
  state: () => state,
  browserSession: () => sessionSignaling.session,
  writeTimeoutMs: () => congestionPolicy().severe_write_p95_ms,
  decodeMediaObject: (object, receivedAtMs) => mediaCodecs.decodeMediaObject(object, receivedAtMs),
  resetVideoReception: () => mediaCodecs.resetVideoReception(),
  resetAudioReception: () => { mediaCodecs.resetAudioReception(); audioPlayback.resetJitterBuffer(); },
  requestKeyframe: (reason) => sessionSignaling.requestKeyframe(reason),
  render,
  scheduleMetricsRender,
  log,
  markPublisherTracksReady: () => sessionSignaling.markPublisherTracksReady(),
  onStatsUpdated: (stats) => publisherSendController.observeTransportStats(stats),
  subscriberReconnectDelayMs: 1_000,
});

const mediaPipeline = new MediaPipelineController({
  state: () => state,
  config: () => configStore.current,
  mediaCapture,
  mediaCodecs,
  mediaTransport,
  publisherSend: publisherSendController,
  audioPlayback,
  videoRenderer,
  sessionSignaling: () => sessionSignaling,
  saveConnectionConfig,
  log,
  render,
});

const uiRenderer = new UiRenderer({
  state: () => state,
  localStream: () => mediaCapture.stream,
  config: () => configStore.current,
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
    configStore.updatePublishSource(source);
  },
  selectTrack: (track, publisherId) => sessionSignaling.selectTrack(track, publisherId),
  clearLogs: () => {
    state.view.logs = [];
    render();
  },
  exportLogs,
  log,
  isIdleForDeviceRelease: () =>
    state.session.clientState === "idle" || state.session.clientState === "closed" || state.session.clientState === "failed",
});

function currentVideoProfile() {
  if (state.adaptation.profile.useConfiguredSettings) {
    return configuredVideoProfile(configStore.current, state.adaptation.profile.current);
  }
  return videoProfileById(state.adaptation.profile.current);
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
  const configured = configuredVideoProfile(configStore.current, state.adaptation.profile.current);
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
  state.adaptation.profile.current = fallback.id;
  state.adaptation.profile.useConfiguredSettings = false;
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

function updateDerivedMetrics() {
  const result = calculateDerivedMetrics(state.view.metricsSample, {
    encodedVideoObjects: state.counters.encodedVideoObjects,
    sentBytes: state.publisherSend.sent.bytes,
    receivedBytes: state.counters.receivedBytes,
    decodedFrames: state.codec.video.decodedFrames,
    paintedFrames: state.counters.paintedFrames,
  });
  if (result.derived) {
    state.view.derived = result.derived;
    state.view.metricsSample = result.sample;
  }
}

async function startPreview() {
  await mediaPipeline.startPreview();
}

function releaseLocalStream() {
  mediaPipeline.releaseLocalStream();
}

async function stopMediaPipeline(stopTracks: boolean) {
  await mediaPipeline.stop(stopTracks);
}

function closeMediaPipelineOnPageExit() {
  mediaPipeline.closeOnPageExit();
}

function recordDrop(priority: ObjectPriority, reason: DropReason) {
  publisherSendController.recordDrop(priority, reason);
}

function promoteCongestionImmediately(target: CongestionState, reason: string) {
  publisherSendController.promoteCongestionImmediately(target, reason);
}

function desiredProfileForCongestion(congestionState: CongestionState): VideoProfileId {
  return publisherSendController.desiredProfileForCongestion(congestionState);
}

function applyVideoProfile(profile: VideoProfile, reason: "downgrade" | "upgrade" | "initial") {
  publisherSendController.applyVideoProfile(profile, reason);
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

async function publish() {
  await mediaPipeline.publish();
}

async function subscribe() {
  await mediaPipeline.subscribe();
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

function saveConnectionConfig(options: { silent?: boolean; forceStateSync?: boolean } = {}) {
  try {
    const config = configStore.readForm();
    if (
      options.forceStateSync ||
      state.session.clientState === "idle" ||
      state.session.clientState === "closed" ||
      state.session.clientState === "failed"
    ) {
      state.adaptation.profile.current = config.videoProfile;
      state.adaptation.profile.useConfiguredSettings = true;
      state.adaptation.video.deltaTransportMode = config.videoDeltaTransportMode;
      state.adaptation.rateControl.mode = config.rateControlMode;
    }
    if (!options.silent) {
      log("推流 / 拉流配置已保存。");
    }
    void relayStats.fetch();
    render();
  } catch (error) {
    log(`配置保存失败：${String(error)}`);
    if (options.silent) {
      throw error;
    }
  }
}

window.MOQCAST_TEST = installTestBridge<MoqCastTestSnapshot, PaintLatencySample, ConnectionConfig>({
  snapshot: () => makeMoqCastTestSnapshot(state),
  drainPaintSamples: () => videoRenderer.drainPaintSamples(),
  clearPaintSamples: () => videoRenderer.clearPaintSamples(),
  setPhase: (phase) => {
    testPhase = phase.trim() || "unlabeled";
  },
  publish,
  subscribe,
  stop: (releaseDevices = false) => stopMediaPipeline(releaseDevices),
  setConfig: (patch) => {
    const config = configStore.patch(patch);
    render();
    return config;
  },
});

render();
void mediaTransport.probeSignalingHealth(configStore.current.signalingBaseUrl);
void relayStats.fetch();
const runtimeScheduler = new RuntimeScheduler({
  tick: () => {
    void mediaTransport.probeSignalingHealth(configStore.current.signalingBaseUrl);
    void relayStats.fetch();
    mediaTransport.updateStats();
    qoeTelemetry.maybeSendQoeReport();
    qoeTelemetry.maybeSendPublisherTelemetry();
    qoeTelemetry.maybeLogCongestionSummary();
    updateMetrics();
  },
});
runtimeScheduler.start();
const stopRuntime = () => {
  runtimeScheduler.stop();
  closeMediaPipelineOnPageExit();
};
window.addEventListener("pagehide", stopRuntime);
window.addEventListener("beforeunload", stopRuntime);
