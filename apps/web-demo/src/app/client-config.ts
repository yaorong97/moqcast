import {
  firstConfiguredValue,
  isPublishSource,
  isWebMediaRateControlMode,
  signalingWebSocketUrl,
  trimTrailingSlash,
  type PublishSource,
  type WebMediaRateControlMode,
} from "@moqcast/web-sdk";
import {
  defaultVideoProfileId,
  isPublicDeployment,
  isVideoDeltaTransportMode,
  VIDEO_HEIGHT,
  VIDEO_PROFILES,
  VIDEO_WIDTH,
  type VideoDeltaTransportMode,
  type VideoProfileId,
} from "../media/video-profiles";

export type ConnectionConfig = {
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
  rateControlMode: WebMediaRateControlMode;
};

export const CLIENT_CONFIG_STORAGE_KEY = "moqcast.web.client-config";

export function connectionNamespace(config: ConnectionConfig) {
  return { tenant_id: config.tenantId, room_id: config.roomId };
}

function saneNumber(value: unknown, fallback: number) {
  return typeof value === "number" && Number.isFinite(value) && value > 0 ? value : fallback;
}

function runtimeDefaults() {
  const runtime = window.MOQCAST_CONFIG ?? {};
  const signalingBaseUrl = trimTrailingSlash(
    firstConfiguredValue(
      runtime.signalingBaseUrl,
      import.meta.env.VITE_SIGNALING_BASE_URL,
      `http://${window.location.hostname || "127.0.0.1"}:8080`,
    ),
  );
  const runtimeRelayStatsUrl = runtime.relayStatsUrl?.trim();
  const relayStatsUrl =
    runtimeRelayStatsUrl !== undefined
      ? runtimeRelayStatsUrl
      : import.meta.env.VITE_RELAY_STATS_URL?.trim() ||
        (window.location.protocol === "https:"
          ? ""
          : `http://${window.location.hostname || "127.0.0.1"}:4444/stats`);
  return {
    signalingBaseUrl,
    signalingWsUrl: firstConfiguredValue(
      runtime.signalingWsUrl,
      import.meta.env.VITE_SIGNALING_WS_URL,
      signalingWebSocketUrl(signalingBaseUrl),
    ),
    relayStatsUrl,
  };
}

export function loadConnectionConfig(): ConnectionConfig {
  const defaults = runtimeDefaults();
  const saved = localStorage.getItem(CLIENT_CONFIG_STORAGE_KEY);
  let stored: Partial<ConnectionConfig> = {};
  if (saved) {
    try {
      stored = JSON.parse(saved) as Partial<ConnectionConfig>;
    } catch {
      // Ignore an invalid saved configuration and fall back to runtime defaults.
    }
  }
  const userId =
    stored.userId?.trim() ||
    localStorage.getItem("moqcast.userId") ||
    `web_${crypto.randomUUID().slice(0, 8)}`;
  localStorage.setItem("moqcast.userId", userId);
  return {
    ...defaults,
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
      : defaultVideoProfileId(),
    videoWidth: saneNumber(stored.videoWidth, VIDEO_WIDTH),
    videoHeight: saneNumber(stored.videoHeight, VIDEO_HEIGHT),
    videoFps: saneNumber(stored.videoFps, 30),
    videoBitrateKbps: saneNumber(stored.videoBitrateKbps, isPublicDeployment() ? 700 : 1000),
    rateControlMode: isWebMediaRateControlMode(stored.rateControlMode)
      ? stored.rateControlMode
      : "enforced",
  };
}
