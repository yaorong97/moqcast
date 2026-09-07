import {
  firstConfiguredValue,
  isPublishSource,
  signalingWebSocketUrl,
  trimTrailingSlash,
  type PublishSource,
} from "@moqcast/web-sdk";

export type VideoProfileId = "p720_high" | "p720_mid" | "p720_low" | "p720_floor";
export type VideoDeltaTransportMode = "stream_first" | "datagram_first";

export type VideoProfile = {
  id: VideoProfileId;
  label: string;
  width: number;
  height: number;
  fps: number;
  bitrateBps: number;
};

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
};

export const VIDEO_CODEC = "vp8";
export const VIDEO_WIDTH = 1280;
export const VIDEO_HEIGHT = 720;
export const AUDIO_CODEC = "opus";
export const AUDIO_SAMPLE_RATE = 48000;
export const AUDIO_CHANNELS = 2;
export const CLIENT_CONFIG_STORAGE_KEY = "moqcast.web.client-config";

const LOCAL_DEFAULT_VIDEO_PROFILE: VideoProfileId = "p720_mid";
const PUBLIC_DEFAULT_VIDEO_PROFILE: VideoProfileId = "p720_low";

export const VIDEO_PROFILES: VideoProfile[] = [
  { id: "p720_high", label: "720p30 1.2Mbps", width: VIDEO_WIDTH, height: VIDEO_HEIGHT, fps: 30, bitrateBps: 1_200_000 },
  { id: "p720_mid", label: "720p30 1.0Mbps", width: VIDEO_WIDTH, height: VIDEO_HEIGHT, fps: 30, bitrateBps: 1_000_000 },
  { id: "p720_low", label: "720p24 700kbps", width: VIDEO_WIDTH, height: VIDEO_HEIGHT, fps: 24, bitrateBps: 700_000 },
  { id: "p720_floor", label: "720p15 400kbps", width: VIDEO_WIDTH, height: VIDEO_HEIGHT, fps: 15, bitrateBps: 400_000 },
];

export function isPublicDeployment() {
  const host = window.location.hostname.toLowerCase();
  return window.location.protocol === "https:" && host !== "localhost" && host !== "127.0.0.1" && host !== "";
}

export function defaultVideoProfileId() {
  return isPublicDeployment() ? PUBLIC_DEFAULT_VIDEO_PROFILE : LOCAL_DEFAULT_VIDEO_PROFILE;
}

export function isVideoDeltaTransportMode(value: unknown): value is VideoDeltaTransportMode {
  return value === "stream_first" || value === "datagram_first";
}

export function connectionNamespace(config: ConnectionConfig) {
  return { tenant_id: config.tenantId, room_id: config.roomId };
}

export function configuredVideoProfile(config: ConnectionConfig, id: VideoProfileId = config.videoProfile): VideoProfile {
  const { videoWidth: width, videoHeight: height, videoFps: fps, videoBitrateKbps } = config;
  return {
    id,
    label: `${width}×${height} ${fps}fps ${(videoBitrateKbps / 1000).toFixed(videoBitrateKbps % 1000 === 0 ? 0 : 1)}Mbps`,
    width,
    height,
    fps,
    bitrateBps: videoBitrateKbps * 1_000,
  };
}

export function advertisedVideoProfiles(config: ConnectionConfig, id: VideoProfileId = config.videoProfile) {
  const profiles = [...VIDEO_PROFILES, configuredVideoProfile(config, id)];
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

export function videoProfileById(id: VideoProfileId) {
  return VIDEO_PROFILES.find((profile) => profile.id === id) ?? VIDEO_PROFILES[1];
}

export function videoProfileIndex(id: VideoProfileId) {
  return VIDEO_PROFILES.findIndex((profile) => profile.id === id);
}

export function videoEncoderConfig(profile: VideoProfile): VideoEncoderConfig {
  return {
    codec: VIDEO_CODEC,
    width: profile.width,
    height: profile.height,
    bitrate: profile.bitrateBps,
    framerate: profile.fps,
    latencyMode: "realtime",
  };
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
  const relayStatsUrl = runtimeRelayStatsUrl !== undefined
    ? runtimeRelayStatsUrl
    : import.meta.env.VITE_RELAY_STATS_URL?.trim() || (
      window.location.protocol === "https:"
        ? ""
        : `http://${window.location.hostname || "127.0.0.1"}:4444/stats`
    );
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
  const userId = stored.userId?.trim() || localStorage.getItem("moqcast.userId") || `web_${crypto.randomUUID().slice(0, 8)}`;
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
      ? stored.videoProfile as VideoProfileId
      : defaultVideoProfileId(),
    videoWidth: saneNumber(stored.videoWidth, VIDEO_WIDTH),
    videoHeight: saneNumber(stored.videoHeight, VIDEO_HEIGHT),
    videoFps: saneNumber(stored.videoFps, 30),
    videoBitrateKbps: saneNumber(stored.videoBitrateKbps, isPublicDeployment() ? 700 : 1000),
  };
}
