import type { SessionResponse } from "@moqcast/web-sdk";

export type VideoProfileId =
  | "p720_high"
  | "p720_mid"
  | "p720_low"
  | "p720_floor"
  | "p360_low"
  | "p180_floor"
  | "p180_low"
  | "p180_emergency";
export type VideoDeltaTransportMode = "stream_first" | "datagram_first";

export type VideoProfile = {
  id: VideoProfileId;
  label: string;
  width: number;
  height: number;
  fps: number;
  bitrateBps: number;
};

type VideoProfileLimit = SessionResponse["selected"]["allowed_video_profiles"][number];

export function videoProfileIsAllowed(profile: VideoProfile, limits: readonly VideoProfileLimit[]) {
  return limits.some(
    (limit) =>
      limit.codec.toLowerCase() === VIDEO_CODEC &&
      profile.width <= limit.width &&
      profile.height <= limit.height &&
      profile.fps <= limit.fps &&
      profile.bitrateBps <= limit.bitrate_bps,
  );
}

export function selectInitialVideoProfile(
  configured: VideoProfile,
  limits: readonly VideoProfileLimit[],
): VideoProfile {
  if (videoProfileIsAllowed(configured, limits)) return configured;
  const fallback = VIDEO_PROFILES.find((profile) => videoProfileIsAllowed(profile, limits));
  if (!fallback) throw new Error("The server allows no compatible H.264 video profiles");
  return fallback;
}

export const VIDEO_CODEC = "h264";
export const VIDEO_WIDTH = 1280;
export const VIDEO_HEIGHT = 720;
export const AUDIO_CODEC = "opus";
export const AUDIO_SAMPLE_RATE = 48000;
export const AUDIO_CHANNELS = 2;

const LOCAL_DEFAULT_VIDEO_PROFILE: VideoProfileId = "p720_mid";
const PUBLIC_DEFAULT_VIDEO_PROFILE: VideoProfileId = "p720_low";

export const VIDEO_PROFILES: VideoProfile[] = [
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
  {
    id: "p360_low",
    label: "360p15 350kbps",
    width: 640,
    height: 360,
    fps: 15,
    bitrateBps: 350_000,
  },
  {
    id: "p180_floor",
    label: "180p15 300kbps",
    width: 320,
    height: 180,
    fps: 15,
    bitrateBps: 300_000,
  },
  {
    id: "p180_low",
    label: "180p12 180kbps",
    width: 320,
    height: 180,
    fps: 12,
    bitrateBps: 180_000,
  },
  {
    id: "p180_emergency",
    label: "180p15 100kbps",
    width: 320,
    height: 180,
    fps: 15,
    bitrateBps: 100_000,
  },
];

export function isPublicDeployment() {
  const host = window.location.hostname.toLowerCase();
  return (
    window.location.protocol === "https:" &&
    host !== "localhost" &&
    host !== "127.0.0.1" &&
    host !== ""
  );
}

export function defaultVideoProfileId() {
  return isPublicDeployment() ? PUBLIC_DEFAULT_VIDEO_PROFILE : LOCAL_DEFAULT_VIDEO_PROFILE;
}

export function isVideoDeltaTransportMode(value: unknown): value is VideoDeltaTransportMode {
  return value === "stream_first" || value === "datagram_first";
}

export const VIDEO_DELTA_TRANSPORT_MODE_LABELS: Record<VideoDeltaTransportMode, string> = {
  stream_first: "Stream-first",
  datagram_first: "Datagram-first",
};

export function transportModeLabel(value: VideoDeltaTransportMode) {
  return VIDEO_DELTA_TRANSPORT_MODE_LABELS[value];
}

type VideoProfileConfig = {
  videoProfile: VideoProfileId;
  videoWidth: number;
  videoHeight: number;
  videoFps: number;
  videoBitrateKbps: number;
};

export function configuredVideoProfile(
  config: VideoProfileConfig,
  id: VideoProfileId = config.videoProfile,
): VideoProfile {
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

export function advertisedVideoProfiles(
  config: VideoProfileConfig,
  id: VideoProfileId = config.videoProfile,
) {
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
  const macroblocksPerFrame = Math.ceil(profile.width / 16) * Math.ceil(profile.height / 16);
  const macroblocksPerSecond = macroblocksPerFrame * profile.fps;
  // Constrained Baseline levels covering the configured sizes, frame rates and bitrates.
  const level =
    macroblocksPerFrame <= 3600 &&
    macroblocksPerSecond <= 108000 &&
    profile.bitrateBps <= 14_000_000
      ? "1f"
      : macroblocksPerFrame <= 8704 && macroblocksPerSecond <= 522240
        ? "2a"
        : "34";
  return {
    codec: `avc1.42e0${level}`,
    avc: { format: "annexb" },
    width: profile.width,
    height: profile.height,
    bitrate: profile.bitrateBps,
    framerate: profile.fps,
    latencyMode: "realtime",
  };
}
