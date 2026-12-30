import {
  MoqCastBrowserClient,
  isPublishSource,
  isWebMediaRateControlMode,
  trimTrailingSlash,
  type PublishSource,
} from "@moqcast/web-sdk";
import {
  CLIENT_CONFIG_STORAGE_KEY,
  loadConnectionConfig,
  type ConnectionConfig,
} from "../app/client-config";
import {
  defaultVideoProfileId,
  isVideoDeltaTransportMode,
  VIDEO_PROFILES,
} from "../media/video-profiles";

function requiredValue(selector: string, label: string) {
  const value = document.querySelector<HTMLInputElement>(selector)?.value.trim();
  if (!value) throw new Error(`${label} is required`);
  return value;
}

function requiredPositiveInteger(selector: string, label: string, min: number, max: number) {
  const value = Number(requiredValue(selector, label));
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new Error(`${label} must be an integer between ${min} and ${max}`);
  }
  return value;
}

export class ClientConfigStore {
  private value = loadConnectionConfig();
  private browser = this.createBrowserClient(this.value);

  get current() {
    return this.value;
  }

  get browserClient() {
    return this.browser;
  }

  updatePublishSource(source: PublishSource) {
    this.replace({ ...this.value, publishSource: source });
  }

  patch(patch: Partial<ConnectionConfig>) {
    this.replace({ ...this.value, ...patch });
    return { ...this.value };
  }

  readForm() {
    const signalingBaseUrl = trimTrailingSlash(
      requiredValue("#signalingBaseUrl", "Signaling HTTP URL"),
    );
    const signalingWsUrl = requiredValue("#signalingWsUrl", "Signaling WebSocket URL");
    const relayStatsUrl =
      document.querySelector<HTMLInputElement>("#relayStatsUrl")?.value.trim() ?? "";
    new URL(signalingBaseUrl);
    new URL(signalingWsUrl);
    if (relayStatsUrl) new URL(relayStatsUrl);
    const publishSource = document.querySelector<HTMLSelectElement>("#publishSource")?.value;
    const videoDeltaTransportMode = document.querySelector<HTMLSelectElement>(
      "#videoDeltaTransportMode",
    )?.value;
    const rateControlMode = document.querySelector<HTMLSelectElement>("#rateControlMode")?.value;
    const videoProfile = VIDEO_PROFILES.some((profile) => profile.id === this.value.videoProfile)
      ? this.value.videoProfile
      : defaultVideoProfileId();

    this.replace({
      signalingBaseUrl,
      signalingWsUrl,
      relayStatsUrl,
      tenantId: requiredValue("#tenantId", "Tenant ID"),
      roomId: requiredValue("#roomId", "Room ID"),
      userId: requiredValue("#userId", "Publisher ID"),
      targetPublisherId: requiredValue("#targetPublisherId", "Target publisher ID"),
      publishSource: isPublishSource(publishSource) ? publishSource : this.value.publishSource,
      videoDeltaTransportMode: isVideoDeltaTransportMode(videoDeltaTransportMode)
        ? videoDeltaTransportMode
        : this.value.videoDeltaTransportMode,
      videoProfile,
      videoWidth: requiredPositiveInteger("#videoWidth", "Video width (px)", 160, 3840),
      videoHeight: requiredPositiveInteger("#videoHeight", "Video height (px)", 120, 2160),
      videoFps: requiredPositiveInteger("#videoFps", "Frame rate (fps)", 1, 60),
      videoBitrateKbps: requiredPositiveInteger("#videoBitrateKbps", "Video bitrate", 100, 20_000),
      rateControlMode: isWebMediaRateControlMode(rateControlMode)
        ? rateControlMode
        : this.value.rateControlMode,
    });
    return this.value;
  }

  private replace(value: ConnectionConfig) {
    const signalingChanged =
      value.signalingBaseUrl !== this.value.signalingBaseUrl ||
      value.signalingWsUrl !== this.value.signalingWsUrl;
    this.value = value;
    if (signalingChanged) this.browser = this.createBrowserClient(value);
    localStorage.setItem(CLIENT_CONFIG_STORAGE_KEY, JSON.stringify(value));
    localStorage.setItem("moqcast.userId", value.userId);
  }

  private createBrowserClient(config: ConnectionConfig) {
    return new MoqCastBrowserClient({
      signalingBaseUrl: config.signalingBaseUrl,
      signalingWsUrl: config.signalingWsUrl,
    });
  }
}
