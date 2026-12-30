import { connectionNamespace, type ConnectionConfig } from "../app/client-config";
import type { ClientCaptureState } from "../media/capture-state";
import type { ClientCodecState } from "../media/codecs/state";
import type { ClientAudioPlaybackState } from "../media/playback-state";
import type { CongestionState } from "../media/publisher-congestion-policy";
import type { ClientAdaptationState, ClientPublisherSendState } from "../media/publisher/state";
import type { ClientTransportState } from "../media/transport/state";
import {
  VIDEO_CODEC,
  type VideoDeltaTransportMode,
  type VideoProfile,
} from "../media/video-profiles";
import type { ClientMediaCountersState } from "../observability/metrics";
import type { ClientRelayStatsState } from "../observability/relay-stats";
import type { ClientTelemetryState } from "../observability/telemetry-state";
import type { ClientSessionState } from "../session/state";
import type { ClientTrackCatalogState } from "../session/track-catalog";
import { formatLogEntry } from "./client-logs";
import { renderClientMetrics } from "./client-metrics-view";
import { escapeHtml } from "./display-format";
import { setButtonDisabled, updateText } from "./dom";
import { renderRelayStats } from "./relay-stats-view";
import { shellHtml } from "./ui-shell";
import type { ClientViewState } from "./view-state";

export type UiRenderState = {
  session: ClientSessionState;
  capture: ClientCaptureState;
  audio: ClientAudioPlaybackState;
  transport: ClientTransportState;
  counters: ClientMediaCountersState;
  codec: ClientCodecState;
  publisherSend: ClientPublisherSendState;
  adaptation: ClientAdaptationState;
  telemetry: ClientTelemetryState;
  view: ClientViewState;
  catalog: ClientTrackCatalogState;
  relayStats: ClientRelayStatsState;
};

type UiRendererOptions = {
  state: () => UiRenderState;
  localStream: () => MediaStream | undefined;
  config: () => ConnectionConfig;
  currentVideoProfile: () => VideoProfile;
  congestionLabel: (value: CongestionState) => string;
  transportModeLabel: (value: VideoDeltaTransportMode) => string;
  saveConnectionConfig: () => void;
  updateDerivedMetrics: () => void;
  startPreview: () => Promise<void>;
  publish: () => Promise<void>;
  subscribe: () => Promise<void>;
  stopMediaPipeline: (releaseDevices: boolean) => Promise<void>;
  releaseLocalStream: () => void;
  updatePublishSource: (source: ConnectionConfig["publishSource"]) => void;
  selectTrack: (track: string, publisherId?: string) => void;
  clearLogs: () => void;
  exportLogs: () => void;
  log: (message: string) => void;
  isIdleForDeviceRelease: () => boolean;
};

export class UiRenderer {
  private hasRenderedShell = false;
  private metricsRenderPending = false;

  constructor(private readonly options: UiRendererOptions) {}

  render() {
    const app = document.querySelector<HTMLDivElement>("#app");
    if (!app) return;

    const state = this.options.state();
    const profileSummary = `${this.options.transportModeLabel(state.adaptation.video.deltaTransportMode)}, ${this.options.currentVideoProfile().label}`;
    if (!this.hasRenderedShell) {
      app.innerHTML = shellHtml(state.catalog.selectedTrack, profileSummary);
      this.hasRenderedShell = true;
      this.bindEvents();
    }

    const preview = document.querySelector<HTMLVideoElement>("#localPreview");
    const localStream = this.options.localStream();
    if (preview && localStream && preview.srcObject !== localStream) {
      preview.srcObject = localStream;
    }

    updateText("#clientStatus", state.session.clientState);
    updateText("#sessionId", state.session.response?.session_id ?? "Not connected");
    updateText("#videoProfileSummary", profileSummary);
    updateText("#trackCatalog", this.trackCatalogText());
    updateText("#watchTrackLabel", state.catalog.selectedTrack);
    this.updateTrackSelect();
    this.updateConnectionConfigForm();
    this.updateButtonState();
    this.updateMetrics();
    this.updateRelayStats();
    this.updateLogs();
  }

  scheduleMetricsRender() {
    if (this.metricsRenderPending) {
      return;
    }
    this.metricsRenderPending = true;
    window.setTimeout(() => {
      this.metricsRenderPending = false;
      this.updateMetrics();
    }, 250);
  }

  updateMetrics() {
    this.options.updateDerivedMetrics();
    renderClientMetrics(
      this.options.state(),
      this.options.currentVideoProfile().label,
      this.options.congestionLabel,
    );
  }

  updateRelayStats() {
    renderRelayStats(this.options.state().relayStats, this.options.config().relayStatsUrl);
  }

  private bindEvents() {
    document.querySelector("#preview")?.addEventListener("click", () => {
      this.options
        .startPreview()
        .catch((error) => this.options.log(`Preview failed: ${String(error)}`));
    });
    document.querySelector("#publish")?.addEventListener("click", () => {
      this.options
        .publish()
        .catch((error) => this.options.log(`Publishing failed: ${String(error)}`));
    });
    document.querySelector("#subscribe")?.addEventListener("click", () => {
      this.options
        .subscribe()
        .catch((error) => this.options.log(`Playback failed: ${String(error)}`));
    });
    document.querySelector("#stop")?.addEventListener("click", () => {
      this.options
        .stopMediaPipeline(false)
        .catch((error) => this.options.log(`Could not stop the stream: ${String(error)}`));
    });
    document.querySelector("#release")?.addEventListener("click", () => {
      this.options
        .stopMediaPipeline(true)
        .catch((error) => this.options.log(`Could not release devices: ${String(error)}`));
    });
    document.querySelector("#trackSelect")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      const option = select.selectedOptions[0];
      this.options.selectTrack(option?.dataset.track ?? select.value, option?.dataset.publisherId);
    });
    document.querySelector("#publishSource")?.addEventListener("change", (event) => {
      const select = event.currentTarget as HTMLSelectElement;
      const value = select.value;
      const config = this.options.config();
      if ((value !== "camera" && value !== "screen") || config.publishSource === value) {
        return;
      }
      this.options.updatePublishSource(value);
      if (this.options.state().capture.hasLocalStream && this.options.isIdleForDeviceRelease()) {
        this.options.releaseLocalStream();
      }
      this.options.log(`Source changed to ${value === "screen" ? "screen sharing" : "camera"}.`);
      this.render();
    });
    document.querySelector("#videoDeltaTransportMode")?.addEventListener("change", () => {
      if (this.options.state().session.clientState === "publishing") {
        this.options.log("Stop and restart publishing to apply the new delta frame delivery mode.");
      }
    });
    document
      .querySelector("#saveConfig")
      ?.addEventListener("click", () => this.options.saveConnectionConfig());
    document.querySelector("#clearLogs")?.addEventListener("click", () => {
      this.options.clearLogs();
    });
    document
      .querySelector("#exportLogs")
      ?.addEventListener("click", () => this.options.exportLogs());
  }

  private updateButtonState() {
    const state = this.options.state();
    const busy =
      state.session.clientState === "signaling" || state.session.clientState === "connecting_media";
    const active =
      state.session.clientState === "publishing" || state.session.clientState === "subscribing";
    setButtonDisabled("#preview", busy || active);
    setButtonDisabled("#publish", busy || state.session.clientState === "publishing");
    setButtonDisabled("#subscribe", busy || state.session.clientState === "subscribing");
    setButtonDisabled("#stop", !active);
    setButtonDisabled("#release", busy);
  }

  private updateTrackSelect() {
    const select = document.querySelector<HTMLSelectElement>("#trackSelect");
    if (!select) {
      return;
    }
    const state = this.options.state();
    const config = this.options.config();
    const tracks = state.catalog.videoTracks.length
      ? state.catalog.videoTracks
      : [
          {
            namespace: { ...connectionNamespace(config), publisher_id: config.targetPublisherId },
            track: state.catalog.selectedTrack,
            kind: "video" as const,
            codec: VIDEO_CODEC,
          },
        ];
    const nextHtml = tracks
      .map(
        (track) =>
          `<option value="${escapeHtml(JSON.stringify([track.namespace.publisher_id, track.track]))}" data-track="${escapeHtml(track.track)}" data-publisher-id="${escapeHtml(track.namespace.publisher_id)}">${escapeHtml(track.track)} (${escapeHtml(track.namespace.publisher_id)} / ${escapeHtml(track.codec)})</option>`,
      )
      .join("");
    if (select.innerHTML !== nextHtml) {
      select.innerHTML = nextHtml;
    }
    const selectedOption = Array.from(select.options).find(
      (option) =>
        option.dataset.track === state.catalog.selectedTrack &&
        option.dataset.publisherId ===
          (state.catalog.selectedTrackPublisherId ?? config.targetPublisherId),
    );
    if (selectedOption && select.value !== selectedOption.value) {
      select.value = selectedOption.value;
    }
  }

  private updateConnectionConfigForm() {
    const config = this.options.config();
    const values: Array<[string, string]> = [
      ["#signalingBaseUrl", config.signalingBaseUrl],
      ["#signalingWsUrl", config.signalingWsUrl],
      ["#relayStatsUrl", config.relayStatsUrl],
      ["#tenantId", config.tenantId],
      ["#roomId", config.roomId],
      ["#userId", config.userId],
      ["#targetPublisherId", config.targetPublisherId],
      ["#publishSource", config.publishSource],
      ["#videoDeltaTransportMode", config.videoDeltaTransportMode],
      ["#rateControlMode", config.rateControlMode],
      ["#videoWidth", String(config.videoWidth)],
      ["#videoHeight", String(config.videoHeight)],
      ["#videoFps", String(config.videoFps)],
      ["#videoBitrateKbps", String(config.videoBitrateKbps)],
    ];
    for (const [selector, value] of values) {
      const input = document.querySelector<HTMLInputElement | HTMLSelectElement>(selector);
      if (input && document.activeElement !== input && input.value !== value) {
        input.value = value;
      }
    }
  }

  private updateLogs() {
    const state = this.options.state();
    updateText("#logCount", String(state.view.logs.length));
    const recentEvents = document.querySelector<HTMLElement>("#recentEvents");
    if (recentEvents) {
      const entries = state.view.logs.filter((entry) => entry.level !== "debug").slice(0, 5);
      recentEvents.innerHTML =
        entries.map((item) => `<p>${escapeHtml(formatLogEntry(item))}</p>`).join("") ||
        "<p>No events yet.</p>";
    }
  }

  private trackCatalogText() {
    const state = this.options.state();
    if (!state.catalog.videoTracks.length) {
      return "Waiting for a publisher";
    }
    return `Available video tracks: ${state.catalog.videoTracks.length}`;
  }
}
