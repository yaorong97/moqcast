import type { BrowserPublisher, CongestionPolicy } from "@moqcast/web-sdk";
import type { ClientTelemetryState } from "../../observability/telemetry-state";
import type { ClientSessionState } from "../../session/state";
import type { ClientTransportState } from "../transport/state";
import type { VideoProfile } from "../video-profiles";
import type { ClientAdaptationState, ClientPublisherSendState } from "./state";

export type PublisherSendControllerState = {
  session: ClientSessionState;
  transport: ClientTransportState;
  publisherSend: ClientPublisherSendState;
  adaptation: ClientAdaptationState;
  telemetry: ClientTelemetryState;
};

export type PublisherSendControllerOptions = {
  state: () => PublisherSendControllerState;
  congestionPolicy: () => CongestionPolicy;
  currentVideoProfile: () => VideoProfile;
  hasVideoEncoder: () => boolean;
  configureVideoEncoder: (profile: VideoProfile, reset: boolean) => boolean;
  hasMediaConnection: () => boolean;
  sendMediaObject: (
    object: Parameters<BrowserPublisher["send"]>[0],
  ) => ReturnType<BrowserPublisher["send"]>;
  resetReliableTrackWriter: (track: string, reason: string) => void;
  log: (message: string) => void;
  scheduleMetricsRender: () => void;
};
