import type { BrowserPublisher, CongestionPolicy } from "@moqcast/web-sdk";
import type { ClientAppState } from "../../app/client-state";
import type { VideoProfile } from "../video-profiles";

export type PublisherSendControllerState =
  Pick<ClientAppState, "session" | "transport" | "publisherSend" | "adaptation" | "telemetry">;

export type PublisherSendControllerOptions = {
  state: () => PublisherSendControllerState;
  congestionPolicy: () => CongestionPolicy;
  currentVideoProfile: () => VideoProfile;
  hasVideoEncoder: () => boolean;
  configureVideoEncoder: (profile: VideoProfile, reset: boolean) => boolean;
  hasMediaConnection: () => boolean;
  sendMediaObject: (object: Parameters<BrowserPublisher["send"]>[0]) => ReturnType<BrowserPublisher["send"]>;
  resetReliableTrackWriter: (track: string, reason: string) => void;
  resetRetiringReliableTrackWriters: (reason: string) => void;
  finishReliableTrackWriter: (track: string) => void;
  log: (message: string) => void;
  scheduleMetricsRender: () => void;
};
