import { createAudioPlaybackState, type ClientAudioPlaybackState } from "./audio-playback";
import type { ConnectionConfig } from "./client-config";
import { createMediaCodecState, type ClientCodecState } from "./media-codecs";
import { createMediaCountersState, type ClientMediaCountersState } from "./metrics";
import { createMediaCaptureState, type ClientCaptureState } from "./media-capture";
import { createMediaTransportState, type ClientTransportState } from "./media-transport-controller";
import {
  createPublisherAdaptationState,
  createPublisherSendState,
  type ClientAdaptationState,
  type ClientPublisherSendState,
} from "./publisher-send-controller";
import { createQoeTelemetryState, type ClientTelemetryState } from "./qoe-telemetry";
import {
  createSessionState,
  createTrackCatalogState,
  type ClientSessionState,
  type ClientTrackCatalogState,
} from "./session-signaling-controller";
import { createViewState, type ClientViewState } from "./ui-renderer";
import { createVideoPlaybackState, type ClientVideoPlaybackState } from "./video-renderer";

export type ClientState =
  | "idle"
  | "signaling"
  | "connecting_media"
  | "publishing"
  | "subscribing"
  | "reconnecting"
  | "failed"
  | "closed";

export type ClientAppState = {
  session: ClientSessionState;
  capture: ClientCaptureState;
  video: ClientVideoPlaybackState;
  codec: ClientCodecState;
  audio: ClientAudioPlaybackState;
  transport: ClientTransportState;
  counters: ClientMediaCountersState;
  publisherSend: ClientPublisherSendState;
  adaptation: ClientAdaptationState;
  telemetry: ClientTelemetryState;
  view: ClientViewState;
  catalog: ClientTrackCatalogState;
};

const CLIENT_STATE_TRANSITIONS: Record<ClientState, readonly ClientState[]> = {
  idle: ["idle", "signaling", "connecting_media", "failed", "closed"],
  signaling: ["signaling", "connecting_media", "failed", "closed", "idle"],
  connecting_media: ["connecting_media", "publishing", "subscribing", "reconnecting", "failed", "closed"],
  publishing: ["publishing", "connecting_media", "reconnecting", "failed", "closed", "idle"],
  subscribing: ["subscribing", "reconnecting", "failed", "closed", "idle"],
  reconnecting: ["reconnecting", "connecting_media", "subscribing", "failed", "closed", "idle"],
  failed: ["failed", "idle", "signaling", "closed"],
  closed: ["closed", "idle", "signaling"],
};

/** Keep lifecycle writes in one place while allowing teardown races to finish. */
export type ClientStateOwner = {
  session: Pick<ClientSessionState, "clientState">;
};

export function setClientState(state: ClientStateOwner, next: ClientState) {
  const previous = state.session.clientState;
  if (!CLIENT_STATE_TRANSITIONS[previous].includes(next)) {
    console.warn(`[moqcast] unexpected client state transition: ${previous} -> ${next}`);
  }
  state.session.clientState = next;
}

export function createClientAppState(
  config: Pick<ConnectionConfig, "videoProfile" | "videoDeltaTransportMode">,
): ClientAppState {
  const now = performance.now();
  return {
    session: createSessionState(),
    capture: createMediaCaptureState(),
    video: createVideoPlaybackState(),
    codec: createMediaCodecState(),
    audio: createAudioPlaybackState(),
    transport: createMediaTransportState(),
    counters: createMediaCountersState(),
    publisherSend: createPublisherSendState(),
    adaptation: createPublisherAdaptationState(config, now),
    telemetry: createQoeTelemetryState(),
    view: createViewState(),
    catalog: createTrackCatalogState(),
  };
}
