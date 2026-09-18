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

export type { ClientState } from "./client-lifecycle";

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

export function createClientAppState(
  config: Pick<ConnectionConfig, "videoProfile" | "videoDeltaTransportMode" | "rateControlMode">,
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
