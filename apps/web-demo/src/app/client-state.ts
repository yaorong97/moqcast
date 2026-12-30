import { createRelayStatsState, type ClientRelayStatsState } from "../observability/relay-stats";
import {
  createAudioPlaybackState,
  createVideoPlaybackState,
  type ClientAudioPlaybackState,
  type ClientVideoPlaybackState,
} from "../media/playback-state";
import type { ConnectionConfig } from "./client-config";
import { createMediaCodecState, type ClientCodecState } from "../media/codecs/state";
import { createMediaCountersState, type ClientMediaCountersState } from "../observability/metrics";
import { createMediaCaptureState, type ClientCaptureState } from "../media/capture-state";
import { createMediaTransportState, type ClientTransportState } from "../media/transport/state";
import {
  createPublisherAdaptationState,
  createPublisherSendState,
  type ClientAdaptationState,
  type ClientPublisherSendState,
} from "../media/publisher/state";
import {
  createQoeTelemetryState,
  type ClientTelemetryState,
} from "../observability/telemetry-state";
import { createSessionState, type ClientSessionState } from "../session/state";
import { createTrackCatalogState, type ClientTrackCatalogState } from "../session/track-catalog";
import { createViewState, type ClientViewState } from "../ui/view-state";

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
  relayStats: ClientRelayStatsState;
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
    relayStats: createRelayStatsState(),
  };
}
