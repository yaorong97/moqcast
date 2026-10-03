import { createRelayStatsState, type ClientRelayStatsState } from "../observability/relay-stats";
import { createAudioPlaybackState, type ClientAudioPlaybackState } from "../media/audio-playback";
import type { ConnectionConfig } from "./client-config";
import { createMediaCodecState, type ClientCodecState } from "../media/codecs/state";
import { createMediaCountersState, type ClientMediaCountersState } from "../observability/metrics";
import { createMediaCaptureState, type ClientCaptureState } from "../media/media-capture";
import { createMediaTransportState, type ClientTransportState } from "../media/transport/state";
import {
  createPublisherAdaptationState,
  createPublisherSendState,
  type ClientAdaptationState,
  type ClientPublisherSendState,
} from "../media/publisher/state";
import { createQoeTelemetryState, type ClientTelemetryState } from "../observability/qoe-telemetry";
import {
  createSessionState,
  createTrackCatalogState,
  type ClientSessionState,
  type ClientTrackCatalogState,
} from "../session/session-signaling-controller";
import { createViewState, type ClientViewState } from "../ui/ui-renderer";
import { createVideoPlaybackState, type ClientVideoPlaybackState } from "../media/video-renderer";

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
