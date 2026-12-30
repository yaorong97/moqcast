import type {
  WebTransportStatsSnapshot,
  MoqCastBrowserSession,
  DecodedMoqtObject,
} from "@moqcast/web-sdk";
import type { ClientMediaCountersState } from "../../observability/metrics";
import type { ClientSessionState } from "../../session/state";
import type { ClientTrackCatalogState } from "../../session/track-catalog";
import type { ClientCodecState } from "../codecs/state";
import type { ClientVideoPlaybackState } from "../playback-state";
import type { ClientAdaptationState } from "../publisher/state";
import type { ClientTransportState } from "./state";

type MediaTransportState = {
  session: ClientSessionState;
  video: ClientVideoPlaybackState;
  transport: ClientTransportState;
  catalog: ClientTrackCatalogState;
  counters: ClientMediaCountersState;
  codec: ClientCodecState;
  adaptation: ClientAdaptationState;
};

export type MediaTransportControllerOptions = {
  state: () => MediaTransportState;
  browserSession: () => MoqCastBrowserSession | undefined;
  writeTimeoutMs: () => number;
  decodeMediaObject: (object: DecodedMoqtObject, receivedAtMs: number) => void;
  resetVideoReception: () => void;
  resetAudioReception: () => void;
  requestKeyframe: (reason: string) => void;
  render: () => void;
  scheduleMetricsRender: () => void;
  log: (message: string) => void;
  markPublisherTracksReady: () => void;
  onStatsUpdated?: (stats?: WebTransportStatsSnapshot) => void;
  subscriberReconnectDelayMs: number;
};
