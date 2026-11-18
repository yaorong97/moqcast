import type {
  WebTransportStatsSnapshot,
  MoqCastBrowserSession,
  DecodedMoqtObject,
} from "@moqcast/web-sdk";
import type { ClientAppState } from "../../app/client-state";

type MediaTransportState = Pick<
  ClientAppState,
  "session" | "video" | "transport" | "catalog" | "counters" | "codec" | "adaptation"
>;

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
