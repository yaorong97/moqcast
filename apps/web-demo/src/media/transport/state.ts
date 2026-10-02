import type { BrowserConnectionInfo, WebTransportStatsSnapshot } from "@moqcast/web-sdk";

export type NetworkProbeSnapshot = {
  at: number;
  signalingHealthMs?: number;
  browser?: BrowserConnectionInfo;
};

export type ClientTransportState = {
  media: {
    stats?: WebTransportStatsSnapshot;
    statsSupport: "unknown" | "available" | "unavailable";
    networkProbe?: NetworkProbeSnapshot;
  };
  sendPath: {
    datagramPreferredObjects: number;
    datagramFallbackObjects: number;
    streamSentObjects: number;
  };
};

export function createMediaTransportState(): ClientTransportState {
  return {
    media: { statsSupport: "unknown" },
    sendPath: {
      datagramPreferredObjects: 0,
      datagramFallbackObjects: 0,
      streamSentObjects: 0,
    },
  };
}
