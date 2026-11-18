/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_SIGNALING_BASE_URL?: string;
  readonly VITE_SIGNALING_WS_URL?: string;
  readonly VITE_RELAY_STATS_URL?: string;
}

interface Window {
  MOQCAST_CONFIG?: {
    signalingBaseUrl?: string;
    signalingWsUrl?: string;
    relayStatsUrl?: string;
  };
}

interface Navigator {
  connection?: {
    effectiveType?: string;
    downlink?: number;
    rtt?: number;
    saveData?: boolean;
  };
}
