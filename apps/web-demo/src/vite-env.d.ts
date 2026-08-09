/// <reference types="vite/client" />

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
