/// <reference types="vite/client" />

interface Window {
  MOQCAST_CONFIG?: {
    signalingBaseUrl?: string;
    signalingWsUrl?: string;
    relayStatsUrl?: string;
  };
}
