export type AudioJitterStats = {
  queuedFrames: number;
  renderedFrames: number;
  underflowFrames: number;
  droppedFrames: number;
  rebufferCount?: number;
  targetMs?: number;
};

export type ClientAudioPlaybackState = {
  jitterState: "initializing" | "active" | "fallback" | "unsupported";
  jitterStats: AudioJitterStats;
  contextState: AudioContextState | "none";
  sampleRate?: number;
  playedFrames: number;
  lastPlayoutLatencyMs?: number;
  lastCaptureTimestampUs?: number;
  avSyncSkewMs?: number;
  avSyncCorrections: number;
  lastAvSyncCorrectionAt?: number;
};

export function createAudioPlaybackState(): ClientAudioPlaybackState {
  return {
    contextState: "none",
    jitterState: "unsupported",
    jitterStats: { queuedFrames: 0, renderedFrames: 0, underflowFrames: 0, droppedFrames: 0 },
    playedFrames: 0,
    avSyncCorrections: 0,
  };
}

export type ClientVideoPlaybackState = {
  lastPaintedFrameAt?: number;
};

export function createVideoPlaybackState(): ClientVideoPlaybackState {
  return {};
}
