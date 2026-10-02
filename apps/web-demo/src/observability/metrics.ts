export type MetricsSample = {
  at: number;
  encodedVideoObjects: number;
  sentBytes: number;
  receivedBytes: number;
  decodedFrames: number;
  paintedFrames: number;
};

export type MediaMetricCounters = Omit<MetricsSample, "at">;

export type ClientMediaCountersState = {
  encodedVideoObjects: number;
  encodedVideoBytes: number;
  encodedAudioObjects: number;
  encodedAudioBytes: number;
  receivedObjects: number;
  receivedBytes: number;
  receiveBufferedBytes: number;
  receivedAudioObjects: number;
  receivedAudioBytes: number;
  paintedFrames: number;
};

export type DerivedMetrics = {
  encodeFps: number;
  sendKbps: number;
  receiveKbps: number;
  decodeFps: number;
  paintFps: number;
};

export function makeMetricsSample(
  counters: MediaMetricCounters = {
    encodedVideoObjects: 0,
    sentBytes: 0,
    receivedBytes: 0,
    decodedFrames: 0,
    paintedFrames: 0,
  },
  at = performance.now(),
): MetricsSample {
  return {
    at,
    ...counters,
  };
}

export function createMediaCountersState(): ClientMediaCountersState {
  return {
    encodedVideoObjects: 0,
    encodedVideoBytes: 0,
    encodedAudioObjects: 0,
    encodedAudioBytes: 0,
    receivedObjects: 0,
    receivedBytes: 0,
    receiveBufferedBytes: 0,
    receivedAudioObjects: 0,
    receivedAudioBytes: 0,
    paintedFrames: 0,
  };
}

export function calculateDerivedMetrics(
  sample: MetricsSample,
  counters: MediaMetricCounters,
  now = performance.now(),
): { derived?: DerivedMetrics; sample: MetricsSample } {
  const elapsedSeconds = (now - sample.at) / 1000;
  if (elapsedSeconds < 1) {
    return { sample };
  }

  return {
    derived: {
      encodeFps: (counters.encodedVideoObjects - sample.encodedVideoObjects) / elapsedSeconds,
      sendKbps: ((counters.sentBytes - sample.sentBytes) * 8) / elapsedSeconds / 1000,
      receiveKbps: ((counters.receivedBytes - sample.receivedBytes) * 8) / elapsedSeconds / 1000,
      decodeFps: (counters.decodedFrames - sample.decodedFrames) / elapsedSeconds,
      paintFps: (counters.paintedFrames - sample.paintedFrames) / elapsedSeconds,
    },
    sample: makeMetricsSample(counters, now),
  };
}
