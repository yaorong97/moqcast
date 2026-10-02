export type ClientCodecState = {
  video: {
    lastSequence: bigint;
    waitingForKeyframe: boolean;
    subscribeStartedAt?: number;
    firstFrameMs?: number;
    decodedFrames: number;
    decodeErrors: number;
    lastDebug?: string;
    lastEncodedObjectBytes?: number;
  };
  audio: {
    decodedFrames: number;
    decodeErrors: number;
    lastConfig?: string;
    lastDebug?: string;
  };
  latency: {
    lastMs?: number;
    lastReceiveMs?: number;
    lastReceiveToDecodeMs?: number;
    lastDecodeMs?: number;
    lastPaintMs?: number;
    lastDecodeToPaintMs?: number;
  };
};

export function createMediaCodecState(): ClientCodecState {
  return {
    video: {
      lastSequence: -1n,
      waitingForKeyframe: true,
      decodedFrames: 0,
      decodeErrors: 0,
    },
    audio: {
      decodedFrames: 0,
      decodeErrors: 0,
    },
    latency: {},
  };
}
