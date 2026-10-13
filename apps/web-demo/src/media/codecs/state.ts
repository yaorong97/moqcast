export type ClientCodecState = {
  video: {
    /** MOQT Location of the newest video object consumed or dropped. */
    lastLocation?: { groupId: bigint; objectId: bigint };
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
