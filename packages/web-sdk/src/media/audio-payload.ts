// MCA1 audio payload framing for browser codecs.

export type EncodedAudioPayloadConfig = {
  codec: string;
  sampleRate: number;
  numberOfChannels: number;
};

const AUDIO_PAYLOAD_CONFIG_LEN = 8;
const AUDIO_PAYLOAD_MAGIC = [0x4d, 0x43, 0x41, 0x31] as const;

export function encodeAudioPayload(chunk: EncodedAudioChunk, config: EncodedAudioPayloadConfig) {
  const chunkBytes = new Uint8Array(chunk.byteLength);
  chunk.copyTo(chunkBytes);
  const payload = new Uint8Array(AUDIO_PAYLOAD_CONFIG_LEN + chunkBytes.byteLength);
  const view = new DataView(payload.buffer);
  AUDIO_PAYLOAD_MAGIC.forEach((byte, index) => view.setUint8(index, byte));
  view.setUint16(4, config.sampleRate, false);
  view.setUint8(6, config.numberOfChannels);
  view.setUint8(7, 0);
  payload.set(chunkBytes, AUDIO_PAYLOAD_CONFIG_LEN);
  return payload;
}

export function decodeAudioPayload(payload: Uint8Array, codec = "opus") {
  if (payload.byteLength < AUDIO_PAYLOAD_CONFIG_LEN) {
    throw new Error("audio payload too short");
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const hasMagic = AUDIO_PAYLOAD_MAGIC.every((byte, index) => view.getUint8(index) === byte);
  if (!hasMagic) {
    throw new Error("invalid audio payload config");
  }
  return {
    config: {
      codec,
      sampleRate: view.getUint16(4, false),
      numberOfChannels: view.getUint8(6),
    },
    chunk: payload.slice(AUDIO_PAYLOAD_CONFIG_LEN),
  };
}

