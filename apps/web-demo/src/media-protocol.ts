/** MOQT draft-18 helpers shared by the WebTransport media path. */
export const MOQ_DRAFT_VERSION = "draft-18";
export const ENCODED_FRAME_OBJECT_FORMAT = "encoded-frame";
export const MOQ_PUBLISH = 0x1d;
export const MOQ_SUBSCRIBE = 0x03;
export const MOQ_SUBSCRIBE_OK = 0x04;
export const MOQ_REQUEST_ERROR = 0x05;
export const MOQ_REQUEST_OK = 0x07;
export const MOQ_PUBLISH_DONE = 0x0b;
export const MOQ_SETUP = 0x2f00;
export const MOQ_FETCH = 0x16;
export const MOQ_FETCH_OK = 0x18;
export const MOQ_FETCH_HEADER = 0x05;
export const MOQ_SUBGROUP_HEADER = 0x50;
export const MOQ_OBJECT_DATAGRAM = 0x00;
export const MOQ_APPLICATION_PAYLOAD_VERSION = 1;
export const MOQ_NO_DURATION = BigInt("18446744073709551615");

export type ObjectPriority = "audio" | "video_keyframe" | "video_delta" | "metadata";
export type PayloadKind = "encoded_video_chunk" | "encoded_audio_batch" | "metadata_json";

export function priorityToMoq(priority: ObjectPriority) {
  if (priority === "audio") return 0;
  if (priority === "video_keyframe") return 32;
  if (priority === "metadata") return 64;
  return 128;
}

export function priorityFromMoq(priority: number): ObjectPriority {
  if (priority <= 15) return "audio";
  if (priority <= 63) return "video_keyframe";
  if (priority <= 95) return "metadata";
  return "video_delta";
}

export function payloadKindToWire(kind: PayloadKind) {
  return { encoded_video_chunk: 1, encoded_audio_batch: 2, metadata_json: 3 }[kind];
}

export function wireToPayloadKind(value: number): PayloadKind {
  if (value === 1) return "encoded_video_chunk";
  if (value === 2) return "encoded_audio_batch";
  if (value === 3) return "metadata_json";
  throw new Error(`unknown application payload kind ${value}`);
}

export function deliveryForPriority(priority: ObjectPriority) {
  return priority === "video_delta" ? "datagram_preferred" : "reliable_stream";
}
