/**
 * Web-side companion to moqcast_core / moqcast_transport.
 *
 * The canonical field registry lives in docs/protocol/media-object-v2.schema.json.
 * Keep enum values and header sizes synchronized with the Rust transport until
 * this private mapping is replaced by MOQT control frames.
 */
export const MOQ_DRAFT_VERSION = "draft-18";
export const ENCODED_FRAME_OBJECT_FORMAT = "encoded-frame";
export const MQC1_FIXED_HEADER_LENGTH = 56;
export const MQC2_FIXED_HEADER_LENGTH = 72;
export const MQC_NO_DURATION = BigInt("18446744073709551615");

export type ObjectPriority = "audio" | "video_keyframe" | "video_delta" | "metadata";
export type PayloadKind = "encoded_video_chunk" | "encoded_audio_batch" | "metadata_json";

const priorityWire: Record<ObjectPriority, number> = {
  audio: 1,
  video_keyframe: 2,
  video_delta: 3,
  metadata: 4,
};
const payloadKindWire: Record<PayloadKind, number> = {
  encoded_video_chunk: 1,
  encoded_audio_batch: 2,
  metadata_json: 3,
};

export function priorityToWire(priority: ObjectPriority) {
  return priorityWire[priority];
}

export function wireToPriority(value: number): ObjectPriority {
  const match = Object.entries(priorityWire).find(([, wire]) => wire === value)?.[0];
  if (!match) throw new Error(`unknown priority ${value}`);
  return match as ObjectPriority;
}

export function payloadKindToWire(kind: PayloadKind) {
  return payloadKindWire[kind];
}

export function wireToPayloadKind(value: number): PayloadKind {
  const match = Object.entries(payloadKindWire).find(([, wire]) => wire === value)?.[0];
  if (!match) throw new Error(`unknown payload kind ${value}`);
  return match as PayloadKind;
}

export function deliveryForPriority(priority: ObjectPriority) {
  return priority === "video_delta" ? "datagram_preferred" : "reliable_stream";
}
