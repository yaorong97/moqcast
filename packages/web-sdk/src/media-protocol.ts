/** MOQT draft-18 helpers shared by the WebTransport media path. */
export const MOQ_DRAFT_VERSION = "draft-18";
export const OPAQUE_OBJECT_FORMAT = "opaque";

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
