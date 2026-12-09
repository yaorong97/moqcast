import { mediaObjectPriority } from "./generated/moqt-constants";

/** MOQT draft-23 helpers shared by the WebTransport media path. */
export const MOQ_DRAFT_VERSION = "draft-23";
export const OPAQUE_OBJECT_FORMAT = "opaque";

export type ObjectPriority = "audio" | "video_keyframe" | "video_delta" | "metadata";
export type PayloadKind = "encoded_video_chunk" | "encoded_audio_batch" | "metadata_json";

export function priorityToMoq(priority: ObjectPriority) {
  if (priority === "audio") return mediaObjectPriority.AUDIO;
  if (priority === "video_keyframe") return mediaObjectPriority.VIDEO_KEYFRAME;
  if (priority === "metadata") return mediaObjectPriority.METADATA;
  return mediaObjectPriority.VIDEO_DELTA;
}

export function priorityFromMoq(priority: number): ObjectPriority {
  if (priority <= mediaObjectPriority.AUDIO_MAX) return "audio";
  if (priority <= mediaObjectPriority.VIDEO_KEYFRAME_MAX) return "video_keyframe";
  if (priority <= mediaObjectPriority.METADATA_MAX) return "metadata";
  return "video_delta";
}
