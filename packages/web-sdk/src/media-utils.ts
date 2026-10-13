import type { DecodedMoqtObject } from "./moqt";
import type { Namespace } from "./types";

// Compatibility exports; internal consumers import the owning module directly.
export { encodeAudioPayload, decodeAudioPayload, type EncodedAudioPayloadConfig } from "./media/audio-payload";
export {
  browserConnectionInfo, readWebTransportStats, extractWebTransportStatsReport,
  deriveWebTransportStats, type BrowserConnectionInfo, type WebTransportStatsSnapshot,
} from "./transport/stats";

export function wallClockTimestampUs(now = performance.now(), timeOrigin = performance.timeOrigin) {
  return Math.round((timeOrigin + now) * 1000);
}

export function latencySinceCaptureMs(
  captureTimestampUs: number,
  nowMs = performance.now() + performance.timeOrigin,
) {
  return Math.max(0, Math.round(nowMs - captureTimestampUs / 1000));
}

export function namespacePath(namespace: Namespace | undefined) {
  return namespace
    ? `tenant/${namespace.tenant_id}/room/${namespace.room_id}/publisher/${namespace.publisher_id}`
    : undefined;
}

export function hexPrefix(bytes: Uint8Array, length = 12) {
  return Array.from(bytes.slice(0, length))
    .map((byte) => byte.toString(16).padStart(2, "0"))
    .join(" ");
}

export function mediaObjectDebugSummary(object: DecodedMoqtObject) {
  return `kind=${object.payloadKind} priority=${object.priority} group=${object.groupId} object=${object.objectId} capture=${object.captureTimestampUs} encode=${object.encodeTimestampUs} send=${object.sendTimestampUs} relay_ingest=${object.relayIngestTimestampUs} relay_fanout=${object.relayFanoutTimestampUs} dur=${object.durationUs ?? "none"} bytes=${object.payloadLen} prefix=${hexPrefix(object.payload)}`;
}
