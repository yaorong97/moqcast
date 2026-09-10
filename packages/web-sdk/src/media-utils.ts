import type { DecodedMoqtObject } from "./moqt";
import type { Namespace } from "./client";

export type EncodedAudioPayloadConfig = {
  codec: string;
  sampleRate: number;
  numberOfChannels: number;
};

export type BrowserConnectionInfo = {
  effectiveType?: string;
  downlinkMbps?: number;
  rttMs?: number;
  saveData?: boolean;
};

export type WebTransportStatsSnapshot = {
  timestamp: number;
  rttMs?: number;
  smoothedRttMs?: number;
  minRttMs?: number;
  datagramsSent?: number;
  datagramsReceived?: number;
  bytesSent?: number;
  bytesReceived?: number;
  bytesLost?: number;
  packetsSent?: number;
  packetsReceived?: number;
  packetsLost?: number;
  packetsSentDelta?: number;
  packetsLostDelta?: number;
  estimatedSendRateKbps?: number;
  atSendCapacity?: boolean;
  datagramsDroppedIncoming?: number;
  datagramsExpiredIncoming?: number;
  datagramsExpiredOutgoing?: number;
  datagramsLostOutgoing?: number;
  ptoCount?: number;
  ptoCountDelta?: number;
};

const AUDIO_PAYLOAD_CONFIG_LEN = 8;
const AUDIO_PAYLOAD_MAGIC = [0x4d, 0x43, 0x41, 0x31] as const;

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
  return `kind=${object.payloadKind} priority=${object.priority} seq=${object.sequence} capture=${object.captureTimestampUs} encode=${object.encodeTimestampUs} send=${object.sendTimestampUs} relay_ingest=${object.relayIngestTimestampUs} relay_fanout=${object.relayFanoutTimestampUs} dur=${object.durationUs ?? "none"} bytes=${object.payloadLen} prefix=${hexPrefix(object.payload)}`;
}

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

export function browserConnectionInfo(): BrowserConnectionInfo | undefined {
  const connection = (navigator as Navigator & {
    connection?: {
      effectiveType?: string;
      downlink?: number;
      rtt?: number;
      saveData?: boolean;
    };
  }).connection as
    | {
        effectiveType?: string;
        downlink?: number;
        rtt?: number;
        saveData?: boolean;
      }
    | undefined;
  if (!connection) {
    return undefined;
  }
  return {
    effectiveType: connection.effectiveType,
    downlinkMbps: connection.downlink,
    rttMs: connection.rtt,
    saveData: connection.saveData,
  };
}

export function readWebTransportStats(
  transport: WebTransport,
): Promise<WebTransportStatsSnapshot | undefined> | undefined {
  const statsGetter = (transport as WebTransport & { getStats?: () => Promise<unknown> }).getStats;
  if (typeof statsGetter !== "function") {
    return undefined;
  }
  return statsGetter.call(transport).then((report) => extractWebTransportStatsReport(report)).catch(() => undefined);
}

export function extractWebTransportStatsReport(report: unknown): WebTransportStatsSnapshot | undefined {
  if (!report || typeof report !== "object") return undefined;
  // WebTransport returns a connection statistics dictionary, not an RTCStatsReport.
  // RTT values are already milliseconds and estimatedSendRate is bits/second.
  const stat = report as Record<string, unknown>;
  const number = (value: unknown) =>
    typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : undefined;
  const snapshot: WebTransportStatsSnapshot = { timestamp: performance.now() };
  snapshot.smoothedRttMs = number(stat.smoothedRtt);
  snapshot.rttMs = snapshot.smoothedRttMs;
  snapshot.minRttMs = number(stat.minRtt);
  for (const key of ["bytesSent", "bytesReceived", "bytesLost", "packetsSent", "packetsReceived", "packetsLost", "ptoCount"] as const) {
    snapshot[key] = number(stat[key]);
  }
  const sendRate = number(stat.estimatedSendRate);
  if (sendRate !== undefined) snapshot.estimatedSendRateKbps = sendRate / 1000;
  if (typeof stat.atSendCapacity === "boolean") snapshot.atSendCapacity = stat.atSendCapacity;
  if (stat.datagrams && typeof stat.datagrams === "object") {
    const datagrams = stat.datagrams as Record<string, unknown>;
    snapshot.datagramsDroppedIncoming = number(datagrams.droppedIncoming);
    snapshot.datagramsExpiredIncoming = number(datagrams.expiredIncoming);
    snapshot.datagramsExpiredOutgoing = number(datagrams.expiredOutgoing);
    snapshot.datagramsLostOutgoing = number(datagrams.lostOutgoing);
  }
  if (!Object.entries(snapshot).some(([key, value]) => key !== "timestamp" && value !== undefined)) return undefined;
  return snapshot;
}
