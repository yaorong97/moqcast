// Browser network observations and WebTransport statistics normalization.

export type BrowserConnectionInfo = {
  effectiveType?: string;
  downlinkMbps?: number;
  rttMs?: number;
  saveData?: boolean;
};

export type WebTransportStatsSnapshot = {
  timestamp: number;
  measurementSource?: "webtransport" | "relay_ingress";
  rttMs?: number;
  smoothedRttMs?: number;
  minRttMs?: number;
  rttVariationMs?: number;
  datagramsSent?: number;
  datagramsReceived?: number;
  bytesSent?: number;
  bytesSentOverhead?: number;
  bytesAcknowledged?: number;
  bytesReceived?: number;
  bytesLost?: number;
  packetsSent?: number;
  packetsReceived?: number;
  packetsLost?: number;
  sampleDurationMs?: number;
  bytesSentDelta?: number;
  bytesAcknowledgedDelta?: number;
  bytesLostDelta?: number;
  packetsSentDelta?: number;
  packetsLostDelta?: number;
  sendRateKbps?: number;
  acknowledgedGoodputKbps?: number;
  packetLossPerMille?: number;
  byteLossPerMille?: number;
  queueDelayMs?: number;
  deliveryEfficiency?: number;
  estimatedSendRateKbps?: number;
  atSendCapacity?: boolean;
  datagramsDroppedIncoming?: number;
  datagramsExpiredIncoming?: number;
  datagramsExpiredOutgoing?: number;
  datagramsLostOutgoing?: number;
  ptoCount?: number;
  ptoCountDelta?: number;
};

export function browserConnectionInfo(): BrowserConnectionInfo | undefined {
  const connection = (
    navigator as Navigator & {
      connection?: {
        effectiveType?: string;
        downlink?: number;
        rtt?: number;
        saveData?: boolean;
      };
    }
  ).connection as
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
  return statsGetter
    .call(transport)
    .then((report) => extractWebTransportStatsReport(report))
    .catch(() => undefined);
}

export function extractWebTransportStatsReport(
  report: unknown,
): WebTransportStatsSnapshot | undefined {
  if (!report || typeof report !== "object") return undefined;
  // WebTransport returns a connection statistics dictionary, not an RTCStatsReport.
  // RTT values are already milliseconds and estimatedSendRate is bits/second.
  const stat = report as Record<string, unknown>;
  const number = (value: unknown) =>
    typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : undefined;
  const snapshot: WebTransportStatsSnapshot = {
    timestamp: performance.now(),
    measurementSource: "webtransport",
  };
  snapshot.smoothedRttMs = number(stat.smoothedRtt);
  snapshot.rttMs = snapshot.smoothedRttMs;
  snapshot.minRttMs = number(stat.minRtt);
  snapshot.rttVariationMs = number(stat.rttVariation);
  for (const key of [
    "bytesSent",
    "bytesSentOverhead",
    "bytesAcknowledged",
    "bytesReceived",
    "bytesLost",
    "packetsSent",
    "packetsReceived",
    "packetsLost",
    "ptoCount",
  ] as const) {
    snapshot[key] = number(stat[key]);
  }
  const sendRate = number(stat.estimatedSendRate);
  if (sendRate !== undefined) snapshot.estimatedSendRateKbps = sendRate / 1000;
  if (typeof stat.atSendCapacity === "boolean") snapshot.atSendCapacity = stat.atSendCapacity;
  if (stat.datagrams && typeof stat.datagrams === "object") {
    const datagrams = stat.datagrams as Record<string, unknown>;
    snapshot.datagramsSent = number(datagrams.sent);
    snapshot.datagramsReceived = number(datagrams.received);
    snapshot.datagramsDroppedIncoming = number(datagrams.droppedIncoming);
    snapshot.datagramsExpiredIncoming = number(datagrams.expiredIncoming);
    snapshot.datagramsExpiredOutgoing = number(datagrams.expiredOutgoing);
    snapshot.datagramsLostOutgoing = number(datagrams.lostOutgoing);
  }
  if (
    !Object.entries(snapshot).some(
      ([key, value]) => key !== "timestamp" && key !== "measurementSource" && value !== undefined,
    )
  )
    return undefined;
  return snapshot;
}

function counterDelta(current: number | undefined, previous: number | undefined) {
  if (current === undefined || previous === undefined || current < previous) return undefined;
  return current - previous;
}

/** Adds interval metrics to a cumulative WebTransport statistics snapshot. */
export function deriveWebTransportStats(
  current: WebTransportStatsSnapshot,
  previous?: WebTransportStatsSnapshot,
): WebTransportStatsSnapshot {
  const snapshot = { ...current };
  const sampleDurationMs = previous ? current.timestamp - previous.timestamp : undefined;
  if (sampleDurationMs !== undefined && sampleDurationMs > 0 && sampleDurationMs <= 30_000) {
    snapshot.sampleDurationMs = sampleDurationMs;
    snapshot.bytesSentDelta = counterDelta(current.bytesSent, previous?.bytesSent);
    snapshot.bytesAcknowledgedDelta = counterDelta(
      current.bytesAcknowledged,
      previous?.bytesAcknowledged,
    );
    snapshot.bytesLostDelta = counterDelta(current.bytesLost, previous?.bytesLost);
    snapshot.packetsSentDelta = counterDelta(current.packetsSent, previous?.packetsSent);
    snapshot.packetsLostDelta = counterDelta(current.packetsLost, previous?.packetsLost);
    snapshot.ptoCountDelta = counterDelta(current.ptoCount, previous?.ptoCount);

    const seconds = sampleDurationMs / 1_000;
    if (snapshot.bytesSentDelta !== undefined) {
      snapshot.sendRateKbps = (snapshot.bytesSentDelta * 8) / seconds / 1_000;
    }
    if (snapshot.bytesAcknowledgedDelta !== undefined) {
      snapshot.acknowledgedGoodputKbps = (snapshot.bytesAcknowledgedDelta * 8) / seconds / 1_000;
    }
    if (snapshot.packetsSentDelta && snapshot.packetsLostDelta !== undefined) {
      snapshot.packetLossPerMille = Math.min(
        1_000,
        (snapshot.packetsLostDelta / snapshot.packetsSentDelta) * 1_000,
      );
    }
    if (snapshot.bytesSentDelta && snapshot.bytesLostDelta !== undefined) {
      snapshot.byteLossPerMille = Math.min(
        1_000,
        (snapshot.bytesLostDelta / snapshot.bytesSentDelta) * 1_000,
      );
    }
    if (snapshot.bytesSentDelta && snapshot.bytesAcknowledgedDelta !== undefined) {
      snapshot.deliveryEfficiency = Math.min(
        1,
        snapshot.bytesAcknowledgedDelta / snapshot.bytesSentDelta,
      );
    }
  }
  if (current.smoothedRttMs !== undefined && current.minRttMs !== undefined) {
    snapshot.queueDelayMs = Math.max(0, current.smoothedRttMs - current.minRttMs);
  }
  return snapshot;
}
