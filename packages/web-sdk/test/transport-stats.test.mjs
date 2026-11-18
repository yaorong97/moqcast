import test from "node:test";
import {
  readWebTransportStats,
  deriveWebTransportStats,
  extractWebTransportStatsReport,
} from "@moqcast/web-sdk";
import assert from "node:assert/strict";

test("WebTransport dictionary stats preserve milliseconds and convert bits/s once", async () => {
  const stats = {
    smoothedRtt: 45,
    minRtt: 12,
    rttVariation: 3,
    estimatedSendRate: 800_000,
    atSendCapacity: true,
    packetsSent: 1000,
    packetsLost: 12,
    bytesSent: 5000,
    bytesSentOverhead: 500,
    bytesAcknowledged: 4500,
    datagrams: {
      sent: 7,
      received: 6,
      droppedIncoming: 2,
      expiredIncoming: 3,
      expiredOutgoing: 4,
      lostOutgoing: 5,
    },
  };
  const snapshot = await readWebTransportStats({ getStats: async () => stats });
  assert.equal(snapshot.smoothedRttMs, 45);
  assert.equal(snapshot.minRttMs, 12);
  assert.equal(snapshot.estimatedSendRateKbps, 800);
  assert.equal(snapshot.packetsLost, 12);
  assert.equal(snapshot.bytesAcknowledged, 4500);
  assert.equal(snapshot.rttVariationMs, 3);
  assert.equal(snapshot.atSendCapacity, true);
  assert.equal(snapshot.datagramsDroppedIncoming, 2);
  assert.equal(snapshot.datagramsExpiredOutgoing, 4);
  assert.equal(snapshot.datagramsSent, 7);
});

test("WebTransport cumulative counters produce interval rates and tolerate resets", () => {
  const previous = {
    timestamp: 1_000,
    bytesSent: 10_000,
    bytesAcknowledged: 8_000,
    bytesLost: 500,
    packetsSent: 100,
    packetsLost: 5,
    ptoCount: 2,
  };
  const sample = deriveWebTransportStats(
    {
      timestamp: 2_000,
      smoothedRttMs: 80,
      minRttMs: 30,
      bytesSent: 110_000,
      bytesAcknowledged: 88_000,
      bytesLost: 1_500,
      packetsSent: 200,
      packetsLost: 10,
      ptoCount: 3,
    },
    previous,
  );
  assert.equal(sample.sampleDurationMs, 1_000);
  assert.equal(sample.sendRateKbps, 800);
  assert.equal(sample.acknowledgedGoodputKbps, 640);
  assert.equal(sample.packetLossPerMille, 50);
  assert.equal(sample.byteLossPerMille, 10);
  assert.equal(sample.queueDelayMs, 50);
  assert.equal(sample.ptoCountDelta, 1);

  const reset = deriveWebTransportStats(
    { timestamp: 3_000, bytesSent: 10, packetsSent: 1 },
    sample,
  );
  assert.equal(reset.bytesSentDelta, undefined);
  assert.equal(reset.packetsSentDelta, undefined);
  assert.equal(reset.sendRateKbps, undefined);
});

test("optional/invalid stats never become fabricated bandwidth or RTT", async () => {
  assert.equal(readWebTransportStats({}), undefined);
  assert.equal(
    await readWebTransportStats({
      getStats: async () => {
        throw new Error("unsupported");
      },
    }),
    undefined,
  );
  assert.equal(extractWebTransportStatsReport(null), undefined);
  assert.equal(extractWebTransportStatsReport({}), undefined);
  const snapshot = extractWebTransportStatsReport({
    smoothedRtt: NaN,
    minRtt: -1,
    estimatedSendRate: null,
    packetsSent: 0,
  });
  assert.equal(snapshot.smoothedRttMs, undefined);
  assert.equal(snapshot.minRttMs, undefined);
  assert.equal(snapshot.estimatedSendRateKbps, undefined);
  assert.equal(snapshot.packetsSent, 0);
});
