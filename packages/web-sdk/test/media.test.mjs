import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  BrowserPublisher, BrowserSubscriber, deriveWebTransportStats,
  extractWebTransportStatsReport, readWebTransportStats,
  deriveRelayPublisherIngressRate, relayPublisherIngestedBytes,
  DEFAULT_WEB_MEDIA_RATE_POLICY, WebMediaRateController,
  encodeMoqtSubgroup, readMoqtControlMessage,
} from "@moqcast/web-sdk";

const object = (sequence, keyframe = false, groupId = 1n) => ({
  trackAlias: 0, groupId, objectId: BigInt(sequence), sequence,
  priority: keyframe ? "video_keyframe" : "video_delta",
  payloadKind: "encoded_video_chunk", payload: new Uint8Array([sequence, 2, 3]), payloadLen: 3,
  captureTimestampUs: Date.now() * 1000, encodeTimestampUs: 0, sendTimestampUs: 0,
  relayIngestTimestampUs: 0, relayFanoutTimestampUs: 0,
});
const header = (priority, sequence = 0n) => ({ priority, sequence, track: priority === "audio" ? "audio" : "video",
  payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk", groupId: 1n, objectId: sequence,
  captureTimestampUs: 1000n, encodeTimestampUs: 1000n, sendTimestampUs: 1000n });

const sharedRateFixtures = JSON.parse(readFileSync(
  path.join(process.env.MOQCAST_WORKSPACE_ROOT, "tests/fixtures/media-rate-controller.json"),
  "utf8",
));

test("WebTransport dictionary stats preserve milliseconds and convert bits/s once", async () => {
  const stats = { smoothedRtt: 45, minRtt: 12, rttVariation: 3, estimatedSendRate: 800_000, atSendCapacity: true,
    packetsSent: 1000, packetsLost: 12, bytesSent: 5000, bytesSentOverhead: 500, bytesAcknowledged: 4500,
    datagrams: { sent: 7, received: 6, droppedIncoming: 2, expiredIncoming: 3, expiredOutgoing: 4, lostOutgoing: 5 } };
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
    timestamp: 1_000, bytesSent: 10_000, bytesAcknowledged: 8_000, bytesLost: 500,
    packetsSent: 100, packetsLost: 5, ptoCount: 2,
  };
  const sample = deriveWebTransportStats({
    timestamp: 2_000, smoothedRttMs: 80, minRttMs: 30,
    bytesSent: 110_000, bytesAcknowledged: 88_000, bytesLost: 1_500,
    packetsSent: 200, packetsLost: 10, ptoCount: 3,
  }, previous);
  assert.equal(sample.sampleDurationMs, 1_000);
  assert.equal(sample.sendRateKbps, 800);
  assert.equal(sample.acknowledgedGoodputKbps, 640);
  assert.equal(sample.packetLossPerMille, 50);
  assert.equal(sample.byteLossPerMille, 10);
  assert.equal(sample.queueDelayMs, 50);
  assert.equal(sample.ptoCountDelta, 1);

  const reset = deriveWebTransportStats({ timestamp: 3_000, bytesSent: 10, packetsSent: 1 }, sample);
  assert.equal(reset.bytesSentDelta, undefined);
  assert.equal(reset.packetsSentDelta, undefined);
  assert.equal(reset.sendRateKbps, undefined);
});

test("QUIC media rate controller ignores application-limited goodput without pressure", () => {
  const controller = new WebMediaRateController();
  const estimate = controller.observe({
    now: 1_000,
    currentBitrateBps: 1_000_000,
    stats: { timestamp: 1_000, atSendCapacity: false, acknowledgedGoodputKbps: 120 },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(estimate.targetBitrateBps, 1_000_000);
  assert.equal(estimate.source, "current_bitrate");
  assert.equal(estimate.confidence, "low");
});

test("shared media rate fixtures match the Web controller", () => {
  for (const fixture of sharedRateFixtures) {
    const controller = new WebMediaRateController();
    const estimates = fixture.observations.map((observation) => controller.observe({
      now: observation.now_ms,
      currentBitrateBps: observation.current_bitrate_bps,
      pendingObjects: observation.pending_objects,
      writeP95Ms: observation.write_p95_ms,
      objectAgeMs: observation.oldest_object_age_ms,
      stats: {
        packetLossPerMille: observation.transport.packet_loss_per_mille,
        queueDelayMs: observation.transport.queue_delay_ms,
        ptoCountDelta: observation.transport.pto_count,
        estimatedSendRateKbps: observation.transport.estimated_send_rate_kbps,
        acknowledgedGoodputKbps: observation.transport.acknowledged_goodput_kbps,
        atSendCapacity: observation.transport.at_send_capacity,
      },
    }));
    assert.equal(estimates.length, fixture.expected.length, fixture.name);
    for (const [estimate, expected] of estimates.map((value, index) => [value, fixture.expected[index]])) {
      assert.equal(estimate.state, expected.state, fixture.name);
      assert.equal(estimate.targetBitrateBps, expected.target_bitrate_bps, fixture.name);
      assert.equal(estimate.source, expected.source, fixture.name);
      assert.equal(estimate.confidence, expected.confidence, fixture.name);
    }
  }
});

test("QUIC media rate controller uses sender backpressure when transport stats are unavailable", () => {
  const controller = new WebMediaRateController();
  const estimate = controller.observe({
    now: 1_000,
    currentBitrateBps: 1_000_000,
    pendingObjects: 6,
    writeP95Ms: 130,
  });
  assert.equal(estimate.state, "congested");
  assert.equal(estimate.source, "current_bitrate");
  assert.equal(estimate.confidence, "low");
  assert.equal(estimate.targetBitrateBps, 780_000);
  assert.match(estimate.reasons.join(" "), /pending=6/);
});

test("Relay ingress estimates publisher goodput from monotonic track counters", () => {
  const namespace = { tenant_id: "demo", room_id: "room", publisher_id: "publisher" };
  const stats = {
    track_stats: [
      { namespace: "tenant/demo/room/room/publisher/publisher", track: "camera/main/video", ingested_bytes: 8_000 },
      { namespace: "tenant/demo/room/room/publisher/publisher", track: "microphone/main/audio", ingested_bytes: 2_000 },
    ],
  };
  assert.equal(relayPublisherIngestedBytes(stats, namespace), 10_000);
  const rate = deriveRelayPublisherIngressRate(
    { timestamp: 2_000, senderBytes: 110_000, relayIngestedBytes: 88_000 },
    { timestamp: 1_000, senderBytes: 10_000, relayIngestedBytes: 10_000 },
  );
  assert.equal(rate?.sendRateKbps, 800);
  assert.equal(rate?.acknowledgedGoodputKbps, 624);
  assert.equal(rate?.atSendCapacity, true);
  assert.equal(rate?.deliveryDeficitBytes, 22_000);
});

test("QUIC media rate controller treats Relay ingress capacity as medium confidence", () => {
  const controller = new WebMediaRateController();
  const estimate = controller.observe({
    now: 2_000,
    currentBitrateBps: 1_000_000,
    stats: {
      timestamp: 2_000,
      measurementSource: "relay_ingress",
      atSendCapacity: true,
      estimatedSendRateKbps: 650,
      acknowledgedGoodputKbps: 650,
    },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(estimate.source, "relay_ingress_goodput");
  assert.equal(estimate.confidence, "medium");
  assert.equal(estimate.targetBitrateBps, 456_000);
});

test("QUIC media rate controller quickly follows a trusted capacity drop", () => {
  const controller = new WebMediaRateController();
  controller.observe({
    now: 1_000,
    currentBitrateBps: 1_000_000,
    stats: { timestamp: 1_000, atSendCapacity: true, estimatedSendRateKbps: 2_000 },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  const estimate = controller.observe({
    now: 2_000,
    currentBitrateBps: 1_000_000,
    stats: { timestamp: 2_000, atSendCapacity: true, estimatedSendRateKbps: 600 },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(estimate.capacityBps, 600_000);
  assert.equal(estimate.targetBitrateBps, 416_000);
  assert.equal(estimate.source, "quic_estimate");
  assert.equal(estimate.confidence, "high");
});

test("QUIC media rate controller uses acknowledged goodput only when pressure is visible", () => {
  const controller = new WebMediaRateController();
  const estimate = controller.observe({
    now: 1_000,
    currentBitrateBps: 1_000_000,
    stats: {
      timestamp: 1_000,
      atSendCapacity: false,
      acknowledgedGoodputKbps: 500,
      packetLossPerMille: 40,
      queueDelayMs: 120,
    },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(estimate.state, "congested");
  assert.equal(estimate.source, "acknowledged_goodput");
  assert.equal(estimate.targetBitrateBps, 336_000);
  assert.match(estimate.reasons.join(" "), /loss=40/);
});

test("QUIC media rate controller increases slowly after healthy samples", () => {
  const controller = new WebMediaRateController({
    ...DEFAULT_WEB_MEDIA_RATE_POLICY,
    healthySamplesBeforeIncrease: 2,
  });
  controller.observe({
    now: 1_000,
    currentBitrateBps: 1_000_000,
    stats: {
      timestamp: 1_000,
      atSendCapacity: true,
      estimatedSendRateKbps: 600,
      packetLossPerMille: 40,
    },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  const firstHealthy = controller.observe({
    now: 2_000,
    currentBitrateBps: 400_000,
    stats: { timestamp: 2_000, atSendCapacity: true, estimatedSendRateKbps: 2_000 },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  const secondHealthy = controller.observe({
    now: 3_000,
    currentBitrateBps: 400_000,
    stats: { timestamp: 3_000, atSendCapacity: true, estimatedSendRateKbps: 2_000 },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(firstHealthy.targetBitrateBps, 416_000);
  assert.equal(secondHealthy.targetBitrateBps, 449_280);
  assert.match(secondHealthy.reasons.join(" "), /healthy_capacity_probe/);
});

test("QUIC media rate controller expires a stale capacity limit before probing upward", () => {
  const controller = new WebMediaRateController({
    ...DEFAULT_WEB_MEDIA_RATE_POLICY,
    healthySamplesBeforeIncrease: 1,
    capacityValidityMs: 1_000,
  });
  controller.observe({
    now: 1_000,
    currentBitrateBps: 1_000_000,
    stats: { timestamp: 1_000, atSendCapacity: true, estimatedSendRateKbps: 600 },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  const estimate = controller.observe({
    now: 2_000,
    currentBitrateBps: 400_000,
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(estimate.capacityBps, undefined);
  assert.equal(estimate.targetBitrateBps, 449_280);
  assert.match(estimate.reasons.join(" "), /capacity_estimate_expired/);
});

test("QUIC media rate controller holds a recovered target until the encoder catches up", () => {
  const controller = new WebMediaRateController({
    ...DEFAULT_WEB_MEDIA_RATE_POLICY,
    healthySamplesBeforeIncrease: 1,
    increaseFactor: 4,
    capacityValidityMs: 1_000,
  });
  controller.observe({
    now: 1_000,
    currentBitrateBps: 1_000_000,
    stats: { timestamp: 1_000, atSendCapacity: true, estimatedSendRateKbps: 600 },
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  const recovered = controller.observe({
    now: 2_000,
    currentBitrateBps: 400_000,
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(recovered.targetBitrateBps, 1_200_000);
  const held = controller.observe({
    now: 3_000,
    currentBitrateBps: 400_000,
    pendingObjects: 0,
    writeP95Ms: 0,
  });
  assert.equal(held.targetBitrateBps, 1_200_000);
});

test("optional/invalid stats never become fabricated bandwidth or RTT", async () => {
  assert.equal(readWebTransportStats({}), undefined);
  assert.equal(await readWebTransportStats({ getStats: async () => { throw new Error("unsupported"); } }), undefined);
  assert.equal(extractWebTransportStatsReport(null), undefined);
  assert.equal(extractWebTransportStatsReport({}), undefined);
  const snapshot = extractWebTransportStatsReport({ smoothedRtt: NaN, minRtt: -1, estimatedSendRate: null, packetsSent: 0 });
  assert.equal(snapshot.smoothedRttMs, undefined);
  assert.equal(snapshot.minRttMs, undefined);
  assert.equal(snapshot.estimatedSendRateKbps, undefined);
  assert.equal(snapshot.packetsSent, 0);
});

function wireFrame(sequence = 0) {
  return encodeMoqtSubgroup({
    ...object(sequence, true), track: "camera/main/video", sequence: BigInt(sequence),
    captureTimestampUs: BigInt(Date.now()) * 1000n, encodeTimestampUs: 0n, sendTimestampUs: 0n,
  }, 0, new Uint8Array([1, 2, 3]));
}

for (const streamErrorCode of [0x4d43, 0]) {
test(`GOP reset code ${streamErrorCode} releases its reader and continues on the replacement stream`, async () => {
  let input;
  const errors = [], output = [];
  const oldStream = new ReadableStream({ start(controller) { controller.error({ source: "stream", streamErrorCode }); } });
  const subscriber = new BrowserSubscriber({
    transport: { datagrams: { readable: new ReadableStream({ start(c) { c.close(); } }) },
      incomingUnidirectionalStreams: new ReadableStream({ start(c) { input = c; } }) },
    close() {},
  }, { onError: (error) => errors.push(error), onObject: (frame) => output.push(frame.sequence) });
  subscriber.alias = 0;
  subscriber.startReaders();
  input.enqueue(oldStream);
  input.enqueue(new ReadableStream({ start(c) { c.enqueue(wireFrame(10)); c.close(); } }));
  input.close();
  await delay(10);
  assert.equal(oldStream.locked, false);
  assert.deepEqual(errors, []);
  assert.deepEqual(output, [10]);
  subscriber.close();
});
}

for (const error of [{ source: "stream", streamErrorCode: 123 }, { source: "session", streamErrorCode: 0 }]) {
test(`unexpected ${error.source} failures are still reported`, async () => {
  const errors = [];
  const stream = new ReadableStream({ start(c) { c.error(error); } });
  const subscriber = new BrowserSubscriber({ transport: {
    datagrams: { readable: new ReadableStream({ start(c) { c.close(); } }) },
    incomingUnidirectionalStreams: new ReadableStream({ start(c) { c.enqueue(stream); c.close(); } }),
  }, close() {} }, { onError: (value) => errors.push(value) });
  subscriber.startReaders();
  await delay(10);
  assert.deepEqual(errors, [error]);
  assert.equal(stream.locked, false);
  subscriber.close();
});
}

test("fragmented objects reassemble and callback failures are not swallowed as incomplete input", async () => {
  const frame = wireFrame();
  const stream = new ReadableStream({ start(c) { c.enqueue(frame.slice(0, 4)); c.enqueue(frame.slice(4)); c.close(); } });
  const failure = new Error("consumer failed");
  const subscriber = new BrowserSubscriber({}, { onObject() { throw failure; } });
  subscriber.alias = 0;
  await assert.rejects(subscriber.readStream(stream), (error) => error === failure);
  assert.equal(stream.locked, false);
});

test("retiring a subscription releases its background reader without an unhandled rejection", async () => {
  let controller;
  const stream = new ReadableStream({ start(value) { controller = value; } });
  controller.enqueue(new Uint8Array([1, 0, 0]));
  assert.deepEqual(await readMoqtControlMessage(stream), new Uint8Array([1, 0, 0]));
  controller.error(new Error("The session is closed."));
  await delay(10);
  assert.equal(stream.locked, false);
});

test("concurrent audio/video datagrams share one writer without lock errors", async () => {
  let resolveWrite;
  const frames = [];
  const writable = new WritableStream({ async write(frame) { frames.push(frame); if (frames.length === 1) await new Promise((resolve) => { resolveWrite = resolve; }); } });
  const publisher = new BrowserPublisher({ transport: { datagrams: { maxDatagramSize: 1200, writable } } }, { videoDeltaTransportMode: "datagram_first" });
  publisher.aliases.set("audio", 0); publisher.aliases.set("video", 1);
  const audio = publisher.send({ header: header("audio"), payload: new Uint8Array([1]) });
  const video = publisher.send({ header: header("video_delta"), payload: new Uint8Array([2]) });
  await delay(1); resolveWrite();
  await Promise.all([audio, video]);
  assert.equal(frames.length, 2);
  assert.equal(writable.locked, true);
  await publisher.datagramWriter.abort();
});

test("datagram timeouts bound outstanding writes and recover once the writer progresses", async () => {
  let release;
  const writable = new WritableStream({ async write() { await new Promise((resolve) => { release = resolve; }); } });
  const publisher = new BrowserPublisher({ transport: { datagrams: { maxDatagramSize: 1200, writable } } }, { writeTimeoutMs: 5 });
  publisher.aliases.set("audio", 0);
  const send = () => publisher.send({ header: header("audio"), payload: new Uint8Array([1]) });
  await assert.rejects(send(), /stalled/);
  await assert.rejects(send(), /stalled/);
  await assert.rejects(send(), /queue is full/);
  assert.equal(publisher.pendingDatagrams, 2);
  release(); await delay(1); release(); await delay(1);
  assert.equal(publisher.pendingDatagrams, 0);
  const recovered = send(); await delay(1); release(); await recovered;
  await publisher.datagramWriter.abort();
});
