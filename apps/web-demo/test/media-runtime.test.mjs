import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { VideoReceiveBuffer } from "../src/video-receive-buffer.ts";
import { VideoFramePacer } from "../src/video-frame-pacer.ts";
import { MediaCodecsController } from "../src/media-codecs.ts";
import { PublisherSendController } from "../src/publisher-send-controller.ts";
import { MediaTransportController } from "../src/media-transport-controller.ts";
import {
  calculateCongestionState,
  desiredVideoProfile,
  senderControllerDecision,
} from "../src/publisher-congestion-policy.ts";
import { createClientAppState } from "../src/client-state.ts";
import { setClientState } from "../src/client-lifecycle.ts";
import { BrowserSubscriber, DEFAULT_CONGESTION_POLICY } from "../../../packages/web-sdk/src/client.ts";
import {
  deriveWebTransportStats,
  extractWebTransportStatsReport,
  readWebTransportStats,
} from "../../../packages/web-sdk/src/media-utils.ts";
import {
  deriveRelayPublisherIngressRate,
  relayPublisherIngestedBytes,
} from "../../../packages/web-sdk/src/relay-stats.ts";
import {
  DEFAULT_WEB_MEDIA_RATE_POLICY,
  WebMediaRateController,
} from "../../../packages/web-sdk/src/quic-media-rate-controller.ts";
import { encodeMoqtSubgroup } from "../../../packages/web-sdk/src/moqt.ts";

const sharedRateFixtures = JSON.parse(readFileSync(
  path.join(process.env.MOQCAST_WORKSPACE_ROOT, "tests/fixtures/media-rate-controller.json"),
  "utf8",
));

const object = (sequence, keyframe = false, groupId = 1n) => ({
  trackAlias: 0, groupId, objectId: BigInt(sequence), sequence,
  priority: keyframe ? "video_keyframe" : "video_delta",
  payloadKind: "encoded_video_chunk", payload: new Uint8Array([sequence, 2, 3]), payloadLen: 3,
  captureTimestampUs: Date.now() * 1000, encodeTimestampUs: 0, sendTimestampUs: 0,
  relayIngestTimestampUs: 0, relayFanoutTimestampUs: 0,
});

test("client lifecycle applies expected transitions and reports unexpected transitions", (t) => {
  const state = { session: { clientState: "idle" } };
  const warnings = [];
  const originalWarn = console.warn;
  console.warn = (message) => warnings.push(message);
  t.after(() => { console.warn = originalWarn; });

  setClientState(state, "signaling");
  setClientState(state, "publishing");

  assert.equal(state.session.clientState, "publishing");
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /signaling -> publishing/);
});

function bufferFixture(t, maxWaitMs = 40, maxObjects = 8, maxBytes = 2 * 1024 * 1024) {
  const output = [];
  let gaps = 0;
  const buffer = new VideoReceiveBuffer((frame, receivedAt) => output.push([frame.sequence, receivedAt]), () => gaps++, maxWaitMs, maxObjects, maxBytes);
  t.after(() => buffer.reset());
  return { buffer, output, gaps: () => gaps };
}

test("ordered video has no buffering delay; duplicates and late packets are ignored", (t) => {
  const { buffer, output, gaps } = bufferFixture(t);
  buffer.push(object(0, true), 10);
  buffer.push(object(1), 11);
  buffer.push(object(1), 12);
  buffer.push(object(0, true), 13);
  assert.deepEqual(output, [[0, 10], [1, 11]]);
  assert.equal(gaps(), 0);
});

test("reorders video while preserving original receive timestamps", (t) => {
  const { buffer, output } = bufferFixture(t);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  assert.deepEqual(output, [[0, 10]]);
  buffer.push(object(1), 15);
  assert.deepEqual(output, [[0, 10], [1, 15], [2, 12]]);
});

test("a delta that overtakes its reliable keyframe waits for that keyframe", (t) => {
  const { buffer, output } = bufferFixture(t);
  buffer.push(object(1), 10);
  assert.equal(output.length, 0);
  buffer.push(object(0, true), 15);
  assert.deepEqual(output, [[0, 15], [1, 10]]);
});

test("a missing packet expires without further arrivals; late deltas never resume decoding", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  await delay(20);
  assert.equal(gaps(), 1);
  buffer.push(object(1), 30);
  buffer.push(object(3), 31);
  assert.deepEqual(output, [[0, 10]]);
  buffer.push(object(4, true, 2n), 32);
  buffer.push(object(5, false, 2n), 33);
  assert.deepEqual(output, [[0, 10], [4, 32], [5, 33]]);
});

test("a new keyframe bypasses an older hole and cancels its timer", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  buffer.push(object(3, true, 2n), 13);
  buffer.push(object(4, false, 2n), 14);
  await delay(20);
  assert.deepEqual(output.map(([sequence]) => sequence), [0, 3, 4]);
  assert.equal(gaps(), 0);
});

test("contiguous sequence numbers cannot cross a GOP without its keyframe", (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 40, 2);
  buffer.push(object(0, true), 10);
  buffer.push(object(1, false, 2n), 11);
  buffer.push(object(2, false, 2n), 12);
  assert.deepEqual(output, [[0, 10]]);
  assert.equal(gaps(), 1);
});

test("reorder buffer enforces a byte bound as well as an object bound", (t) => {
  const { buffer, gaps } = bufferFixture(t, 40, 8, 5);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  buffer.push(object(3), 13);
  assert.equal(gaps(), 1);
});

test("reset cancels pending recovery and accepts a restarted sequence", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(100, true), 10);
  buffer.push(object(102), 12);
  buffer.reset();
  buffer.push(object(0, true), 20);
  await delay(20);
  assert.deepEqual(output, [[100, 10], [0, 20]]);
  assert.equal(gaps(), 0);
});

for (const targetFps of [15, 24, 30]) {
  test(`30fps capture actually submits ${targetFps}fps to the encoder`, () => {
    const pacer = new VideoFramePacer();
    const encoded = Array.from({ length: 300 }, (_, index) => Math.round(index * 1_000_000 / 30))
      .filter((timestamp) => pacer.shouldEncode(timestamp, targetFps));
    assert.equal(encoded.length, targetFps * 10);
  });
}

test("frame pacing responds immediately to keyframe requests and profile changes", () => {
  const pacer = new VideoFramePacer();
  assert.equal(pacer.shouldEncode(0, 15), true);
  assert.equal(pacer.shouldEncode(33_333, 15), false);
  assert.equal(pacer.shouldEncode(33_333, 15, true), true);
  assert.equal(pacer.shouldEncode(66_666, 30), true);
  assert.equal(pacer.shouldEncode(0, 30), true); // source timestamp restarts
  assert.equal(pacer.shouldEncode(10_000_000, 30), true);
  assert.equal(pacer.shouldEncode(10_001_000, 30), false); // no catch-up burst
});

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

test("media transport reports unavailable stats and still emits an observation", () => {
  const state = { transport: { media: { statsSupport: "unknown" } } };
  const observations = [];
  const controller = new MediaTransportController({
    state: () => state,
    onStatsUpdated: (stats) => observations.push(stats),
    scheduleMetricsRender: () => {},
  });
  controller.connection = {};
  controller.updateStats();
  assert.equal(state.transport.media.statsSupport, "unavailable");
  assert.deepEqual(observations, [undefined]);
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

test("application-limited send rate does not force the lowest video profile", (t) => {
  setGlobal(t, "window", { location: { hostname: "localhost", protocol: "http:" } });
  const state = createClientAppState({ videoProfile: "p720_mid", videoDeltaTransportMode: "stream_first" });
  state.transport.media.stats = { estimatedSendRateKbps: 100, atSendCapacity: false };
  const controller = new PublisherSendController({ state: () => state, congestionPolicy: () => DEFAULT_CONGESTION_POLICY });
  assert.equal(controller.desiredProfileForCongestion("normal"), "p720_mid");
  state.transport.media.stats.atSendCapacity = true;
  assert.equal(controller.desiredProfileForCongestion("normal"), "p720_floor");
});

test("enforced QUIC rate estimate constrains profiles while shadow mode does not", (t) => {
  setGlobal(t, "window", { location: { hostname: "localhost", protocol: "http:" } });
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
    rateControlMode: "shadow",
  });
  state.adaptation.rateControl.estimate = {
    observedAt: 1_000,
    targetBitrateBps: 416_000,
    state: "normal",
    confidence: "high",
    source: "quic_estimate",
    reasons: ["quic_capacity_below_current_profile"],
  };
  const controller = new PublisherSendController({
    state: () => state,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
  });
  assert.equal(controller.desiredProfileForCongestion("normal"), "p720_mid");
  state.adaptation.rateControl.mode = "enforced";
  assert.equal(controller.desiredProfileForCongestion("normal"), "p720_floor");
});

test("congestion policy selects severity from transport and sender pressure", () => {
  const baseline = { writeP95Ms: 0, pendingObjects: 0, lastObjectAgeMs: 0 };
  assert.equal(calculateCongestionState(baseline, DEFAULT_CONGESTION_POLICY), "normal");
  assert.equal(calculateCongestionState({
    ...baseline,
    pendingObjects: DEFAULT_CONGESTION_POLICY.congested_pending_objects,
  }, DEFAULT_CONGESTION_POLICY), "congested");
  assert.equal(calculateCongestionState({
    ...baseline,
    transport: {
      packetsSentDelta: 100,
      packetsLostDelta: Math.ceil(DEFAULT_CONGESTION_POLICY.severe_loss_per_mille / 10),
    },
  }, DEFAULT_CONGESTION_POLICY), "severe");
});

test("congestion policy keeps application-limited profiles and makes datagram decisions", (t) => {
  setGlobal(t, "window", { location: { hostname: "localhost", protocol: "http:" } });
  assert.equal(desiredVideoProfile(
    "normal",
    { estimatedSendRateKbps: 100, atSendCapacity: false },
    DEFAULT_CONGESTION_POLICY,
  ), "p720_mid");
  const decision = senderControllerDecision({
    priority: "video_delta",
    payloadKind: "encoded_video_chunk",
    payloadBytes: 1400,
    maxDatagramSize: 1200,
    objectAgeMs: DEFAULT_CONGESTION_POLICY.guarded_delta_max_age_ms,
  }, {
    congestion: "guarded",
    pendingObjects: 0,
    deltaTransportMode: "datagram_first",
    profileTarget: "p720_low",
  }, DEFAULT_CONGESTION_POLICY);
  assert.equal(decision.dropReason, "object_age");
  assert.equal(decision.preferDatagram, true);
  assert.equal(decision.fallbackToStream, true);
  assert.equal(decision.profileTarget, "p720_low");
});

function setGlobal(t, name, value) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
  t.after(() => {
    if (descriptor) Object.defineProperty(globalThis, name, descriptor);
    else delete globalThis[name];
  });
}

test("decoder integration waits on missing references, requests recovery and resumes only at a keyframe", async (t) => {
  const decoded = [], decoders = [], requests = [];
  class Decoder {
    decodeQueueSize = 0;
    closed = false;
    constructor(callbacks) { this.callbacks = callbacks; decoders.push(this); }
    configure() {}
    decode(chunk) { assert.equal(this.closed, false); decoded.push(chunk.data[0]); }
    close() { this.closed = true; }
  }
  setGlobal(t, "window", { VideoDecoder: Decoder });
  setGlobal(t, "VideoDecoder", Decoder);
  setGlobal(t, "EncodedVideoChunk", class { constructor(init) { Object.assign(this, init); } });
  const state = createClientAppState({ videoProfile: "p720_mid", videoDeltaTransportMode: "stream_first" });
  const controller = new MediaCodecsController({
    state: () => state, recordDrop() {}, requestKeyframe: (reason) => requests.push(reason),
    videoTrack: () => undefined, audioTrack: () => undefined,
    currentVideoProfile: () => ({ id: "p720_mid", width: 1280, height: 720, fps: 30, bitrateBps: 1_000_000 }),
    configuredVideoProfileId: () => "p720_mid", sendObject: async () => {},
    promoteCongestionImmediately() {}, setDecodedVideoFrame() {}, playDecodedAudio() {},
    scheduleMetricsRender() {}, debugMedia() {}, shouldDebugMedia: () => false, log() {},
    keyframeIntervalMs: 2000, staleVideoReceiveLatencyMs: 3000,
    videoDebugLogInterval: 30, audioDebugLogInterval: 50,
    videoDecoderQueueDropThresholds: { stream_first: 5 },
  });
  t.after(() => controller.resetVideoReception());
  controller.decodeMediaObject(object(0, true), Date.now());
  controller.decodeMediaObject(object(2), Date.now());
  controller.decodeMediaObject(object(1), Date.now());
  assert.deepEqual(decoded, [0, 1, 2]);
  controller.decodeMediaObject(object(4), Date.now());
  await delay(60);
  assert.equal(state.codec.video.waitingForKeyframe, true);
  assert.equal(decoders[0].closed, true);
  assert.deepEqual(requests, ["sequence_gap"]);
  controller.decodeMediaObject(object(3), Date.now());
  assert.deepEqual(decoded, [0, 1, 2]);
  controller.decodeMediaObject(object(5, true, 2n), Date.now());
  controller.decodeMediaObject(object(6, false, 2n), Date.now());
  assert.deepEqual(decoded, [0, 1, 2, 5, 6]);
  assert.equal(state.codec.video.waitingForKeyframe, false);
  // A late callback from a replaced decoder cannot close the new decoder.
  decoders[0].callbacks.error(new Error("obsolete decoder"));
  assert.equal(controller.videoDecoder, decoders[1]);
  let frameClosed = false;
  decoders[0].callbacks.output({ close() { frameClosed = true; } });
  assert.equal(frameClosed, true);
  controller.resetVideoReception();
  controller.decodeMediaObject(object(0, true), Date.now());
  assert.equal(decoded.at(-1), 0);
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

import "./media-v2.test.mjs";
