import test from "node:test";
import { createClientAppState } from "../src/app/client-state.ts";
import { PublisherSendController } from "../src/media/publisher-send-controller.ts";
import { DEFAULT_CONGESTION_POLICY } from "@moqcast/web-sdk";
import assert from "node:assert/strict";
import { calculateCongestionState, desiredVideoProfile, senderControllerDecision } from "../src/media/publisher-congestion-policy.ts";
import { setTimeout as delay } from "node:timers/promises";

function setGlobal(t, name, value) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
  t.after(() => {
    if (descriptor) Object.defineProperty(globalThis, name, descriptor);
    else delete globalThis[name];
  });
}

function state() { return createClientAppState({ videoProfile: "p720_mid", videoDeltaTransportMode: "stream_first" }); }

const noop = () => {};

const header = (priority, sequence = 0n) => ({ priority, sequence, track: priority === "audio" ? "audio" : "video",
  payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk", groupId: 1n, objectId: sequence,
  captureTimestampUs: 1000n, encodeTimestampUs: 1000n, sendTimestampUs: 1000n });

function setWindow(t) {
  const previous = globalThis.window;
  globalThis.window = { location: { hostname: "localhost", protocol: "http:" }, setTimeout, clearTimeout };
  t.after(() => { if (previous === undefined) delete globalThis.window; else globalThis.window = previous; });
}

function sender(t, send) {
  setWindow(t);
  const value = state(); value.session.clientState = "publishing";
  const controller = new PublisherSendController({ state: () => value, congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
    currentVideoProfile: () => ({ id: "p720_mid", width: 1280, height: 720, fps: 30, bitrateBps: 1_000_000 }),
    hasVideoEncoder: () => false, configureVideoEncoder: () => false, hasMediaConnection: () => true,
    sendMediaObject: send, resetReliableTrackWriter: noop, resetRetiringReliableTrackWriters: noop,
    finishReliableTrackWriter: noop, log: noop, scheduleMetricsRender: noop });
  controller.updateCongestionState = noop;
  return { value, controller };
}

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

test("blocked video sends do not block audio; both lanes stay ordered and drain counters", async (t) => {
  let releaseVideo;
  const calls = [];
  const { value, controller } = sender(t, async ({ header }) => {
    calls.push([header.priority, header.sequence]);
    if (header.priority === "video_delta") await new Promise((resolve) => { releaseVideo = resolve; });
    return { wireBytes: 1 };
  });
  await controller.sendObject(header("video_delta"), new Uint8Array([1]), "video_delta");
  await controller.sendObject(header("audio", 1n), new Uint8Array([1]), "audio");
  await controller.sendObject(header("audio", 2n), new Uint8Array([1]), "audio");
  await delay(1);
  assert.deepEqual(calls, [["video_delta", 0n], ["audio", 1n], ["audio", 2n]]);
  assert.equal(value.publisherSend.pending.objects, 1);
  releaseVideo(); await delay(1);
  assert.equal(value.publisherSend.pending.objects, 0);
  assert.equal(value.publisherSend.pending.bytes, 0);
  assert.equal(controller.activeLanes.size, 0);
});

test("audio queues discard old packets and severe video recovery preserves queued audio", async (t) => {
  let release;
  const { value, controller } = sender(t, async () => {
    await new Promise((resolve) => { release = resolve; }); return { wireBytes: 1 };
  });
  await controller.sendObject(header("audio"), new Uint8Array([1]), "audio");
  for (let i = 1; i <= 6; i++) await controller.sendObject(header("audio", BigInt(i)), new Uint8Array([i]), "audio");
  assert.equal(controller.queue.length, 3);
  assert.deepEqual(controller.queue.map((entry) => Number(entry.header.sequence)), [4, 5, 6]);
  controller.shedSevereCongestion("test");
  assert.equal(controller.queue.length, 3);
  for (const entry of controller.queue) entry.createdAt = performance.now() - 121;
  controller.pruneMediaSendQueue();
  assert.equal(controller.queue.length, 0);
  release(); await delay(1);
  assert.equal(value.publisherSend.pending.objects, 0);
});

test("clearing the publisher resets rate history and Relay ingress baselines", (t) => {
  const { value, controller } = sender(t, async () => ({ wireBytes: 1 }));
  value.session.role = "publisher";
  value.session.response = { namespace: { tenant_id: "test", room_id: "room", publisher_id: "camera" } };
  const stats = (bytes) => ({ track_stats: [{ namespace: "tenant/test/room/room/publisher/camera", ingested_bytes: bytes }] });
  value.publisherSend.sent.bytes = 100_000;
  controller.observeRelayStats(stats(0), 1000);
  value.publisherSend.sent.bytes = 200_000;
  controller.observeRelayStats(stats(50_000), 3000);
  assert.equal(value.adaptation.rateControl.estimate.observedAt, 3000);
  controller.clearQueue();
  assert.equal(value.adaptation.rateControl.estimate, undefined);
  value.publisherSend.sent.bytes = 300_000;
  controller.observeRelayStats(stats(100_000), 5000);
  assert.equal(value.adaptation.rateControl.estimate, undefined);
  controller.observeTransportStats({ timestamp: 5100, estimatedSendRateKbps: 800, atSendCapacity: true });
  assert.equal(value.adaptation.rateControl.estimate.observedAt, 5100);
  controller.observeTransportStats({ timestamp: 5200, estimatedSendRateKbps: 500, atSendCapacity: true });
  assert.equal(value.adaptation.rateControl.estimate.observedAt, 5100);
});

test("profile adaptation coordinates encoder reconfiguration with writer and keyframe recovery", (t) => {
  setWindow(t);
  const value = state();
  const calls = [];
  const profile = { id: "p720_low", label: "low", bitrateBps: 600_000 };
  const controller = new PublisherSendController({
    state: () => value,
    currentVideoProfile: () => ({ id: "p720_mid", label: "mid" }),
    configureVideoEncoder: (next, reset) => { calls.push(["configure", next.id, reset]); return true; },
    resetReliableTrackWriter: (track) => calls.push(["reset", track]),
    resetRetiringReliableTrackWriters: () => calls.push(["retire"]),
    log: noop, scheduleMetricsRender: noop,
  });
  controller.applyVideoProfile(profile, "downgrade");
  assert.deepEqual(calls, [["configure", "p720_low", true], ["reset", "camera/main/video"], ["retire"]]);
  assert.equal(value.adaptation.profile.current, "p720_low");
  assert.equal(value.adaptation.video.forceNextKeyframe, true);
  assert.equal(value.adaptation.video.dropDeltasUntilKeyframe, true);
  assert.equal(value.adaptation.profile.transitionCount, 1);
});

test("normal keyframes do not rotate GOP writers; recovery still cancels obsolete objects", async (t) => {
  const { value, controller } = sender(t, async () => ({ wireBytes: 1 }));
  const resets = [];
  controller.options.finishReliableTrackWriter = () =>
    assert.fail("normal keyframe must not rotate a GOP stream");
  controller.options.resetReliableTrackWriter = (track) => resets.push(track);
  await controller.sendObject(
    header("video_keyframe"),
    new Uint8Array([1]),
    "video_keyframe",
  );
  await controller.waitForIdle();
  assert.deepEqual(resets, []);
  value.adaptation.video.dropDeltasUntilKeyframe = true;
  await controller.sendObject(
    header("video_keyframe", 1n),
    new Uint8Array([1]),
    "video_keyframe",
  );
  await controller.waitForIdle();
  assert.deepEqual(resets, ["video"]);
  assert.equal(value.adaptation.video.dropDeltasUntilKeyframe, false);
});
