import test from "node:test";
import { readFileSync } from "node:fs";
import { VIDEO_PROFILES, videoProfileById } from "../../src/media/video-profiles.ts";
import { createClientAppState } from "../../src/app/client-state.ts";
import { PublisherSendController } from "../../src/media/publisher-send-controller.ts";
import { DEFAULT_CONGESTION_POLICY } from "@moqcast/web-sdk";
import assert from "node:assert/strict";
import {
  calculateCongestionState,
  desiredVideoProfile,
  senderControllerDecision,
} from "../../src/media/publisher-congestion-policy.ts";
import { setTimeout as delay } from "node:timers/promises";

function setGlobal(t, name, value) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
  t.after(() => {
    if (descriptor) Object.defineProperty(globalThis, name, descriptor);
    else delete globalThis[name];
  });
}

function state() {
  return createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
    rateControlMode: "enforced",
  });
}

const noop = () => {};

const header = (priority, objectId = 0n) => ({
  priority,
  track: priority === "audio" ? "audio" : "video",
  payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk",
  groupId: 1n,
  objectId,
  captureTimestampUs: 1000n,
  encodeTimestampUs: 1000n,
  sendTimestampUs: 1000n,
});

function setWindow(t) {
  const previous = globalThis.window;
  globalThis.window = {
    location: { hostname: "localhost", protocol: "http:" },
    setTimeout,
    clearTimeout,
  };
  t.after(() => {
    if (previous === undefined) delete globalThis.window;
    else globalThis.window = previous;
  });
}

function sender(t, send) {
  setWindow(t);
  const value = state();
  value.session.clientState = "publishing";
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
    currentVideoProfile: () => ({
      id: "p720_mid",
      width: 1280,
      height: 720,
      fps: 30,
      bitrateBps: 1_000_000,
    }),
    hasVideoEncoder: () => false,
    configureVideoEncoder: () => false,
    hasMediaConnection: () => true,
    sendMediaObject: send,
    resetReliableTrackWriter: noop,
    log: noop,
    scheduleMetricsRender: noop,
  });
  controller.updateCongestionState = noop;
  return { value, controller };
}

test("application-limited send rate does not force the lowest video profile", (t) => {
  setGlobal(t, "window", { location: { hostname: "localhost", protocol: "http:" } });
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  state.transport.media.stats = { estimatedSendRateKbps: 100, atSendCapacity: false };
  const controller = new PublisherSendController({
    state: () => state,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
  });
  assert.equal(controller.desiredProfileForCongestion("normal"), "p720_mid");
  state.transport.media.stats.atSendCapacity = true;
  assert.equal(controller.desiredProfileForCongestion("normal"), "p180_emergency");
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
  assert.equal(
    calculateCongestionState(
      {
        ...baseline,
        pendingObjects: DEFAULT_CONGESTION_POLICY.congested_pending_objects,
      },
      DEFAULT_CONGESTION_POLICY,
    ),
    "congested",
  );
  assert.equal(
    calculateCongestionState(
      {
        ...baseline,
        transport: {
          packetsSentDelta: 100,
          packetsLostDelta: Math.ceil(DEFAULT_CONGESTION_POLICY.severe_loss_per_mille / 10),
        },
      },
      DEFAULT_CONGESTION_POLICY,
    ),
    "severe",
  );
});

test("congestion policy keeps application-limited profiles and makes datagram decisions", (t) => {
  setGlobal(t, "window", { location: { hostname: "localhost", protocol: "http:" } });
  assert.equal(
    desiredVideoProfile(
      "normal",
      { estimatedSendRateKbps: 100, atSendCapacity: false },
      DEFAULT_CONGESTION_POLICY,
    ).id,
    "p720_mid",
  );
  const decision = senderControllerDecision(
    {
      priority: "video_delta",
      payloadKind: "encoded_video_chunk",
      payloadBytes: 1400,
      maxDatagramSize: 1200,
      objectAgeMs: DEFAULT_CONGESTION_POLICY.guarded_delta_max_age_ms,
    },
    {
      congestion: "guarded",
      pendingObjects: 0,
      deltaTransportMode: "datagram_first",
      profileTarget: "p720_low",
    },
    DEFAULT_CONGESTION_POLICY,
  );
  assert.equal(decision.dropReason, "object_age");
  assert.equal(decision.preferDatagram, true);
  assert.equal(decision.fallbackToStream, true);
  assert.equal(decision.profileTarget, "p720_low");
});

test("blocked video sends do not block audio; both lanes stay ordered and drain counters", async (t) => {
  let releaseVideo;
  const calls = [];
  const { value, controller } = sender(t, async ({ header }) => {
    calls.push([header.priority, header.objectId]);
    if (header.priority === "video_delta")
      await new Promise((resolve) => {
        releaseVideo = resolve;
      });
    return { wireBytes: 1 };
  });
  await controller.sendObject(header("video_delta"), new Uint8Array([1]), "video_delta");
  await controller.sendObject(header("audio", 1n), new Uint8Array([1]), "audio");
  await controller.sendObject(header("audio", 2n), new Uint8Array([1]), "audio");
  await delay(1);
  assert.deepEqual(calls, [
    ["video_delta", 0n],
    ["audio", 1n],
    ["audio", 2n],
  ]);
  assert.equal(value.publisherSend.pending.objects, 1);
  releaseVideo();
  await delay(1);
  assert.equal(value.publisherSend.pending.objects, 0);
  assert.equal(value.publisherSend.pending.bytes, 0);
  assert.equal(controller.activeLanes.size, 0);
});

test("audio queues discard old packets and severe video recovery preserves queued audio", async (t) => {
  let release;
  const { value, controller } = sender(t, async () => {
    await new Promise((resolve) => {
      release = resolve;
    });
    return { wireBytes: 1 };
  });
  await controller.sendObject(header("audio"), new Uint8Array([1]), "audio");
  for (let i = 1; i <= 6; i++)
    await controller.sendObject(header("audio", BigInt(i)), new Uint8Array([i]), "audio");
  assert.equal(controller.queue.length, 3);
  assert.deepEqual(
    controller.queue.map((entry) => Number(entry.header.objectId)),
    [4, 5, 6],
  );
  controller.shedSevereCongestion("test");
  assert.equal(controller.queue.length, 3);
  for (const entry of controller.queue) entry.createdAt = performance.now() - 121;
  controller.pruneMediaSendQueue();
  assert.equal(controller.queue.length, 0);
  release();
  await delay(1);
  assert.equal(value.publisherSend.pending.objects, 0);
});

test("clearing the publisher resets rate history and Relay ingress baselines", (t) => {
  let now = 1000;
  setGlobal(t, "performance", { now: () => now });
  const { value, controller } = sender(t, async () => ({ wireBytes: 1 }));
  value.session.role = "publisher";
  value.session.response = {
    namespace: { tenant_id: "test", room_id: "room", publisher_id: "camera" },
  };
  const stats = (bytes) => ({
    track_stats: [{ namespace: "tenant/test/room/room/publisher/camera", ingested_bytes: bytes }],
  });
  value.publisherSend.sent.bytes = 100_000;
  controller.observeRelayStats(stats(0), 1000);
  value.publisherSend.sent.bytes = 200_000;
  now = 3000;
  controller.observeRelayStats(stats(50_000), 3000);
  assert.equal(value.adaptation.rateControl.estimate.observedAt, 3000);
  controller.clearQueue();
  assert.equal(value.adaptation.rateControl.estimate, undefined);
  value.publisherSend.sent.bytes = 300_000;
  now = 5000;
  controller.observeRelayStats(stats(100_000), 5000);
  assert.equal(value.adaptation.rateControl.estimate, undefined);
  now = 5100;
  controller.observeTransportStats({
    timestamp: 5100,
    estimatedSendRateKbps: 800,
    atSendCapacity: true,
  });
  assert.equal(value.adaptation.rateControl.estimate.observedAt, 5100);
  now = 5200;
  controller.observeTransportStats({
    timestamp: 5200,
    estimatedSendRateKbps: 500,
    atSendCapacity: true,
  });
  assert.equal(value.adaptation.rateControl.estimate.observedAt, 5100);
});

test("a single Relay capacity interval cannot cap an uplink profile", (t) => {
  let now = 1000;
  setGlobal(t, "performance", { now: () => now });
  const { value, controller } = sender(t, async () => ({ wireBytes: 1 }));
  value.session.role = "publisher";
  value.session.response = {
    namespace: { tenant_id: "test", room_id: "room", publisher_id: "camera" },
  };
  const stats = (bytes) => ({
    track_stats: [{ namespace: "tenant/test/room/room/publisher/camera", ingested_bytes: bytes }],
  });

  value.publisherSend.sent.bytes = 100_000;
  controller.observeRelayStats(stats(0), now);
  value.publisherSend.sent.bytes = 200_000;
  now = 2000;
  controller.observeRelayStats(stats(50_000), now);
  assert.equal(value.adaptation.rateControl.estimate.source, "current_bitrate");
  assert.equal(value.adaptation.rateControl.estimate.capacityBps, undefined);

  value.publisherSend.sent.bytes = 300_000;
  now = 3000;
  controller.observeRelayStats(stats(100_000), now);
  assert.equal(value.adaptation.rateControl.estimate.source, "relay_ingress_goodput");
  assert.equal(value.adaptation.rateControl.estimate.capacityBps, 400_000);
});

test("profile adaptation coordinates encoder reconfiguration with writer and keyframe recovery", (t) => {
  setWindow(t);
  const value = state();
  const calls = [];
  const profile = { id: "p720_low", label: "low", bitrateBps: 600_000 };
  const controller = new PublisherSendController({
    state: () => value,
    currentVideoProfile: () => ({ id: "p720_mid", label: "mid" }),
    configureVideoEncoder: (next, reset) => {
      calls.push(["configure", next.id, reset]);
      return true;
    },
    resetReliableTrackWriter: (track) => calls.push(["reset", track]),
    log: noop,
    scheduleMetricsRender: noop,
  });
  controller.applyVideoProfile(profile, "downgrade");
  assert.deepEqual(calls, [
    ["configure", "p720_low", true],
    ["reset", "camera/main/video"],
  ]);
  assert.equal(value.adaptation.profile.current, "p720_low");
  assert.equal(value.adaptation.video.forceNextKeyframe, true);
  assert.equal(value.adaptation.video.dropDeltasUntilKeyframe, true);
  assert.equal(value.adaptation.profile.transitionCount, 1);
});

for (const mode of ["off", "shadow"]) {
  test(`${mode} keeps pressure sensing active without changing the encoder`, (t) => {
    setWindow(t);
    setGlobal(t, "performance", { now: () => 60_000 });
    const value = state();
    value.session.clientState = "publishing";
    value.adaptation.rateControl.mode = mode;
    value.adaptation.profile.since = 0;
    value.adaptation.congestion.current = "severe";
    value.adaptation.congestion.since = 0;
    value.publisherSend.pending.objects = 1000;
    let changes = 0;
    const controller = new PublisherSendController({
      state: () => value,
      congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
      currentVideoProfile: () => ({ id: "p720_mid" }),
      hasVideoEncoder: () => true,
      configureVideoEncoder: () => {
        changes++;
        return true;
      },
      log: noop,
    });
    controller.updateCongestionState();
    controller.applyVideoProfile({ id: "p180_emergency" }, "downgrade");
    assert.equal(value.adaptation.congestion.current, "severe");
    assert.equal(changes, 0);
    assert.equal(value.adaptation.profile.current, "p720_mid");
  });
}

test("normal keyframes do not rotate GOP writers; recovery still cancels obsolete objects", async (t) => {
  const { value, controller } = sender(t, async () => ({ wireBytes: 1 }));
  const resets = [];
  controller.options.resetReliableTrackWriter = (track) => resets.push(track);
  await controller.sendObject(header("video_keyframe"), new Uint8Array([1]), "video_keyframe");
  await controller.waitForIdle();
  assert.deepEqual(resets, []);
  value.adaptation.video.dropDeltasUntilKeyframe = true;
  await controller.sendObject(header("video_keyframe", 1n), new Uint8Array([1]), "video_keyframe");
  await controller.waitForIdle();
  assert.deepEqual(resets, ["video"]);
  assert.equal(value.adaptation.video.dropDeltasUntilKeyframe, false);
});

test("repeated recovery requests preserve an in-flight recovery keyframe", async (t) => {
  let release;
  const { value, controller } = sender(t, async () => {
    await new Promise((resolve) => {
      release = resolve;
    });
    return { wireBytes: 1 };
  });
  const resets = [];
  controller.options.resetReliableTrackWriter = (track) => resets.push(track);
  controller.requireFreshVideoKeyframe("video", "lost delta");
  await controller.sendObject(header("video_keyframe"), new Uint8Array([1]), "video_keyframe");
  const before = resets.length;
  controller.requireFreshVideoKeyframe("video", "another lost delta");
  controller.requireFreshVideoKeyframe("video", "duplicate recovery");
  await controller.sendObject(header("video_keyframe", 1n), new Uint8Array([2]), "video_keyframe");
  assert.equal(resets.length, before);
  assert.equal(controller.queue.length, 0);
  assert.equal(value.adaptation.video.dropDeltasUntilKeyframe, true);
  release();
  await controller.waitForIdle();
  assert.equal(value.adaptation.video.dropDeltasUntilKeyframe, false);
  assert.equal(value.publisherSend.pending.objects, 0);
});

test("a cancelled old send cannot invalidate the replacement recovery generation", async (t) => {
  let rejectOld;
  const { value, controller } = sender(t, async ({ header }) => {
    if (header.priority === "video_delta")
      await new Promise((_, reject) => {
        rejectOld = reject;
      });
    return { wireBytes: 1 };
  });
  const resets = [];
  controller.options.resetReliableTrackWriter = (track) => resets.push(track);
  await controller.sendObject(header("video_delta"), new Uint8Array([1]), "video_delta");
  controller.requireFreshVideoKeyframe("video", "new generation");
  rejectOld(new Error("cancelled old write"));
  await controller.waitForIdle();
  assert.equal(resets.length, 1);
  await controller.sendObject(header("video_keyframe"), new Uint8Array([1]), "video_keyframe");
  await controller.waitForIdle();
  assert.equal(value.adaptation.video.dropDeltasUntilKeyframe, false);
});

test("trusted uplink capacity skips oversized profiles and reserves room for audio", (t) => {
  setWindow(t);
  setGlobal(t, "performance", { now: () => 2000 });
  const value = state();
  value.session.clientState = "publishing";
  value.adaptation.rateControl.mode = "enforced";
  value.adaptation.profile.since = 0;
  value.adaptation.congestion.since = 0;
  const changes = [];
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
    currentVideoProfile: () => ({ id: "p720_mid", bitrateBps: 1_000_000 }),
    hasVideoEncoder: () => true,
    configureVideoEncoder: (profile) => {
      changes.push(profile.id);
      return true;
    },
    resetReliableTrackWriter: noop,
    log: noop,
    scheduleMetricsRender: noop,
  });
  controller.observeTransportStats({
    timestamp: 2000,
    atSendCapacity: true,
    estimatedSendRateKbps: 400,
  });
  assert.equal(value.adaptation.rateControl.estimate.targetBitrateBps, 224_000);
  assert.deepEqual(changes, ["p180_low"]);
});

test("fast audio writes cannot hide video backpressure and old pressure expires", (t) => {
  let now = 0;
  setGlobal(t, "performance", { now: () => now });
  const { value, controller } = sender(t, async () => ({ wireBytes: 1 }));
  controller.recordWriteSample(150, "video");
  for (let i = 0; i < 100; i++) {
    now += 10;
    controller.recordWriteSample(1, "audio");
  }
  assert.equal(value.publisherSend.write.p95Ms, 150);
  now = 2001;
  controller.recordWriteSample(1, "audio");
  assert.equal(value.publisherSend.write.p95Ms, 1);
});

test("an unfinished video write is pressure even before a timing sample completes", (t) => {
  setGlobal(t, "performance", { now: () => 2000 });
  const { value, controller } = sender(t, async () => ({ wireBytes: 1 }));
  value.adaptation.rateControl.mode = "enforced";
  value.publisherSend.write.videoStartedAt = 1000;
  controller.observeTransportStats({
    timestamp: 2000,
    acknowledgedGoodputKbps: 500,
    atSendCapacity: false,
  });
  assert.equal(value.adaptation.rateControl.estimate.state, "severe");
  assert.equal(value.adaptation.rateControl.estimate.targetBitrateBps, 304_000);
});

test("video pipelines two objects while keyframes wait for previous writes", async (t) => {
  const releases = [],
    calls = [];
  const { controller } = sender(t, async ({ header }) => {
    calls.push(header.priority);
    if (header.priority === "video_delta") await new Promise((resolve) => releases.push(resolve));
    return { wireBytes: 1 };
  });
  await controller.sendObject(header("video_delta", 0n), new Uint8Array([1]), "video_delta");
  await controller.sendObject(header("video_delta", 1n), new Uint8Array([1]), "video_delta");
  await controller.sendObject(header("video_keyframe", 2n), new Uint8Array([1]), "video_keyframe");
  assert.deepEqual(calls, ["video_delta", "video_delta"]);
  releases[0]();
  await delay(1);
  assert.deepEqual(calls, ["video_delta", "video_delta"]);
  releases[1]();
  await controller.waitForIdle();
  assert.deepEqual(calls, ["video_delta", "video_delta", "video_keyframe"]);
});

test("stable high RTT does not classify an otherwise healthy path as congested", () => {
  const measurements = {
    transport: { smoothedRttMs: 1500, queueDelayMs: 0 },
    writeP95Ms: 0,
    pendingObjects: 0,
  };
  assert.equal(calculateCongestionState(measurements, DEFAULT_CONGESTION_POLICY), "normal");
  measurements.transport.queueDelayMs = 150;
  assert.equal(calculateCongestionState(measurements, DEFAULT_CONGESTION_POLICY), "congested");
});

test("historical drops stop blocking recovery after a full healthy hold", (t) => {
  setWindow(t);
  let now = 0;
  setGlobal(t, "performance", { now: () => now });
  const value = state();
  value.session.clientState = "publishing";
  value.adaptation.rateControl.estimate = { targetBitrateBps: 1_000_000, state: "normal" };
  value.adaptation.profile.current = "p360_low";
  value.adaptation.profile.useConfiguredSettings = false;
  value.adaptation.profile.since = 0;
  value.adaptation.congestion.current = "normal";
  value.adaptation.congestion.since = 0;
  const changes = [];
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => ({
      ...DEFAULT_CONGESTION_POLICY,
      profile_upgrade_hold_ms: 1000,
      profile_min_switch_interval_ms: 0,
    }),
    currentVideoProfile: () => ({ id: value.adaptation.profile.current, label: "test" }),
    hasVideoEncoder: () => true,
    configureVideoEncoder: (profile) => {
      changes.push(profile.id);
      return true;
    },
    resetReliableTrackWriter: noop,
    log: noop,
    scheduleMetricsRender: noop,
  });
  controller.updateCongestionState();
  now = 100;
  value.publisherSend.drops.objects = 1;
  controller.updateCongestionState();
  now = 200;
  controller.updateCongestionState();
  now = 1199;
  controller.updateCongestionState();
  assert.deepEqual(changes, []);
  now = 1200;
  controller.updateCongestionState();
  assert.deepEqual(changes, ["p720_floor"]);
});

test("healthy recovery can upgrade to the server ceiling but never past it", (t) => {
  setWindow(t);
  let now = 0;
  setGlobal(t, "performance", { now: () => now });
  const value = state();
  value.session.clientState = "publishing";
  value.session.response = {
    selected: {
      allowed_video_profiles: [
        { codec: "h264", width: 1280, height: 720, fps: 15, bitrate_bps: 400_000 },
      ],
    },
  };
  value.adaptation.rateControl.estimate = { targetBitrateBps: 1_000_000, state: "normal" };
  value.adaptation.profile.current = "p360_low";
  value.adaptation.profile.useConfiguredSettings = false;
  const changes = [];
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => ({
      ...DEFAULT_CONGESTION_POLICY,
      profile_upgrade_hold_ms: 1000,
    }),
    currentVideoProfile: () => ({ id: value.adaptation.profile.current, label: "test" }),
    hasVideoEncoder: () => true,
    configureVideoEncoder: (profile) => {
      changes.push(profile.id);
      return true;
    },
    resetReliableTrackWriter: noop,
    log: noop,
    scheduleMetricsRender: noop,
  });
  for (now of [0, 1000, 2000, 3000, 4000]) controller.updateCongestionState();
  assert.deepEqual(changes, ["p720_floor"]);
  assert.equal(value.adaptation.profile.current, "p720_floor");
});

test("enforced recovery keeps its healthy clock across ordinary in-flight frames and upgrades one tier", (t) => {
  setWindow(t);
  let now = 0;
  setGlobal(t, "performance", { now: () => now });
  const value = state();
  value.session.clientState = "publishing";
  value.adaptation.profile.current = "p180_emergency";
  value.adaptation.profile.since = 0;
  value.adaptation.congestion.since = 0;
  value.adaptation.rateControl.mode = "enforced";
  value.adaptation.rateControl.estimate = { targetBitrateBps: 700_000, state: "normal" };
  const changes = [];
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
    currentVideoProfile: () => ({ id: value.adaptation.profile.current, label: "test" }),
    hasVideoEncoder: () => true,
    configureVideoEncoder: (profile) => {
      changes.push(profile.id);
      return true;
    },
    resetReliableTrackWriter: noop,
    log: noop,
    scheduleMetricsRender: noop,
  });
  controller.updateCongestionState();
  now = 2500;
  value.publisherSend.pending.objects = 2;
  controller.updateCongestionState();
  now = 4999;
  value.publisherSend.pending.objects = 0;
  controller.updateCongestionState();
  assert.deepEqual(changes, []);
  now = 5000;
  controller.updateCongestionState();
  assert.deepEqual(changes, ["p180_low"]);
});

const adaptationCases = JSON.parse(
  readFileSync(
    `${process.env.MOQCAST_WORKSPACE_ROOT}/tests/fixtures/video-adaptation.json`,
    "utf8",
  ),
);
for (const scenario of adaptationCases) {
  test(`shared profile decisions: ${scenario.name}`, (t) => {
    setWindow(t);
    let now = 0;
    setGlobal(t, "performance", { now: () => now });
    const value = state();
    const { profile, congestion, rateControl } = value.adaptation;
    const initial = VIDEO_PROFILES.find((item) => item.bitrateBps === scenario.nominal) ?? {
      ...videoProfileById("p720_mid"),
      bitrateBps: scenario.nominal,
    };
    profile.negotiatedInitial = initial;
    profile.initial = profile.current = initial.id;
    value.session.clientState = "publishing";
    const current = () =>
      profile.useConfiguredSettings ? initial : videoProfileById(profile.current);
    const controller = new PublisherSendController({
      state: () => value,
      congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
      currentVideoProfile: current,
      hasVideoEncoder: () => true,
      configureVideoEncoder: () => true,
      resetReliableTrackWriter: noop,
      scheduleMetricsRender: noop,
      log: noop,
    });
    for (const event of scenario.events) {
      now = event.ms;
      congestion.current = event.local ?? "normal";
      congestion.candidateState = event.recovering ? "normal" : undefined;
      congestion.candidateSince = now;
      value.publisherSend.write.p95Ms = event.recovering
        ? 0
        : { normal: 0, guarded: 60, congested: 120, severe: 250 }[congestion.current];
      rateControl.estimate = {
        state: event.rate ?? "normal",
        targetBitrateBps: event.budget ?? scenario.nominal,
      };
      if (event.drop) value.publisherSend.drops.objects++;
      if (event.remote) controller.suggest(event.remote);
      if (event.keyframe_reason) controller.onKeyframeRequest(event.keyframe_reason);
      controller.updateCongestionState(event.video_write_ms);
      assert.equal(current().bitrateBps, event.expected, `at ${now}ms`);
    }
  });
}

test("remote-only pressure recovers with the live estimator and no transport stats", (t) => {
  setWindow(t);
  let now = 0;
  setGlobal(t, "performance", { now: () => now });
  const value = state();
  value.session.clientState = "publishing";
  const profile = value.adaptation.profile;
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
    currentVideoProfile: () => videoProfileById(profile.current),
    hasVideoEncoder: () => true,
    configureVideoEncoder: () => true,
    resetReliableTrackWriter: noop,
    scheduleMetricsRender: noop,
    log: noop,
  });
  controller.observeTransportStats();
  assert.equal(controller.suggest("congested"), true);
  for (now = 1000; now <= 20000; now += 1000) {
    controller.observeTransportStats();
    assert.equal(
      profile.current,
      now < 15000 ? "p720_floor" : now < 20000 ? "p720_low" : "p720_mid",
    );
  }
});

test("an outstanding video write triggers emergency downshift before completion", (t) => {
  setWindow(t);
  let now = 0;
  setGlobal(t, "performance", { now: () => now });
  const value = state();
  value.session.clientState = "publishing";
  const changes = [];
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
    currentVideoProfile: () => videoProfileById(value.adaptation.profile.current),
    hasVideoEncoder: () => true,
    configureVideoEncoder: (profile) => {
      changes.push(profile.id);
      return true;
    },
    resetReliableTrackWriter: noop,
    scheduleMetricsRender: noop,
    log: noop,
  });
  // A slow audio sample must not count as the first of two slow video writes.
  controller.recordWriteSample(65, "audio");
  controller.recordWriteSample(65, "video");
  assert.deepEqual(changes, []);
  value.publisherSend.write.videoStartedAt = 0;
  value.publisherSend.pending.objects = 3;
  now = 120;
  controller.updateCongestionState();
  assert.deepEqual(changes, []);
  value.publisherSend.pending.objects = 4;
  controller.updateCongestionState();
  now = 250;
  controller.updateCongestionState();
  assert.deepEqual(changes, ["p180_emergency"]);
  assert.equal(value.adaptation.video.forceNextKeyframe, true);
});

test("a video-only write rejected by the SDK at its timeout still triggers a downshift", async (t) => {
  setWindow(t);
  let now = 0;
  setGlobal(t, "performance", { now: () => now });
  const value = state();
  value.session.clientState = "publishing";
  const controller = new PublisherSendController({
    state: () => value,
    congestionPolicy: () => DEFAULT_CONGESTION_POLICY,
    currentVideoProfile: () => videoProfileById(value.adaptation.profile.current),
    hasVideoEncoder: () => true,
    configureVideoEncoder: () => true,
    hasMediaConnection: () => true,
    sendMediaObject: async () => {
      now = DEFAULT_CONGESTION_POLICY.severe_write_p95_ms;
      throw new Error("media writer stalled");
    },
    resetReliableTrackWriter: noop,
    scheduleMetricsRender: noop,
    log: noop,
  });
  await controller.sendObject(header("video_keyframe"), new Uint8Array([1]), "video_keyframe");
  await controller.waitForIdle();
  assert.equal(value.adaptation.profile.current, "p180_emergency");
  assert.equal(value.publisherSend.write.videoStartedAt, undefined);
});
