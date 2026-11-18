import test from "node:test";
import { WebMediaRateController, DEFAULT_WEB_MEDIA_RATE_POLICY } from "@moqcast/web-sdk";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";

const sharedRateFixtures = JSON.parse(
  readFileSync(
    path.join(process.env.MOQCAST_WORKSPACE_ROOT, "tests/fixtures/media-rate-controller.json"),
    "utf8",
  ),
);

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
    const estimates = fixture.observations.map((observation) =>
      controller.observe({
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
      }),
    );
    assert.equal(estimates.length, fixture.expected.length, fixture.name);
    for (const [estimate, expected] of estimates.map((value, index) => [
      value,
      fixture.expected[index],
    ])) {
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
