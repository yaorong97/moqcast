import assert from "node:assert/strict";
import test from "node:test";
import { analyzeRecovery, summarizeSamples } from "./latency-metrics.mjs";

test("summarizes paint latency percentiles and threshold ratios", () => {
  const samples = Array.from({ length: 1000 }, (_, index) => ({
    paint_latency_ms: index + 1,
    paint_gap_ms: 30,
    congestion_state: "normal",
    pending_objects: 0,
    video_profile: "p720_mid",
    waiting_for_keyframe: false,
  }));
  const summary = summarizeSamples(samples);
  assert.equal(summary.paint_latency.p50_ms, 500);
  assert.equal(summary.paint_latency.p95_ms, 950);
  assert.equal(summary.paint_latency.p99_ms, 990);
  assert.equal(summary.paint_latency.over_300_ms_count, 700);
  assert.equal(summary.paint_latency.over_300_ms_ratio, 0.7);
  assert.equal(summary.paint_latency.over_500_ms_count, 500);
  assert.equal(summary.paint_latency.over_500_ms_ratio, 0.5);
});

test("summarizes capture, send, receive, decode and paint stages", () => {
  const samples = [
    {
      paint_latency_ms: 70,
      capture_to_encode_ms: 8,
      encode_to_send_ms: 3,
      send_to_receive_ms: 55,
      receive_latency_ms: 63,
      receive_to_decode_ms: 5,
      decode_to_paint_ms: 2,
      paint_gap_ms: 50,
      pending_objects: 0,
      congestion_state: "normal",
      video_profile: "p720_low",
      waiting_for_keyframe: false,
    },
    {
      paint_latency_ms: 120,
      capture_to_encode_ms: 10,
      encode_to_send_ms: 4,
      send_to_receive_ms: 98,
      receive_latency_ms: 112,
      receive_to_decode_ms: 6,
      decode_to_paint_ms: 3,
      paint_gap_ms: 52,
      pending_objects: 1,
      congestion_state: "normal",
      video_profile: "p720_low",
      waiting_for_keyframe: false,
    },
  ];
  const summary = summarizeSamples(samples);
  assert.equal(summary.capture_to_encode.p95_ms, 10);
  assert.equal(summary.encode_to_send.p95_ms, 4);
  assert.equal(summary.send_to_receive.p95_ms, 98);
  assert.equal(summary.receive_to_decode.p95_ms, 6);
  assert.equal(summary.decode_to_paint.p95_ms, 3);
});

test("finds stable latency and queue recovery", () => {
  const recoveredAt = 10_000;
  const samples = Array.from({ length: 40 }, (_, index) => ({
    painted_at_epoch_ms: recoveredAt + index * 34,
    paint_latency_ms: index < 5 ? 400 : 100,
    pending_objects: index < 3 ? 2 : 0,
    congestion_state: index < 10 ? "guarded" : "normal",
    video_profile: index < 20 ? "p720_low" : "p720_mid",
    publisher_pending_objects: index < 3 ? 2 : 0,
    publisher_congestion_state: index < 10 ? "guarded" : "normal",
    publisher_video_profile: index < 20 ? "p720_low" : "p720_mid",
  }));
  const recovery = analyzeRecovery(samples, recoveredAt, {
    latencyThresholdMs: 150,
    stableSamples: 10,
    nominalProfile: "p720_mid",
  });
  assert.equal(recovery.latency_recovery_ms, 170);
  assert.equal(recovery.queue_recovery_ms, 102);
  assert.equal(recovery.normal_state_recovery_ms, 340);
  assert.equal(recovery.nominal_profile_recovery_ms, 680);
});
