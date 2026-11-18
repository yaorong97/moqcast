import assert from "node:assert/strict";
import test from "node:test";
import {
  analyzeRecovery,
  summarizeSamples,
  summarizePlayback,
  validatePlaybackRecovery,
  validateHealthyViewer,
  validateUplinkPlayback,
} from "../support/latency-metrics.mjs";

test("uplink validation cannot pass recovery alone, frozen audio, or missing metrics", () => {
  const video = { paint_latency: { p95_ms: 200 } };
  const playback = {
    paint_fps: 12,
    painted_frames: 180,
    max_paint_gap_ms: 500,
    audio_progress_events: 100,
    max_audio_progress_gap_ms: 200,
    audio_playout_latency: { p95_ms: 250 },
    missing_audio_latency_samples: 0,
    audio_decode_errors: 0,
  };
  assert.deepEqual(validateUplinkPlayback(video, playback), []);
  assert.ok(
    validateUplinkPlayback(video, { ...playback, paint_fps: 0.7 }).some((x) =>
      x.includes("frame rate"),
    ),
  );
  assert.ok(
    validateUplinkPlayback(video, { ...playback, max_audio_progress_gap_ms: 8000 }).some((x) =>
      x.includes("audio stalled"),
    ),
  );
  assert.ok(
    validateUplinkPlayback(video, { ...playback, max_audio_progress_gap_ms: undefined }).some((x) =>
      x.includes("audio stalled"),
    ),
  );
  assert.ok(validateUplinkPlayback(undefined, undefined).length >= 4);
});

test("wall-clock playback metrics expose silence hidden by frame-only latency", () => {
  const paints = [{ painted_at_epoch_ms: 100, paint_latency_ms: 20 }];
  const beats = [100, 2000, 5900].map((at_epoch_ms) => ({
    at_epoch_ms,
    audio_rendered_frames: 480,
    audio_playout_latency_ms: 80,
    audio_decode_errors: 0,
  }));
  const result = summarizePlayback(paints, beats, 0, 6000);
  assert.equal(result.max_paint_gap_ms, 5900);
  assert.equal(result.max_audio_progress_gap_ms, 6000);
  assert.equal(result.audio_progress_events, 0);
  assert.equal(result.audio_playout_latency.count, 0);
  assert.equal(result.audio_playout_latency.p95_ms, null);
  assert.ok(result.paint_fps < 1);
  const phase = { ...summarizeSamples(paints), ...result };
  assert.ok(
    validateHealthyViewer({ healthy: phase, weak: phase, recovery: phase }).some((x) =>
      x.includes("audio stalled"),
    ),
  );
});

test("healthy-viewer validation detects shared frame-rate degradation despite fresh frames", () => {
  const paints = Array.from({ length: 100 }, (_, i) => ({
    painted_at_epoch_ms: i * 100,
    paint_latency_ms: 20,
  }));
  const beats = paints.map((p, i) => ({
    at_epoch_ms: p.painted_at_epoch_ms,
    audio_rendered_frames: i * 4800,
    audio_playout_latency_ms: 80,
    audio_decode_errors: 0,
  }));
  const phase = { ...summarizeSamples(paints), ...summarizePlayback(paints, beats, 0, 10000) };
  assert.deepEqual(validateHealthyViewer({ healthy: phase, weak: phase, recovery: phase }), []);
  assert.ok(
    validateHealthyViewer({
      healthy: phase,
      weak: { ...phase, paint_fps: 2 },
      recovery: phase,
    }).some((x) => x.includes("frame rate")),
  );
});

test("playback validation rejects delayed audio even when video recovers", () => {
  const samples = Array.from({ length: 60 }, (_, index) => ({
    painted_at_epoch_ms: 1000 + index * 100,
    paint_latency_ms: 80,
    audio_playout_latency_ms: 80,
  }));
  assert.deepEqual(validatePlaybackRecovery(samples, 1000, { requireAudio: true }), []);
  for (const sample of samples) sample.audio_playout_latency_ms = 1200;
  assert.match(
    validatePlaybackRecovery(samples, 1000, { requireAudio: true }).join(";"),
    /audio playout/,
  );
  assert.match(validatePlaybackRecovery([], 1000).join(";"), /did not recover/);
});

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
      publisher_rate_control_mode: "shadow",
      publisher_rate_control_target_bps: 700_000,
      publisher_rate_control_capacity_bps: 900_000,
      publisher_rate_control_state: "normal",
      publisher_rate_control_confidence: "high",
      publisher_rate_control_source: "quic_estimate",
      publisher_transport_stats_support: "available",
      publisher_acknowledged_goodput_kbps: 850,
      publisher_quic_queue_delay_ms: 20,
      publisher_quic_loss_per_mille: 2,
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
      publisher_rate_control_mode: "shadow",
      publisher_rate_control_target_bps: 500_000,
      publisher_rate_control_capacity_bps: 650_000,
      publisher_rate_control_state: "guarded",
      publisher_rate_control_confidence: "medium",
      publisher_rate_control_source: "acknowledged_goodput",
      publisher_transport_stats_support: "available",
      publisher_acknowledged_goodput_kbps: 600,
      publisher_quic_queue_delay_ms: 80,
      publisher_quic_loss_per_mille: 15,
      waiting_for_keyframe: false,
    },
  ];
  const summary = summarizeSamples(samples);
  assert.equal(summary.capture_to_encode.p95_ms, 10);
  assert.equal(summary.encode_to_send.p95_ms, 4);
  assert.equal(summary.send_to_receive.p95_ms, 98);
  assert.equal(summary.receive_to_decode.p95_ms, 6);
  assert.equal(summary.decode_to_paint.p95_ms, 3);
  assert.deepEqual(summary.rate_control_modes, { shadow: 2 });
  assert.deepEqual(summary.rate_control_states, { normal: 1, guarded: 1 });
  assert.deepEqual(summary.transport_stats_support, { available: 2 });
  assert.equal(summary.rate_control_target_bps.p50, 500_000);
  assert.equal(summary.rate_control_target_bps.p95, 700_000);
  assert.equal(summary.rate_control_capacity_bps.p95, 900_000);
  assert.equal(summary.acknowledged_goodput_kbps.p95, 850);
  assert.equal(summary.quic_queue_delay_ms.p95, 80);
  assert.equal(summary.quic_loss_per_mille.p95, 15);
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
