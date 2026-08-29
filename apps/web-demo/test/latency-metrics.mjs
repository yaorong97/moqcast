export function percentile(values, quantile) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  const index = Math.min(sorted.length - 1, Math.ceil(sorted.length * quantile) - 1);
  return sorted[Math.max(0, index)];
}

function ratio(count, total) {
  return total === 0 ? 0 : count / total;
}

function distribution(values) {
  const over300Count = values.filter((value) => value > 300).length;
  const over500Count = values.filter((value) => value > 500).length;
  return {
    count: values.length,
    p50_ms: percentile(values, 0.50),
    p95_ms: percentile(values, 0.95),
    p99_ms: percentile(values, 0.99),
    max_ms: values.length === 0 ? null : Math.max(...values),
    over_300_ms_count: over300Count,
    over_300_ms_ratio: ratio(over300Count, values.length),
    over_500_ms_count: over500Count,
    over_500_ms_ratio: ratio(over500Count, values.length),
  };
}

export function summarizeSamples(samples) {
  return {
    paint_latency: distribution(samples.map((sample) => sample.paint_latency_ms)),
    paint_gap: distribution(
      samples.flatMap((sample) => sample.paint_gap_ms === undefined ? [] : [sample.paint_gap_ms]),
    ),
    congestion_states: countBy(samples, congestionState),
    video_profiles: countBy(samples, videoProfile),
    max_pending_objects: samples.length === 0
      ? 0
      : Math.max(...samples.map(pendingObjects)),
    waiting_for_keyframe_samples: samples.filter((sample) => sample.waiting_for_keyframe).length,
  };
}

function countBy(values, keyForValue) {
  const counts = {};
  for (const value of values) {
    const key = keyForValue(value);
    counts[key] = (counts[key] ?? 0) + 1;
  }
  return counts;
}

export function analyzeRecovery(samples, recoveredAtEpochMs, options = {}) {
  const latencyThresholdMs = options.latencyThresholdMs ?? 150;
  const stableSamples = options.stableSamples ?? 30;
  const recoverySamples = samples.filter(
    (sample) => sample.painted_at_epoch_ms >= recoveredAtEpochMs,
  );
  const result = {
    latency_threshold_ms: latencyThresholdMs,
    stable_samples: stableSamples,
    first_paint_ms: null,
    latency_recovery_ms: null,
    queue_recovery_ms: null,
    normal_state_recovery_ms: null,
    nominal_profile_recovery_ms: null,
  };
  if (recoverySamples[0]) {
    result.first_paint_ms = recoverySamples[0].painted_at_epoch_ms - recoveredAtEpochMs;
  }
  const stableIndex = recoverySamples.findIndex((sample, index) => {
    const window = recoverySamples.slice(index, index + stableSamples);
    return window.length === stableSamples
      && window.every((item) => item.paint_latency_ms <= latencyThresholdMs);
  });
  if (stableIndex >= 0) {
    result.latency_recovery_ms =
      recoverySamples[stableIndex].painted_at_epoch_ms - recoveredAtEpochMs;
  }
  const queueSample = recoverySamples.find((sample) => pendingObjects(sample) === 0);
  if (queueSample) {
    result.queue_recovery_ms = queueSample.painted_at_epoch_ms - recoveredAtEpochMs;
  }
  const normalSample = recoverySamples.find((sample) => congestionState(sample) === "normal");
  if (normalSample) {
    result.normal_state_recovery_ms = normalSample.painted_at_epoch_ms - recoveredAtEpochMs;
  }
  const nominalProfile = options.nominalProfile;
  if (nominalProfile) {
    const profileSample = recoverySamples.find((sample) => videoProfile(sample) === nominalProfile);
    if (profileSample) {
      result.nominal_profile_recovery_ms = profileSample.painted_at_epoch_ms - recoveredAtEpochMs;
    }
  }
  return result;
}

function pendingObjects(sample) {
  return sample.publisher_pending_objects ?? sample.pending_objects ?? 0;
}

function congestionState(sample) {
  return sample.publisher_congestion_state ?? sample.congestion_state ?? "unknown";
}

function videoProfile(sample) {
  return sample.publisher_video_profile ?? sample.video_profile ?? "unknown";
}
