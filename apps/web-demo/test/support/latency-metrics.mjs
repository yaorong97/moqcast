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
    p50_ms: percentile(values, 0.5),
    p95_ms: percentile(values, 0.95),
    p99_ms: percentile(values, 0.99),
    max_ms: values.length === 0 ? null : Math.max(...values),
    over_300_ms_count: over300Count,
    over_300_ms_ratio: ratio(over300Count, values.length),
    over_500_ms_count: over500Count,
    over_500_ms_ratio: ratio(over500Count, values.length),
  };
}

function numericDistribution(values) {
  return {
    count: values.length,
    p50: percentile(values, 0.5),
    p95: percentile(values, 0.95),
    p99: percentile(values, 0.99),
    max: values.length === 0 ? null : Math.max(...values),
  };
}

export function summarizeSamples(samples) {
  const optionalDistribution = (field) =>
    distribution(
      samples.flatMap((sample) => (Number.isFinite(sample[field]) ? [sample[field]] : [])),
    );
  const publisherValues = (field) =>
    samples.flatMap((sample) => {
      const value = sample[`publisher_${field}`] ?? sample[field];
      return Number.isFinite(value) ? [value] : [];
    });
  const publisherCategory = (sample, field) =>
    sample[`publisher_${field}`] ?? sample[field] ?? "unknown";
  return {
    paint_latency: distribution(samples.map((sample) => sample.paint_latency_ms)),
    audio_playout_latency: optionalDistribution("audio_playout_latency_ms"),
    capture_to_encode: optionalDistribution("capture_to_encode_ms"),
    encode_to_send: optionalDistribution("encode_to_send_ms"),
    publisher_to_relay: optionalDistribution("publisher_to_relay_ms"),
    relay_queue: optionalDistribution("relay_queue_ms"),
    relay_to_receive: optionalDistribution("relay_to_receive_ms"),
    send_to_receive: optionalDistribution("send_to_receive_ms"),
    receive_latency: optionalDistribution("receive_latency_ms"),
    receive_to_decode: optionalDistribution("receive_to_decode_ms"),
    decode_latency: optionalDistribution("decode_latency_ms"),
    decode_to_paint: optionalDistribution("decode_to_paint_ms"),
    paint_gap: distribution(
      samples.flatMap((sample) => (sample.paint_gap_ms === undefined ? [] : [sample.paint_gap_ms])),
    ),
    congestion_states: countBy(samples, congestionState),
    video_profiles: countBy(samples, videoProfile),
    rate_control_modes: countBy(samples, (sample) =>
      publisherCategory(sample, "rate_control_mode"),
    ),
    rate_control_states: countBy(samples, (sample) =>
      publisherCategory(sample, "rate_control_state"),
    ),
    rate_control_confidence: countBy(samples, (sample) =>
      publisherCategory(sample, "rate_control_confidence"),
    ),
    rate_control_sources: countBy(samples, (sample) =>
      publisherCategory(sample, "rate_control_source"),
    ),
    transport_stats_support: countBy(samples, (sample) =>
      publisherCategory(sample, "transport_stats_support"),
    ),
    rate_control_target_bps: numericDistribution(publisherValues("rate_control_target_bps")),
    rate_control_capacity_bps: numericDistribution(publisherValues("rate_control_capacity_bps")),
    acknowledged_goodput_kbps: numericDistribution(publisherValues("acknowledged_goodput_kbps")),
    quic_queue_delay_ms: numericDistribution(publisherValues("quic_queue_delay_ms")),
    quic_loss_per_mille: numericDistribution(publisherValues("quic_loss_per_mille")),
    max_pending_objects: samples.length === 0 ? 0 : Math.max(...samples.map(pendingObjects)),
    waiting_for_keyframe_samples: samples.filter((sample) => sample.waiting_for_keyframe).length,
    decoder_queue_size: distribution(
      samples.flatMap((sample) =>
        Number.isFinite(sample.decoder_queue_size_at_input)
          ? [sample.decoder_queue_size_at_input]
          : [],
      ),
    ),
    object_priorities: countBy(samples, (sample) => sample.object_priority ?? "unknown"),
    decoder_queue_drops:
      samples.filter((sample) => sample.decoder_queue_drop_count !== undefined).length > 0
        ? Math.max(...samples.map((sample) => sample.decoder_queue_drop_count ?? 0))
        : 0,
    keyframe_requests_sent: samples.some((sample) => sample.keyframe_requests_sent !== undefined)
      ? Math.max(...samples.map((sample) => sample.keyframe_requests_sent ?? 0))
      : 0,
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
    return (
      window.length === stableSamples &&
      window.every((item) => item.paint_latency_ms <= latencyThresholdMs)
    );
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

export function validatePlaybackRecovery(samples, recoveredAtEpochMs, options = {}) {
  const maxRecoveryMs = options.maxRecoveryMs ?? 8000;
  const maxLatencyMs = options.maxLatencyMs ?? 250;
  const graceMs = options.graceMs ?? 3000;
  const errors = [];
  const recovery = analyzeRecovery(samples, recoveredAtEpochMs, options);
  if (recovery.latency_recovery_ms === null || recovery.latency_recovery_ms > maxRecoveryMs) {
    errors.push(`paint latency did not recover within ${maxRecoveryMs} ms`);
  }
  const settled = samples.filter(
    (sample) => sample.painted_at_epoch_ms >= recoveredAtEpochMs + graceMs,
  );
  const video = settled.map((sample) => sample.paint_latency_ms);
  if (
    !video.length ||
    video.some((value) => !Number.isFinite(value)) ||
    percentile(video, 0.95) > maxLatencyMs
  ) {
    errors.push(`settled paint latency P95 exceeds ${maxLatencyMs} ms or has no complete samples`);
  }
  if (options.requireAudio) {
    const audio = settled.map((sample) => sample.audio_playout_latency_ms);
    if (
      !audio.length ||
      audio.some((value) => !Number.isFinite(value)) ||
      percentile(audio, 0.95) > maxLatencyMs
    ) {
      errors.push(
        `settled audio playout latency P95 exceeds ${maxLatencyMs} ms or has no complete samples`,
      );
    }
  }
  return errors;
}

function maximumGap(times, start, end) {
  const sorted = [
    start,
    ...times.filter((time) => time >= start && time <= end).sort((a, b) => a - b),
    end,
  ];
  return Math.max(...sorted.slice(1).map((time, index) => time - sorted[index]));
}

/** Wall-clock QoE includes intervals with no paint, unlike frame-only latency. */
export function summarizePlayback(paints, heartbeats, start, end) {
  const progress = heartbeats.filter(
    (sample, index) =>
      index > 0 && sample.audio_rendered_frames > heartbeats[index - 1].audio_rendered_frames,
  );
  // A stopped output retains its last latency estimate. Count latency only
  // while playback advances; report silence separately through progress gaps.
  const latencies = progress.map((sample) => sample.audio_playout_latency_ms);
  return {
    duration_ms: end - start,
    painted_frames: paints.length,
    paint_fps: (paints.length * 1000) / Math.max(1, end - start),
    max_paint_gap_ms: maximumGap(
      paints.map((sample) => sample.painted_at_epoch_ms),
      start,
      end,
    ),
    audio_progress_events: progress.length,
    max_audio_progress_gap_ms: maximumGap(
      progress.map((sample) => sample.at_epoch_ms),
      start,
      end,
    ),
    audio_playout_latency: distribution(
      latencies.filter((value) => Number.isFinite(value) && value >= 0),
    ),
    missing_audio_latency_samples: latencies.filter((value) => !Number.isFinite(value) || value < 0)
      .length,
    audio_decode_errors: Math.max(
      0,
      ...heartbeats.map((sample) => sample.audio_decode_errors ?? 0),
    ),
  };
}

export function validateHealthyViewer(phases, options = {}) {
  const errors = [];
  const maxLatencyMs = options.maxLatencyMs ?? 250;
  const maxGapMs = options.maxGapMs ?? 3000;
  for (const name of ["healthy", "weak", "recovery"]) {
    const phase = phases[name];
    if (!phase) {
      errors.push(`healthy viewer missing ${name} phase`);
      continue;
    }
    for (const field of ["paint_latency", "audio_playout_latency"]) {
      const value = phase[field]?.p95_ms;
      if (!Number.isFinite(value) || value > maxLatencyMs)
        errors.push(`healthy viewer ${name} ${field} P95 exceeds ${maxLatencyMs} ms or is missing`);
    }
    if (!phase.painted_frames || phase.max_paint_gap_ms > maxGapMs)
      errors.push(`healthy viewer ${name} video stalled`);
    if (!phase.audio_progress_events || phase.max_audio_progress_gap_ms > maxGapMs)
      errors.push(`healthy viewer ${name} audio stalled`);
    if (phase.audio_decode_errors || phase.missing_audio_latency_samples)
      errors.push(`healthy viewer ${name} audio metrics incomplete or decoding failed`);
    if (name === "weak" && phase.paint_fps < (phases.healthy?.paint_fps ?? Infinity) * 0.7)
      errors.push("healthy viewer weak-phase frame rate fell below 70% of baseline");
  }
  return errors;
}

/** Limited-uplink usability is independent of the later recovery gate. */
export function validateUplinkPlayback(video, playback, options = {}) {
  const errors = [];
  if (!Number.isFinite(playback?.paint_fps) || playback.paint_fps < (options.minFps ?? 10))
    errors.push("uplink weak-phase video frame rate below target");
  if (
    !Number.isFinite(video?.paint_latency?.p95_ms) ||
    video.paint_latency.p95_ms > (options.maxVideoLatencyMs ?? 500)
  )
    errors.push("uplink weak-phase video latency missing or excessive");
  if (
    !playback?.painted_frames ||
    !Number.isFinite(playback.max_paint_gap_ms) ||
    playback.max_paint_gap_ms > (options.maxVideoGapMs ?? 1500)
  )
    errors.push("uplink weak-phase video stalled");
  if (
    !Number.isFinite(playback?.audio_playout_latency?.p95_ms) ||
    playback.audio_playout_latency.p95_ms > (options.maxAudioLatencyMs ?? 300)
  )
    errors.push("uplink weak-phase audio latency missing or excessive");
  if (
    !playback?.audio_progress_events ||
    !Number.isFinite(playback.max_audio_progress_gap_ms) ||
    playback.max_audio_progress_gap_ms > (options.maxAudioGapMs ?? 500)
  )
    errors.push("uplink weak-phase audio stalled");
  if (playback?.audio_decode_errors || playback?.missing_audio_latency_samples)
    errors.push("uplink weak-phase audio decoding or metrics failed");
  return errors;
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
