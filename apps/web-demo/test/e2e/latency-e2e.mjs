import { exec as execCallback } from "node:child_process";
import fs from "node:fs/promises";
import path from "node:path";
import process from "node:process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { analyzeRecovery, summarizeSamples, summarizePlayback, validatePlaybackRecovery, validateHealthyViewer, validateUplinkPlayback } from "../support/latency-metrics.mjs";

const exec = promisify(execCallback);
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../../..");
let chromium;
try {
  ({ chromium } = await import("playwright"));
} catch {
  throw new Error("Playwright 未安装：在 apps/web-demo 执行 npm install --no-save playwright");
}

const baseUrl = process.env.MOQCAST_WEB_URL ?? "http://127.0.0.1:5173";
const signalingBaseUrl = process.env.MOQCAST_E2E_SIGNALING_BASE_URL?.trim();
const signalingWsUrl = process.env.MOQCAST_E2E_SIGNALING_WS_URL?.trim();
const relayStatsUrl = process.env.MOQCAST_E2E_RELAY_STATS_URL?.trim();
const outputDir = path.resolve(
  process.env.MOQCAST_LATENCY_OUTPUT_DIR ?? "artifacts/test/latency-e2e",
);
const targetSamples = integerEnv("MOQCAST_LATENCY_SAMPLES", 1000);
const warmupSamples = integerEnv("MOQCAST_LATENCY_WARMUP_SAMPLES", 150);
const weakSamples = integerEnv("MOQCAST_LATENCY_WEAK_SAMPLES", targetSamples);
// A timed netem scenario sets this so the weak phase covers the whole
// schedule instead of stopping after a fixed number of painted frames.
const weakDurationMs = integerEnv("MOQCAST_LATENCY_WEAK_DURATION_MS", 0);
const weakScenario = process.env.MOQCAST_WEAK_SCENARIO_NAME?.trim() || null;
const weakTimelinePath = process.env.MOQCAST_WEAK_TIMELINE_PATH?.trim() || null;
const recoveryDurationMs = integerEnv("MOQCAST_LATENCY_RECOVERY_DURATION_MS", 0);
const recoverySamples = integerEnv("MOQCAST_LATENCY_RECOVERY_SAMPLES", targetSamples);
const timeoutMs = integerEnv("MOQCAST_LATENCY_TIMEOUT_MS", 180_000);
const latencyThresholdMs = integerEnv("MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS", 150);
const stableSamples = integerEnv("MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES", 30);
const weakApplyCommand = process.env.MOQCAST_WEAK_APPLY_COMMAND?.trim();
const weakClearCommand = process.env.MOQCAST_WEAK_CLEAR_COMMAND?.trim();
const healthyViewerEnabled = process.env.MOQCAST_E2E_HEALTHY_VIEWER === "1";
const videoMode = process.env.MOQCAST_VIDEO_DELTA_MODE === "datagram_first"
  ? "datagram_first"
  : "stream_first";
const rateControlMode = ["off", "shadow", "enforced"].includes(process.env.MOQCAST_RATE_CONTROL_MODE)
  ? process.env.MOQCAST_RATE_CONTROL_MODE
  : "shadow";
const publisherId = process.env.MOQCAST_E2E_PUBLISHER_ID ?? "latency-publisher";
const roomId = process.env.MOQCAST_E2E_ROOM_ID ?? `latency-${Date.now()}`;
const endpointConfig = {
  ...(signalingBaseUrl ? { signalingBaseUrl } : {}),
  ...(signalingWsUrl ? { signalingWsUrl } : {}),
  ...(relayStatsUrl !== undefined ? { relayStatsUrl } : {}),
};

await fs.mkdir(outputDir, { recursive: true });
const realCamera = process.env.MOQCAST_E2E_REAL_CAMERA === "1";
if (realCamera && process.env.MOQCAST_E2E_VIDEO_FILE) {
  throw new Error("真实摄像头模式不能同时使用虚拟视频文件");
}
const browserOptions = {
  executablePath: process.env.MOQCAST_CHROMIUM_EXECUTABLE_PATH || undefined,
  headless: process.env.MOQCAST_E2E_HEADLESS !== "0",
  args: [
    ...(!realCamera ? ["--use-fake-device-for-media-stream"] : []),
    "--use-fake-ui-for-media-stream",
    "--autoplay-policy=no-user-gesture-required",
    ...(process.env.MOQCAST_E2E_VIDEO_FILE ? [`--use-file-for-fake-video-capture=${process.env.MOQCAST_E2E_VIDEO_FILE}`] : []),
  ],
};
const browser = await chromium.launch(browserOptions);
const publisherContext = await browser.newContext({ permissions: ["camera", "microphone"] });
const subscriberContext = await browser.newContext({ permissions: ["camera", "microphone"] });
const healthyContext = healthyViewerEnabled ? await browser.newContext() : undefined;
const publisher = await publisherContext.newPage();
if (realCamera) {
  await publisher.addInitScript(() => {
    const original = navigator.mediaDevices.getUserMedia.bind(navigator.mediaDevices);
    navigator.mediaDevices.getUserMedia = async (constraints) => {
      const stream = await original(constraints);
      window.MOQCAST_CAPTURE_TEST = stream.getTracks().map((track) => ({
        kind: track.kind, label: track.label, settings: track.getSettings(),
      }));
      return stream;
    };
  });
}
const subscriber = await subscriberContext.newPage();
const healthyViewer = healthyContext ? await healthyContext.newPage() : undefined;
const viewers = [subscriber, ...(healthyViewer ? [healthyViewer] : [])];
const allSamples = [];
const healthySamples = [];
const playbackSamples = [];
const publisherSamples = [];
const healthyPlaybackSamples = [];
const phaseBounds = {};
let currentPhase = "warmup";
let weakApplied = false;
let initialAudioFrames = 0;
const pageDiagnostics = {
  publisher_console: [],
  publisher_errors: [],
  subscriber_console: [],
  subscriber_errors: [],
};
publisher.on("console", (message) => pageDiagnostics.publisher_console.push(`${message.type()}: ${message.text()}`));
publisher.on("pageerror", (error) => pageDiagnostics.publisher_errors.push(String(error)));
subscriber.on("console", (message) => pageDiagnostics.subscriber_console.push(`${message.type()}: ${message.text()}`));
subscriber.on("pageerror", (error) => pageDiagnostics.subscriber_errors.push(String(error)));

try {
  if (process.env.MOQCAST_E2E_SLOW_RELAY_ADDRESS) {
    // Only this viewer uses the alternate loopback destination. The relay's
    // UDP reply source lets netem isolate both audio and video without relying
    // on Chromium's sandboxed process/socket ownership or connection order.
    await subscriber.route("**/v1/session", async (route) => {
      const response = await route.fetch();
      const session = await response.json();
      const endpoint = new URL(session.endpoint);
      endpoint.hostname = process.env.MOQCAST_E2E_SLOW_RELAY_ADDRESS;
      session.endpoint = endpoint.href;
      await route.fulfill({ response, json: session });
    });
  }
  await configurePage(publisher, {
    ...endpointConfig,
    tenantId: "e2e",
    roomId,
    userId: publisherId,
    targetPublisherId: publisherId,
    publishSource: "camera",
    videoDeltaTransportMode: videoMode,
    rateControlMode,
  });
  await publisher.evaluate(() => window.MOQCAST_TEST.publish());
  await publisher.waitForFunction(
    () => {
      const snapshot = window.MOQCAST_TEST.snapshot();
      return snapshot.client_state === "publishing" && snapshot.sent_objects > 0;
    },
    undefined,
    { timeout: timeoutMs },
  );

  await configurePage(subscriber, {
    ...endpointConfig,
    tenantId: "e2e",
    roomId,
    userId: "latency-subscriber",
    targetPublisherId: publisherId,
    videoDeltaTransportMode: videoMode,
  });
  await subscriber.evaluate(() => window.MOQCAST_TEST.subscribe());
  try {
    await subscriber.waitForFunction(
      () => window.MOQCAST_TEST.snapshot().painted_frames > 0,
      undefined,
      { timeout: timeoutMs },
    );
  } catch (error) {
    const diagnostics = {
      publisher: await publisher.evaluate(() => window.MOQCAST_TEST.snapshot()),
      subscriber: await subscriber.evaluate(() => window.MOQCAST_TEST.snapshot()),
      page_diagnostics: pageDiagnostics,
    };
    await writeJson("首帧超时-diagnostics.json", diagnostics);
    const subscriberState = diagnostics.subscriber;
    throw new Error(
      `Subscriber 首帧超时：state=${subscriberState.client_state}, ` +
      `received=${subscriberState.received_objects}, decoded=${subscriberState.decoded_frames}, ` +
      `errors=${subscriberState.decode_errors}, waiting=${subscriberState.waiting_for_keyframe}; ` +
      `详细信息见 首帧超时-diagnostics.json；原始错误：${String(error)}`,
    );
  }

  if (process.env.MOQCAST_E2E_REQUIRE_AUDIO === "1") {
    await subscriber.waitForFunction(() => {
      const snapshot = window.MOQCAST_TEST.snapshot();
      return snapshot.paired_audio_track && snapshot.audio_rendered_frames > 0 && snapshot.audio_decode_errors === 0;
    }, undefined, { timeout: timeoutMs });
    initialAudioFrames = await subscriber.evaluate(() => window.MOQCAST_TEST.snapshot().audio_rendered_frames);
  }
  if (healthyViewer) {
    await configurePage(healthyViewer, { ...endpointConfig, tenantId: "e2e", roomId,
      userId: "latency-healthy-viewer", targetPublisherId: publisherId, videoDeltaTransportMode: videoMode });
    await healthyViewer.evaluate(() => window.MOQCAST_TEST.subscribe());
    await healthyViewer.waitForFunction(() => {
      const s = window.MOQCAST_TEST.snapshot();
      return s.painted_frames > 0 && s.paired_audio_track && s.audio_rendered_frames > 0;
    }, undefined, { timeout: timeoutMs });
  }
  await collectPhase("warmup", warmupSamples, false);
  await subscriber.evaluate(() => window.MOQCAST_TEST.clearPaintSamples());
  const healthy = await collectPhase("healthy", targetSamples, true);

  let weak = [];
  let recovery = [];
  let recoveredAtEpochMs;
  if (weakApplyCommand || weakClearCommand) {
    if (!weakApplyCommand || !weakClearCommand) {
      throw new Error("弱网测试必须同时设置 MOQCAST_WEAK_APPLY_COMMAND 和 MOQCAST_WEAK_CLEAR_COMMAND");
    }
    weakApplied = true;
    await runHook("apply weak network", weakApplyCommand);
    weak = weakDurationMs > 0
      ? await collectPhaseFor("weak", weakDurationMs)
      : await collectPhase("weak", weakSamples, true);
    await runHook("clear weak network", weakClearCommand);
    weakApplied = false;
    recoveredAtEpochMs = Date.now();
    initialAudioFrames = await subscriber.evaluate(() => window.MOQCAST_TEST.snapshot().audio_rendered_frames);
    recovery = recoveryDurationMs > 0
      ? await collectPhaseFor("recovery", recoveryDurationMs)
      : await collectPhase("recovery", recoverySamples, true);
  }

  const publisherSnapshot = await publisher.evaluate(() => window.MOQCAST_TEST.snapshot());
  const subscriberSnapshot = await subscriber.evaluate(() => window.MOQCAST_TEST.snapshot());
  const snapshotErrors = [];
  if (process.env.MOQCAST_E2E_REQUIRE_AUDIO === "1" &&
      (subscriberSnapshot.audio_rendered_frames <= initialAudioFrames || subscriberSnapshot.audio_decode_errors !== 0 || !subscriberSnapshot.paired_audio_track)) {
    snapshotErrors.push("配对音频未持续播放或出现解码错误");
  }
  if (subscriberSnapshot.client_state !== "subscribing") snapshotErrors.push(`观看状态异常：${subscriberSnapshot.client_state}`);
  const report = {
    version: 3,
    protocol: "opaque",
    generated_at: new Date().toISOString(),
    config: {
      web_url: baseUrl,
      signaling_base_url: signalingBaseUrl ?? null,
      signaling_ws_url: signalingWsUrl ?? null,
      relay_stats_url: relayStatsUrl ?? null,
      room_id: roomId,
      publisher_id: publisherId,
      video_delta_mode: videoMode,
      rate_control_mode: rateControlMode,
      target_samples: targetSamples,
      warmup_samples: warmupSamples,
      weak_samples: weakDurationMs > 0 ? null : weakSamples,
      weak_duration_ms: weakDurationMs > 0 ? weakDurationMs : null,
      weak_scenario: weakScenario,
      weak_timeline_path: weakTimelinePath,
      recovery_samples: recoveryDurationMs > 0 ? null : recoverySamples,
      recovery_duration_ms: recoveryDurationMs || null,
      weak_network_enabled: Boolean(weakApplyCommand),
      healthy_viewer_enabled: healthyViewerEnabled,
      check_uplink: process.env.MOQCAST_E2E_CHECK_UPLINK === "1",
      video_file: process.env.MOQCAST_E2E_VIDEO_FILE ?? null,
      real_camera: realCamera,
      capture_devices: realCamera ? await publisher.evaluate(() => window.MOQCAST_CAPTURE_TEST ?? null) : null,
    },
    phase_bounds: phaseBounds,
    phases: {
      healthy: summarizeSamples(healthy),
      ...(weak.length ? { weak: summarizeSamples(weak) } : {}),
      ...(recovery.length ? { recovery: summarizeSamples(recovery) } : {}),
    },
    recovery: recoveredAtEpochMs === undefined
      ? null
      : analyzeRecovery(recovery, recoveredAtEpochMs, {
        latencyThresholdMs,
        stableSamples,
        nominalProfile: healthy.at(-1)?.publisher_video_profile,
      }),
    final: { publisher: publisherSnapshot, subscriber: subscriberSnapshot },
    playback: Object.fromEntries(Object.entries(phaseBounds).filter(([name]) => name !== "warmup").map(([name, bounds]) =>
      [name, summarizePlayback(allSamples.filter((x) => x.phase === name),
        playbackSamples.filter((x) => x.phase === name), bounds.start_ms, bounds.end_ms)])),
    healthy_viewer: healthyViewer ? {
      phases: Object.fromEntries(Object.entries(phaseBounds).map(([name, bounds]) =>
        [name, { ...summarizeSamples(healthySamples.filter((x) => x.phase === name)),
          ...summarizePlayback(healthySamples.filter((x) => x.phase === name),
            healthyPlaybackSamples.filter((x) => x.phase === name), bounds.start_ms, bounds.end_ms) }])),
      final: await healthyViewer.evaluate(() => window.MOQCAST_TEST.snapshot()),
    } : undefined,
    validation_errors: recoveredAtEpochMs === undefined ? [] : validatePlaybackRecovery(recovery, recoveredAtEpochMs, {
      latencyThresholdMs,
      stableSamples,
      maxRecoveryMs: integerEnv("MOQCAST_LATENCY_MAX_RECOVERY_MS", 8000),
      requireAudio: process.env.MOQCAST_E2E_REQUIRE_AUDIO === "1",
    }),
  };
  report.validation_errors.push(...snapshotErrors);
  if (healthyViewer) report.validation_errors.push(...validateHealthyViewer(report.healthy_viewer.phases));
  if (report.config.check_uplink) report.validation_errors.push(...validateUplinkPlayback(report.phases.weak, report.playback.weak));
  await writeJson("summary.json", report);
  await fs.writeFile(path.join(outputDir, "publisher-samples.jsonl"), publisherSamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
  await fs.writeFile(path.join(outputDir, "playback-samples.jsonl"), playbackSamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
  if (healthyViewer) {
    await fs.writeFile(path.join(outputDir, "healthy-paint-samples.jsonl"), healthySamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
    await fs.writeFile(path.join(outputDir, "healthy-playback-samples.jsonl"), healthyPlaybackSamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
  }
  await fs.writeFile(path.join(outputDir, "summary.md"), markdownReport(report));
  await fs.writeFile(
    path.join(outputDir, "paint-samples.jsonl"),
    `${allSamples.map((sample) => JSON.stringify(sample)).join("\n")}\n`,
  );
  await subscriber.screenshot({ path: path.join(outputDir, "subscriber.png"), fullPage: true });
  if (report.validation_errors.length) {
    throw new Error(report.validation_errors.join("; "));
  }
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
} catch (error) {
  await fs.writeFile(path.join(outputDir, "publisher-samples.partial.jsonl"), publisherSamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
  await fs.writeFile(path.join(outputDir, "playback-samples.partial.jsonl"), playbackSamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
  if (healthyViewer) {
    await fs.writeFile(path.join(outputDir, "healthy-paint-samples.partial.jsonl"), healthySamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
    await fs.writeFile(path.join(outputDir, "healthy-playback-samples.partial.jsonl"), healthyPlaybackSamples.map((x) => JSON.stringify(x)).join("\n") + "\n");
  }
  if (allSamples.length > 0) {
    await fs.writeFile(
      path.join(outputDir, "paint-samples.partial.jsonl"),
      `${allSamples.map((sample) => JSON.stringify(sample)).join("\n")}\n`,
    );
  }
  await writeJson("failure.json", {
    failed_at: new Date().toISOString(),
    error: error instanceof Error ? error.stack ?? error.message : String(error),
    collected_samples: allSamples.length,
    page_diagnostics: pageDiagnostics,
    test_snapshots: {
      publisher: await safeTestSnapshot(publisher),
      subscriber: await safeTestSnapshot(subscriber),
    },
    pages: {
      publisher: await inspectPage(publisher),
      subscriber: await inspectPage(subscriber),
    },
  });
  throw error;
} finally {
  if (weakApplied && weakClearCommand) {
    await runHook("clear weak network after failure", weakClearCommand).catch(() => undefined);
  }
  await Promise.allSettled([
    publisher.evaluate(() => window.MOQCAST_TEST.stop(true)),
    ...viewers.map((page) => page.evaluate(() => window.MOQCAST_TEST.stop(true))),
  ]);
  await publisherContext.close();
  await subscriberContext.close();
  await healthyContext?.close();
  await browser.close();
}

async function configurePage(page, config) {
  const pageLoadAttempts = 3;
  let lastError;
  for (let attempt = 1; attempt <= pageLoadAttempts; attempt += 1) {
    await navigateToTestPage(page);
    try {
      // The module normally registers this immediately. Keep the final
      // attempt longer for a genuinely slow public deployment, while letting
      // an initial namespace network-change retry quickly.
      await page.waitForFunction(
        () => typeof window.MOQCAST_TEST?.setConfig === "function",
        undefined,
        { timeout: attempt === pageLoadAttempts ? 15_000 : 3_000 },
      );
      await page.evaluate((patch) => window.MOQCAST_TEST.setConfig(patch), config);
      return;
    } catch (error) {
      lastError = error;
      if (attempt < pageLoadAttempts) {
        await new Promise((resolve) => setTimeout(resolve, attempt * 1_000));
      }
    }
  }
  throw new Error(
    "页面测试接口 MOQCAST_TEST.setConfig 未就绪；" +
    `页面诊断将写入 failure.json；原始错误：${String(lastError)}`,
  );
}

async function navigateToTestPage(page) {
  const navigationAttempts = 3;
  let lastError;
  for (let attempt = 1; attempt <= navigationAttempts; attempt += 1) {
    try {
      // `networkidle` is unnecessary for the test hook and can turn Chromium's
      // initial network-namespace change notification into a failed navigation.
      await page.goto(baseUrl, { waitUntil: "domcontentloaded" });
      return;
    } catch (error) {
      lastError = error;
      const networkChanged = String(error).includes("ERR_NETWORK_CHANGED");
      if (!networkChanged || attempt === navigationAttempts) break;
      await new Promise((resolve) => setTimeout(resolve, attempt * 1_000));
    }
  }
  throw lastError;
}

async function inspectPage(page) {
  try {
    return await page.evaluate(() => ({
      url: window.location.href,
      title: document.title,
      ready_state: document.readyState,
      test_hook_type: typeof window.MOQCAST_TEST,
      test_hook_keys: window.MOQCAST_TEST ? Object.keys(window.MOQCAST_TEST) : [],
      scripts: [...document.scripts].map((script) => ({
        src: script.src || null,
        type: script.type || "classic",
      })),
      resources: performance.getEntriesByType("resource").slice(-50).map((entry) => ({
        name: entry.name,
        initiator_type: entry.initiatorType,
        duration_ms: Math.round(entry.duration),
        transfer_size: entry.transferSize,
      })),
    }));
  } catch (error) {
    return {
      inspection_error: error instanceof Error ? error.message : String(error),
    };
  }
}

async function safeTestSnapshot(page) {
  try {
    return await page.evaluate(() => window.MOQCAST_TEST?.snapshot?.() ?? null);
  } catch (error) {
    return {
      inspection_error: error instanceof Error ? error.message : String(error),
    };
  }
}

async function collectPhase(phase, count, keep) {
  await beginPhase(phase);
  const samples = [];
  const deadline = Date.now() + timeoutMs;
  while (samples.length < count) {
    if (Date.now() >= deadline) {
      const diagnosticsName = `${phase}-timeout-diagnostics.json`;
      await writeJson(diagnosticsName, {
        phase,
        target_samples: count,
        collected_samples: samples.length,
        publisher: await safeTestSnapshot(publisher),
        subscriber: await safeTestSnapshot(subscriber),
        page_diagnostics: pageDiagnostics,
        samples,
      });
      throw new Error(
        `阶段 ${phase} 超时：仅采集 ${samples.length}/${count} 个 paint 样本；` +
        `详细信息见 ${diagnosticsName}`,
      );
    }
    samples.push(...await drainSamples());
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const selected = samples.slice(0, count);
  if (keep) allSamples.push(...selected);
  phaseBounds[phase].end_ms = Date.now();
  return selected;
}

// Collects every paint sample for a fixed wall-clock duration. Unlike
// collectPhase, an outage that stops painting is part of the result rather
// than a timeout.
async function collectPhaseFor(phase, durationMs) {
  await beginPhase(phase);
  const samples = [];
  const deadline = Date.now() + durationMs;
  while (Date.now() < deadline) {
    samples.push(...await drainSamples());
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  samples.push(...await drainSamples());
  allSamples.push(...samples);
  phaseBounds[phase].end_ms = Date.now();
  return samples;
}

async function beginPhase(phase) {
  currentPhase = phase;
  await Promise.all(viewers.map((page) => page.evaluate((value) => {
    window.MOQCAST_TEST.setPhase(value);
    window.MOQCAST_TEST.clearPaintSamples();
  }, phase)));
  phaseBounds[phase] = { start_ms: Date.now() };
}

async function drainSamples() {
  const [{ batch, snapshot }, publisherSnapshot, healthy] = await Promise.all([
    subscriber.evaluate(() => ({
      batch: window.MOQCAST_TEST.drainPaintSamples(),
      snapshot: window.MOQCAST_TEST.snapshot(),
    })),
    publisher.evaluate(() => window.MOQCAST_TEST.snapshot()),
    healthyViewer?.evaluate(() => ({ batch: window.MOQCAST_TEST.drainPaintSamples(), snapshot: window.MOQCAST_TEST.snapshot() })),
  ]);
  const heartbeat = (s) => ({ phase: currentPhase, at_epoch_ms: Date.now(),
    audio_rendered_frames: s.audio_rendered_frames, audio_playout_latency_ms: s.audio_playout_latency_ms,
    painted_frames: s.painted_frames, paired_audio_track: s.paired_audio_track,
    audio_decode_errors: s.audio_decode_errors, client_state: s.client_state });
  playbackSamples.push(heartbeat(snapshot));
  const { logs, ...publisherMetrics } = publisherSnapshot;
  publisherSamples.push({ phase: currentPhase, at_epoch_ms: Date.now(), ...publisherMetrics });
  if (healthy) {
    healthyPlaybackSamples.push(heartbeat(healthy.snapshot));
    healthySamples.push(...healthy.batch.map((sample) => ({ ...sample, audio_playout_latency_ms: healthy.snapshot.audio_playout_latency_ms })));
  }
  return batch.map((sample) => ({
    ...sample,
    audio_playout_latency_ms: snapshot.audio_playout_latency_ms,
    publisher_pending_objects: publisherSnapshot.pending_objects,
    publisher_congestion_state: publisherSnapshot.congestion_state,
    publisher_video_profile: publisherSnapshot.video_profile,
    publisher_rate_control_mode: publisherSnapshot.rate_control_mode,
    publisher_rate_control_target_bps: publisherSnapshot.rate_control_target_bps,
    publisher_rate_control_capacity_bps: publisherSnapshot.rate_control_capacity_bps,
    publisher_rate_control_state: publisherSnapshot.rate_control_state,
    publisher_rate_control_confidence: publisherSnapshot.rate_control_confidence,
    publisher_rate_control_source: publisherSnapshot.rate_control_source,
    publisher_transport_stats_support: publisherSnapshot.transport_stats_support,
    publisher_acknowledged_goodput_kbps: publisherSnapshot.acknowledged_goodput_kbps,
    publisher_quic_queue_delay_ms: publisherSnapshot.quic_queue_delay_ms,
    publisher_quic_loss_per_mille: publisherSnapshot.quic_loss_per_mille,
    publisher_dropped_objects: publisherSnapshot.dropped_objects,
    publisher_dropped_video_delta_objects: publisherSnapshot.dropped_video_delta_objects,
  }));
}

async function runHook(label, command) {
  const { stdout, stderr } = await exec(command, { cwd: repoRoot, timeout: timeoutMs });
  await fs.writeFile(path.join(outputDir, `${label.replaceAll(" ", "-")}.log`), `${stdout}${stderr}`);
}

async function writeJson(name, value) {
  await fs.writeFile(path.join(outputDir, name), JSON.stringify(value, null, 2));
}

function integerEnv(name, fallback) {
  const parsed = Number.parseInt(process.env[name] ?? "", 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function markdownReport(report) {
  const lines = [
    "# MoqCast 延迟测试报告",
    "",
    `- 生成时间：${report.generated_at}`,
    `- 模式：${report.config.video_delta_mode}`,
    `- 速率控制：${report.config.rate_control_mode}`,
    `- 弱网场景：${report.config.weak_scenario ?? "无"}`,
    `- Web：${report.config.web_url}`,
    "",
    "| 阶段 | 样本 | P50 | P95 | P99 | >300ms | >500ms | Gap P95 | Gap P99 |",
    "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
  ];
  for (const [phase, summary] of Object.entries(report.phases)) {
    const latency = summary.paint_latency;
    const gap = summary.paint_gap;
    lines.push(
      `| ${phase} | ${latency.count} | ${ms(latency.p50_ms)} | ${ms(latency.p95_ms)} | ${ms(latency.p99_ms)} | ${percent(latency.over_300_ms_ratio)} (${latency.over_300_ms_count}) | ${percent(latency.over_500_ms_ratio)} (${latency.over_500_ms_count}) | ${ms(gap.p95_ms)} | ${ms(gap.p99_ms)} |`,
    );
  }
  lines.push(
    "",
    "## QUIC 媒体速率控制",
    "",
    "| 阶段 | 建议码率 P50/P95/P99 | 估算容量 P50/P95/P99 | ACK Goodput P50/P95/P99 | Queue Delay P50/P95/P99 | Loss P50/P95/P99 | 状态 | 信号来源 |",
    "|---|---:|---:|---:|---:|---:|---|---|",
  );
  for (const [phase, summary] of Object.entries(report.phases)) {
    lines.push(
      `| ${phase} | ${numericTriplet(summary.rate_control_target_bps, "bps")} | ${numericTriplet(summary.rate_control_capacity_bps, "bps")} | ${numericTriplet(summary.acknowledged_goodput_kbps, "kbps")} | ${numericTriplet(summary.quic_queue_delay_ms, "ms")} | ${numericTriplet(summary.quic_loss_per_mille, "‰")} | ${JSON.stringify(summary.rate_control_states)} | ${JSON.stringify(summary.rate_control_sources)} |`,
    );
  }
  lines.push(
    "",
    "## 延迟分段诊断",
    "",
    "| 阶段 | Capture→Encode | Encode→Send | Publisher→Relay | Relay Queue | Relay→Receive | Send→Receive | Receive→Decode | Decode→Paint | Decoder Queue |",
    "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
  );
  for (const [phase, summary] of Object.entries(report.phases)) {
    lines.push(
      `| ${phase} | ${triplet(summary.capture_to_encode)} | ${triplet(summary.encode_to_send)} | ${triplet(summary.publisher_to_relay)} | ${triplet(summary.relay_queue)} | ${triplet(summary.relay_to_receive)} | ${triplet(summary.send_to_receive)} | ${triplet(summary.receive_to_decode)} | ${triplet(summary.decode_to_paint)} | ${triplet(summary.decoder_queue_size, "")} |`,
    );
  }
  lines.push("", "## 恢复事件诊断", "");
  for (const [phase, summary] of Object.entries(report.phases)) {
    lines.push(
      `- ${phase}：decoder queue drops=${summary.decoder_queue_drops}，keyframe requests=${summary.keyframe_requests_sent}，waiting samples=${summary.waiting_for_keyframe_samples}`,
    );
  }
  if (report.recovery) {
    lines.push(
      "",
      "## 恢复时间",
      "",
      `- 第一帧：${ms(report.recovery.first_paint_ms)}`,
      `- 延迟稳定：${ms(report.recovery.latency_recovery_ms)}`,
      `- Publisher 队列清零：${ms(report.recovery.queue_recovery_ms)}`,
      `- 拥塞状态回 Normal：${ms(report.recovery.normal_state_recovery_ms)}`,
      `- Profile 恢复：${ms(report.recovery.nominal_profile_recovery_ms)}`,
    );
  }
  return `${lines.join("\n")}\n`;
}

function triplet(distribution, suffix = "ms", separator = "/") {
  if (!distribution || distribution.count === 0) return "--";
  const format = (value) => value === null || value === undefined ? "--" : `${Math.round(value)}${suffix}`;
  return [format(distribution.p50_ms), format(distribution.p95_ms), format(distribution.p99_ms)].join(separator);
}

function numericTriplet(distribution, suffix = "", separator = "/") {
  if (!distribution || distribution.count === 0) return "--";
  const format = (value) => value === null || value === undefined ? "--" : `${Math.round(value)}${suffix}`;
  return [format(distribution.p50), format(distribution.p95), format(distribution.p99)].join(separator);
}

function ms(value) {
  return value === null || value === undefined ? "--" : `${Math.round(value)}ms`;
}

function percent(value) {
  return `${(value * 100).toFixed(2)}%`;
}
