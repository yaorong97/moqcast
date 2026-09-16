import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";
import path from "node:path";
import { AudioReceiveBuffer } from "../src/audio-receive-buffer.ts";
import { AudioTimestampClock } from "../src/audio-timestamp-clock.ts";
import { MediaWatchdog } from "../src/media-watchdog.ts";
import { MediaTransportController } from "../src/media-transport-controller.ts";
import { PublisherSendController } from "../src/publisher-send-controller.ts";
import { createClientAppState } from "../src/client-state.ts";
import { AudioPlayback } from "../src/audio-playback.ts";
import { SessionSignalingController } from "../src/session-signaling-controller.ts";
import { BrowserPublisher, DEFAULT_CONGESTION_POLICY } from "../../../packages/web-sdk/src/client.ts";
import { readMoqtControlMessage } from "../../../packages/web-sdk/src/moqt.ts";

test("retiring a subscription releases its background reader without an unhandled rejection", async () => {
  let controller;
  const stream = new ReadableStream({ start(value) { controller = value; } });
  controller.enqueue(new Uint8Array([1, 0, 0]));
  assert.deepEqual(await readMoqtControlMessage(stream), new Uint8Array([1, 0, 0]));
  controller.error(new Error("The session is closed."));
  await delay(10);
  assert.equal(stream.locked, false);
});

function state() { return createClientAppState({ videoProfile: "p720_mid", videoDeltaTransportMode: "stream_first" }); }
const noop = () => {};
const namespace = { tenant_id: "test", room_id: "room", publisher_id: "publisher" };
const audioTrack = { namespace, track: "microphone/main/audio", kind: "audio", codec: "opus" };
const media = (sequence) => ({ sequence, payload: new Uint8Array([sequence]), payloadLen: 1 });
const header = (priority, sequence = 0n) => ({ priority, sequence, track: priority === "audio" ? "audio" : "video",
  payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk", groupId: 1n, objectId: sequence,
  captureTimestampUs: 1000n, encodeTimestampUs: 1000n, sendTimestampUs: 1000n });

function setWindow(t) {
  const previous = globalThis.window;
  globalThis.window = { location: { hostname: "localhost", protocol: "http:" }, setTimeout, clearTimeout };
  t.after(() => { if (previous === undefined) delete globalThis.window; else globalThis.window = previous; });
}

test("audio timestamps follow codec PTS when two input blocks form one output packet", () => {
  const clock = new AudioTimestampClock();
  clock.observeInput(10000, 1_000_000);
  clock.observeInput(20000, 1_011_000);
  clock.observeInput(30000, 1_022_000);
  assert.equal(clock.captureTimestamp(10000), 1_000_000);
  assert.equal(clock.captureTimestamp(30000), 1_020_000);
  assert.equal(clock.captureTimestamp(3500), 993_500); // codec pre-skip
});

test("audio reorders, deduplicates, skips a lost packet on deadline and resets cleanly", async (t) => {
  const output = [];
  const buffer = new AudioReceiveBuffer((frame) => output.push(frame.sequence), 5);
  t.after(() => buffer.reset());
  buffer.push(media(0)); buffer.push(media(2)); buffer.push(media(1)); buffer.push(media(1));
  assert.deepEqual(output, [0, 1, 2]);
  buffer.push(media(4));
  await delay(15);
  assert.deepEqual(output, [0, 1, 2, 4]);
  buffer.push(media(3));
  buffer.reset(); buffer.push(media(0));
  assert.deepEqual(output, [0, 1, 2, 4, 0]);
});

test("watchdog requests one keyframe, escalates without packets, and resets on progress", () => {
  const watchdog = new MediaWatchdog();
  watchdog.progress(100);
  assert.equal(watchdog.check(1599), undefined);
  assert.equal(watchdog.check(1600), "request_keyframe");
  assert.equal(watchdog.check(2000), undefined);
  assert.equal(watchdog.check(4100), "reconnect");
  watchdog.progress(4200);
  assert.equal(watchdog.check(5000), undefined);
});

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

function transport(t) {
  setWindow(t);
  const value = state();
  value.session.clientState = "subscribing";
  value.session.role = "subscriber";
  value.session.response = { namespace };
  const opened = [], delivered = [], requests = [];
  const browserSession = { async openIndependentSubscriber(options) {
    const subscriber = { options, closed: false, async subscribeTrack(track) { this.track = track; }, close() { this.closed = true; },
      connection: { transport: { closed: new Promise(() => {}) } } };
    opened.push(subscriber); return subscriber;
  } };
  const controller = new MediaTransportController({ state: () => value, browserSession: () => browserSession,
    writeTimeoutMs: () => 1000, resetAudioReception: noop, resetVideoReception: noop,
    decodeMediaObject: (frame) => delivered.push(frame), requestKeyframe: (reason) => requests.push(reason),
    render: noop, log: noop, scheduleMetricsRender: noop, markPublisherTracksReady: noop, subscriberReconnectDelayMs: 5 });
  t.after(() => controller.stopSubscriberTracks());
  return { value, controller, browserSession, opened, delivered, requests };
}

test("paired audio matches publisher namespace and can stop without stopping video", async (t) => {
  const { value, controller, opened, delivered } = transport(t);
  value.catalog.audioTracks = [{ ...audioTrack, namespace: { ...namespace, publisher_id: "other" } }];
  await controller.updateAudioSubscription(); assert.equal(opened.length, 0);
  value.catalog.audioTracks.push(audioTrack);
  await controller.updateAudioSubscription();
  assert.equal(opened[0].track, audioTrack.track);
  opened[0].options.onObject(media(0)); assert.equal(delivered.length, 1);
  value.catalog.audioTracks = [];
  await controller.updateAudioSubscription();
  assert.equal(opened[0].closed, true);
  assert.equal(value.session.clientState, "subscribing");
  opened[0].options.onObject(media(1)); assert.equal(delivered.length, 1);
});

test("stopping during audio connection setup discards the late connection", async (t) => {
  const { value, controller, browserSession } = transport(t);
  value.catalog.audioTracks = [audioTrack];
  let resolve;
  const connection = { closed: false, close() { this.closed = true; } };
  browserSession.openIndependentSubscriber = () => new Promise((accept) => { resolve = accept; });
  const pending = controller.updateAudioSubscription();
  controller.stopSubscriberTracks(); resolve(connection); await pending;
  assert.equal(connection.closed, true);
  assert.equal(value.catalog.pairedAudio, undefined);
});

test("catalog keeps audio separately and reacts to late audio publication/removal", () => {
  const value = state(); let changes = 0;
  const controller = new SessionSignalingController({ state: () => value, onAudioTracksChanged: () => changes++, render: noop,
    config: () => ({ targetPublisherId: "publisher" }) });
  controller.handleSignalingEvent({ type: "track.published", track: audioTrack });
  assert.equal(value.catalog.audioTracks.length, 1); assert.equal(value.catalog.videoTracks.length, 0);
  controller.handleSignalingEvent({ type: "track.unpublished", track: audioTrack });
  assert.equal(value.catalog.audioTracks.length, 0); assert.equal(changes, 2);
});

function worklet() {
  let Processor;
  const stats = [];
  const scope = { sampleRate: 48000, currentFrame: 0, currentTime: 0,
    AudioWorkletProcessor: class { port = { postMessage: (data) => stats.push(data) }; },
    registerProcessor: (_, value) => { Processor = value; } };
  runInNewContext(readFileSync(path.join(process.env.MOQCAST_TEST_WEB_ROOT, "public/audio-jitter-worklet.js"), "utf8"), scope);
  const processor = new Processor();
  return { processor, stats, scope,
    feed(timestampUs, frames = 960) { processor.port.onmessage({ data: { type: "audio", timestampUs, sampleRate: 48000, channels: [new Float32Array(frames).fill(0.5).buffer] } }); },
    tick() { const output = [[new Float32Array(128)]]; processor.process([], output); scope.currentFrame += 128; scope.currentTime = scope.currentFrame / 48000; return output[0][0]; } };
}

test("worklet starts buffered, re-buffers after starvation and fades the restart", () => {
  const w = worklet(); w.feed(0); w.tick(); assert.equal(w.processor.started, false);
  w.scope.currentTime = 0.02; w.scope.currentFrame = 960;
  w.feed(20000); const first = w.tick(); assert.equal(w.processor.started, true);
  assert.ok(first[0] < 0.01); assert.ok(first[127] > first[0]);
  for (let i = 0; i < 20; i++) w.tick();
  assert.equal(w.processor.started, false); assert.equal(w.processor.rebuffers, 1);
  w.feed(40000); w.tick(); assert.equal(w.processor.started, false);
});

test("worklet accounts for missing media time, rejects duplicates and bounds queue age", () => {
  const w = worklet(); w.feed(0); w.feed(40000);
  assert.equal(w.processor.queuedFrames, 2880); // 20ms audio + 20ms gap + 20ms audio
  w.feed(40000); assert.equal(w.processor.queuedFrames, 2880);
  for (let timestamp = 60000; timestamp < 500000; timestamp += 20000) w.feed(timestamp);
  assert.ok(w.processor.queuedFrames <= 7680);
  assert.ok(w.processor.droppedFrames > 0);
  w.processor.port.onmessage({ data: { type: "reset" } });
  assert.equal(w.processor.queuedFrames, 0); assert.equal(w.processor.expectedTimestampUs, undefined);
});

test("fallback audio reset stops scheduled nodes even when devices remain open", () => {
  const value = state(); let stopped = 0;
  const playback = new AudioPlayback({ state: () => value });
  playback.activeSources.add({ stop() { stopped++; } });
  playback.context = { currentTime: 2 };
  playback.resetJitterBuffer();
  assert.equal(stopped, 1); assert.equal(playback.activeSources.size, 0); assert.equal(playback.playheadTime, 2.04);
});

test("retiring a video connection cannot schedule a second reconnect", async (t) => {
  const { value, controller, browserSession } = transport(t);
  value.session.clientState = "connecting_media";
  value.session.response.endpoint = "https://relay.test/moq";
  const oldTransport = { close() { controller.handleTransportClosed(oldTransport, "retired"); } };
  controller.connection = oldTransport;
  controller.subscriber = { close: noop };
  const replacement = { closed: new Promise(() => {}), close: noop };
  browserSession.connectMedia = async () => ({ transport: replacement });
  browserSession.openSubscriber = async () => ({ subscribeTrack: async () => 0, fetchJoining: async () => {}, close: noop });
  await controller.connectSubscriberTransport();
  assert.equal(controller.connection, replacement);
  assert.equal(value.session.clientState, "connecting_media");
  assert.equal(controller.reconnectTimer, undefined);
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

test("capture worklet packetizes PCM on the sample clock, across render quanta", () => {
  let Processor;
  const packets = [];
  const scope = { sampleRate: 48000, currentFrame: 0,
    AudioWorkletProcessor: class { port = { postMessage: (packet) => packets.push(packet) }; },
    registerProcessor: (_, value) => { Processor = value; } };
  runInNewContext(readFileSync(path.join(process.env.MOQCAST_TEST_WEB_ROOT, "public/audio-capture-worklet.js"), "utf8"), scope);
  const processor = new Processor();
  for (let index = 0; index < 8; index++) {
    processor.process([[new Float32Array(128).fill(index)]]);
    scope.currentFrame += 128;
  }
  assert.equal(packets.length, 2);
  assert.equal(packets[0].frames, 480);
  assert.equal(packets[0].timestampUs, 0);
  assert.equal(packets[1].timestampUs, 10000);
  assert.equal(new Float32Array(packets[1].channels[0])[0], 3);
});
