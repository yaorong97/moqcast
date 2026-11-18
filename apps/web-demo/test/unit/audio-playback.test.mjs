import test from "node:test";
import { AudioReceiveBuffer } from "../../src/media/audio-receive-buffer.ts";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { runInNewContext } from "node:vm";
import { readFileSync } from "node:fs";
import path from "node:path";
import { createClientAppState } from "../../src/app/client-state.ts";
import { AudioPlayback } from "../../src/media/audio-playback.ts";

function state() {
  return createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
}

const media = (objectId, groupId = 0n) => ({
  groupId,
  objectId: BigInt(objectId),
  payload: new Uint8Array([objectId]),
  payloadLen: 1,
});
const location = (frame) => `${frame.groupId}:${frame.objectId}`;

function worklet() {
  let Processor;
  const stats = [];
  const scope = {
    sampleRate: 48000,
    currentFrame: 0,
    currentTime: 0,
    AudioWorkletProcessor: class {
      port = { postMessage: (data) => stats.push(data) };
    },
    registerProcessor: (_, value) => {
      Processor = value;
    },
  };
  runInNewContext(
    readFileSync(
      path.join(process.env.MOQCAST_TEST_WEB_ROOT, "public/audio-jitter-worklet.js"),
      "utf8",
    ),
    scope,
  );
  const processor = new Processor();
  return {
    processor,
    stats,
    scope,
    feed(timestampUs, frames = 960) {
      processor.port.onmessage({
        data: {
          type: "audio",
          timestampUs,
          sampleRate: 48000,
          channels: [new Float32Array(frames).fill(0.5).buffer],
        },
      });
    },
    tick() {
      const output = [[new Float32Array(128)]];
      processor.process([], output);
      scope.currentFrame += 128;
      scope.currentTime = scope.currentFrame / 48000;
      return output[0][0];
    },
  };
}

test("audio reorders, deduplicates, skips a lost packet on deadline and resets cleanly", async (t) => {
  const output = [];
  const buffer = new AudioReceiveBuffer((frame) => output.push(Number(frame.objectId)), 5);
  t.after(() => buffer.reset());
  buffer.push(media(0));
  buffer.push(media(2));
  buffer.push(media(1));
  buffer.push(media(1));
  assert.deepEqual(output, [0, 1, 2]);
  buffer.push(media(4));
  await delay(15);
  assert.deepEqual(output, [0, 1, 2, 4]);
  buffer.push(media(3));
  buffer.reset();
  buffer.push(media(0));
  assert.deepEqual(output, [0, 1, 2, 4, 0]);
});

test("audio follows Location order when Object IDs restart in a new Group", (t) => {
  const output = [];
  const buffer = new AudioReceiveBuffer((frame) => output.push(location(frame)), 5);
  t.after(() => buffer.reset());
  buffer.push(media(7, 1n));
  buffer.push(media(1, 2n));
  buffer.push(media(0, 2n));
  buffer.push(media(6, 1n));
  assert.deepEqual(output, ["1:7", "2:0", "2:1"]);
});

test("worklet starts buffered, re-buffers after starvation and fades the restart", () => {
  const w = worklet();
  w.feed(0);
  w.tick();
  assert.equal(w.processor.started, false);
  w.scope.currentTime = 0.02;
  w.scope.currentFrame = 960;
  w.feed(20000);
  const first = w.tick();
  assert.equal(w.processor.started, true);
  assert.ok(first[0] < 0.01);
  assert.ok(first[127] > first[0]);
  for (let i = 0; i < 20; i++) w.tick();
  assert.equal(w.processor.started, false);
  assert.equal(w.processor.rebuffers, 1);
  w.feed(40000);
  w.tick();
  assert.equal(w.processor.started, false);
});

test("worklet accounts for missing media time, rejects duplicates and bounds queue age", () => {
  const w = worklet();
  w.feed(0);
  w.feed(40000);
  assert.equal(w.processor.queuedFrames, 2880); // 20ms audio + 20ms gap + 20ms audio
  w.feed(40000);
  assert.equal(w.processor.queuedFrames, 2880);
  for (let timestamp = 60000; timestamp < 500000; timestamp += 20000) w.feed(timestamp);
  assert.ok(w.processor.queuedFrames <= 7680);
  assert.ok(w.processor.droppedFrames > 0);
  w.processor.port.onmessage({ data: { type: "reset" } });
  assert.equal(w.processor.queuedFrames, 0);
  assert.equal(w.processor.expectedTimestampUs, undefined);
});

test("fallback audio reset stops scheduled nodes even when devices remain open", () => {
  const value = state();
  let stopped = 0;
  const playback = new AudioPlayback({ state: () => value });
  playback.activeSources.add({
    stop() {
      stopped++;
    },
  });
  playback.context = { currentTime: 2 };
  playback.resetJitterBuffer();
  assert.equal(stopped, 1);
  assert.equal(playback.activeSources.size, 0);
  assert.equal(playback.playheadTime, 2.04);
});
