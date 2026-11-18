import test from "node:test";
import { AudioTimestampClock } from "../../src/media/audio-timestamp-clock.ts";
import assert from "node:assert/strict";
import { runInNewContext } from "node:vm";
import { readFileSync } from "node:fs";
import path from "node:path";

test("audio timestamps follow codec PTS when two input blocks form one output packet", () => {
  const clock = new AudioTimestampClock();
  clock.observeInput(10000, 1_000_000);
  clock.observeInput(20000, 1_011_000);
  clock.observeInput(30000, 1_022_000);
  assert.equal(clock.captureTimestamp(10000), 1_000_000);
  assert.equal(clock.captureTimestamp(30000), 1_020_000);
  assert.equal(clock.captureTimestamp(3500), 993_500); // codec pre-skip
});

test("capture worklet packetizes PCM on the sample clock, across render quanta", () => {
  let Processor;
  const packets = [];
  const scope = {
    sampleRate: 48000,
    currentFrame: 0,
    AudioWorkletProcessor: class {
      port = { postMessage: (packet) => packets.push(packet) };
    },
    registerProcessor: (_, value) => {
      Processor = value;
    },
  };
  runInNewContext(
    readFileSync(
      path.join(process.env.MOQCAST_TEST_WEB_ROOT, "public/audio-capture-worklet.js"),
      "utf8",
    ),
    scope,
  );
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
