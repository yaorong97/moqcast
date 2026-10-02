import test from "node:test";
import { VideoReceiveBuffer } from "../src/media/video-receive-buffer.ts";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";

const object = (sequence, keyframe = false, groupId = 1n) => ({
  trackAlias: 0, groupId, objectId: BigInt(sequence), sequence,
  priority: keyframe ? "video_keyframe" : "video_delta",
  payloadKind: "encoded_video_chunk", payload: new Uint8Array([sequence, 2, 3]), payloadLen: 3,
  captureTimestampUs: Date.now() * 1000, encodeTimestampUs: 0, sendTimestampUs: 0,
  relayIngestTimestampUs: 0, relayFanoutTimestampUs: 0,
});

function bufferFixture(t, maxWaitMs = 40, maxObjects = 8, maxBytes = 2 * 1024 * 1024) {
  const output = [];
  let gaps = 0;
  const buffer = new VideoReceiveBuffer((frame, receivedAt) => output.push([frame.sequence, receivedAt]), () => gaps++, maxWaitMs, maxObjects, maxBytes);
  t.after(() => buffer.reset());
  return { buffer, output, gaps: () => gaps };
}

test("ordered video has no buffering delay; duplicates and late packets are ignored", (t) => {
  const { buffer, output, gaps } = bufferFixture(t);
  buffer.push(object(0, true), 10);
  buffer.push(object(1), 11);
  buffer.push(object(1), 12);
  buffer.push(object(0, true), 13);
  assert.deepEqual(output, [[0, 10], [1, 11]]);
  assert.equal(gaps(), 0);
});

test("reorders video while preserving original receive timestamps", (t) => {
  const { buffer, output } = bufferFixture(t);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  assert.deepEqual(output, [[0, 10]]);
  buffer.push(object(1), 15);
  assert.deepEqual(output, [[0, 10], [1, 15], [2, 12]]);
});

test("a delta that overtakes its reliable keyframe waits for that keyframe", (t) => {
  const { buffer, output } = bufferFixture(t);
  buffer.push(object(1), 10);
  assert.equal(output.length, 0);
  buffer.push(object(0, true), 15);
  assert.deepEqual(output, [[0, 15], [1, 10]]);
});

test("a missing packet expires without further arrivals; late deltas never resume decoding", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  await delay(20);
  assert.equal(gaps(), 1);
  buffer.push(object(1), 30);
  buffer.push(object(3), 31);
  assert.deepEqual(output, [[0, 10]]);
  buffer.push(object(4, true, 2n), 32);
  buffer.push(object(5, false, 2n), 33);
  assert.deepEqual(output, [[0, 10], [4, 32], [5, 33]]);
});

test("a new keyframe bypasses an older hole and cancels its timer", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  buffer.push(object(3, true, 2n), 13);
  buffer.push(object(4, false, 2n), 14);
  await delay(20);
  assert.deepEqual(output.map(([sequence]) => sequence), [0, 3, 4]);
  assert.equal(gaps(), 0);
});

test("contiguous sequence numbers cannot cross a GOP without its keyframe", (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 40, 2);
  buffer.push(object(0, true), 10);
  buffer.push(object(1, false, 2n), 11);
  buffer.push(object(2, false, 2n), 12);
  assert.deepEqual(output, [[0, 10]]);
  assert.equal(gaps(), 1);
});

test("reorder buffer enforces a byte bound as well as an object bound", (t) => {
  const { buffer, gaps } = bufferFixture(t, 40, 8, 5);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  buffer.push(object(3), 13);
  assert.equal(gaps(), 1);
});

test("reset cancels pending recovery and accepts a restarted sequence", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(100, true), 10);
  buffer.push(object(102), 12);
  buffer.reset();
  buffer.push(object(0, true), 20);
  await delay(20);
  assert.deepEqual(output, [[100, 10], [0, 20]]);
  assert.equal(gaps(), 0);
});
