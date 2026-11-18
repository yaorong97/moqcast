import test from "node:test";
import { VideoReceiveBuffer } from "../../src/media/video-receive-buffer.ts";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";

const object = (objectId, keyframe = false, groupId = 1n) => ({
  trackAlias: 0,
  groupId,
  objectId: BigInt(objectId),
  priority: keyframe ? "video_keyframe" : "video_delta",
  payloadKind: "encoded_video_chunk",
  payload: new Uint8Array([objectId, 2, 3]),
  payloadLen: 3,
  captureTimestampUs: Date.now() * 1000,
  encodeTimestampUs: 0,
  sendTimestampUs: 0,
  relayIngestTimestampUs: 0,
  relayFanoutTimestampUs: 0,
});

function bufferFixture(t, maxWaitMs = 40, maxObjects = 8, maxBytes = 2 * 1024 * 1024) {
  const output = [];
  let gaps = 0;
  const buffer = new VideoReceiveBuffer(
    (frame, receivedAt) => output.push([Number(frame.objectId), receivedAt]),
    () => gaps++,
    maxWaitMs,
    maxObjects,
    maxBytes,
  );
  t.after(() => buffer.reset());
  return { buffer, output, gaps: () => gaps };
}

test("ordered video has no buffering delay; duplicates and late packets are ignored", (t) => {
  const { buffer, output, gaps } = bufferFixture(t);
  buffer.push(object(0, true), 10);
  buffer.push(object(1), 11);
  buffer.push(object(1), 12);
  buffer.push(object(0, true), 13);
  assert.deepEqual(output, [
    [0, 10],
    [1, 11],
  ]);
  assert.equal(gaps(), 0);
});

test("Object IDs restarting at 0 in each new GOP keep playback going", (t) => {
  const { buffer, output, gaps } = bufferFixture(t);
  const delivered = [];
  const push = (objectId, keyframe, groupId, at) => {
    buffer.push(object(objectId, keyframe, groupId), at);
    delivered.push(...output.splice(0).map(([id]) => `${groupId}:${id}`));
  };
  push(0, true, 1n, 10);
  push(1, false, 1n, 11);
  push(2, false, 1n, 12);
  push(1, false, 2n, 14);
  push(0, true, 2n, 13);
  push(2, false, 2n, 15);
  push(0, true, 3n, 16);
  assert.deepEqual(delivered, ["1:0", "1:1", "1:2", "2:0", "2:1", "2:2", "3:0"]);
  assert.equal(gaps(), 0);
});

test("reorders video while preserving original receive timestamps", (t) => {
  const { buffer, output } = bufferFixture(t);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  assert.deepEqual(output, [[0, 10]]);
  buffer.push(object(1), 15);
  assert.deepEqual(output, [
    [0, 10],
    [1, 15],
    [2, 12],
  ]);
});

test("a delta that overtakes its reliable keyframe waits for that keyframe", (t) => {
  const { buffer, output } = bufferFixture(t);
  buffer.push(object(1), 10);
  assert.equal(output.length, 0);
  buffer.push(object(0, true), 15);
  assert.deepEqual(output, [
    [0, 15],
    [1, 10],
  ]);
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
  assert.deepEqual(output, [
    [0, 10],
    [4, 32],
    [5, 33],
  ]);
});

test("a new keyframe bypasses an older hole and cancels its timer", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(0, true), 10);
  buffer.push(object(2), 12);
  buffer.push(object(3, true, 2n), 13);
  buffer.push(object(4, false, 2n), 14);
  await delay(20);
  assert.deepEqual(
    output.map(([objectId]) => objectId),
    [0, 3, 4],
  );
  assert.equal(gaps(), 0);
});

test("contiguous Object IDs cannot cross a GOP without its keyframe", (t) => {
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

test("reset cancels pending recovery and accepts restarted Locations", async (t) => {
  const { buffer, output, gaps } = bufferFixture(t, 5);
  buffer.push(object(100, true), 10);
  buffer.push(object(102), 12);
  buffer.reset();
  buffer.push(object(0, true), 20);
  await delay(20);
  assert.deepEqual(output, [
    [100, 10],
    [0, 20],
  ]);
  assert.equal(gaps(), 0);
});
