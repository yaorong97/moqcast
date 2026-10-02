import test from "node:test";
import { BrowserSubscriber, encodeMoqtSubgroup, readMoqtControlMessage } from "@moqcast/web-sdk";
import { setTimeout as delay } from "node:timers/promises";
import assert from "node:assert/strict";

const object = (sequence, keyframe = false, groupId = 1n) => ({
  trackAlias: 0, groupId, objectId: BigInt(sequence), sequence,
  priority: keyframe ? "video_keyframe" : "video_delta",
  payloadKind: "encoded_video_chunk", payload: new Uint8Array([sequence, 2, 3]), payloadLen: 3,
  captureTimestampUs: Date.now() * 1000, encodeTimestampUs: 0, sendTimestampUs: 0,
  relayIngestTimestampUs: 0, relayFanoutTimestampUs: 0,
});

function wireFrame(sequence = 0) {
  return encodeMoqtSubgroup({
    ...object(sequence, true), track: "camera/main/video", sequence: BigInt(sequence),
    captureTimestampUs: BigInt(Date.now()) * 1000n, encodeTimestampUs: 0n, sendTimestampUs: 0n,
  }, 0, new Uint8Array([1, 2, 3]));
}

for (const streamErrorCode of [0x4d43, 0]) {
test(`GOP reset code ${streamErrorCode} releases its reader and continues on the replacement stream`, async () => {
  let input;
  const errors = [], output = [];
  const oldStream = new ReadableStream({ start(controller) { controller.error({ source: "stream", streamErrorCode }); } });
  const subscriber = new BrowserSubscriber({
    transport: { datagrams: { readable: new ReadableStream({ start(c) { c.close(); } }) },
      incomingUnidirectionalStreams: new ReadableStream({ start(c) { input = c; } }) },
    close() {},
  }, { onError: (error) => errors.push(error), onObject: (frame) => output.push(frame.sequence) });
  subscriber.alias = 0;
  subscriber.startReaders();
  input.enqueue(oldStream);
  input.enqueue(new ReadableStream({ start(c) { c.enqueue(wireFrame(10)); c.close(); } }));
  input.close();
  await delay(10);
  assert.equal(oldStream.locked, false);
  assert.deepEqual(errors, []);
  assert.deepEqual(output, [10]);
  subscriber.close();
});
}

for (const error of [{ source: "stream", streamErrorCode: 123 }, { source: "session", streamErrorCode: 0 }]) {
test(`unexpected ${error.source} failures are still reported`, async () => {
  const errors = [];
  const stream = new ReadableStream({ start(c) { c.error(error); } });
  const subscriber = new BrowserSubscriber({ transport: {
    datagrams: { readable: new ReadableStream({ start(c) { c.close(); } }) },
    incomingUnidirectionalStreams: new ReadableStream({ start(c) { c.enqueue(stream); c.close(); } }),
  }, close() {} }, { onError: (value) => errors.push(value) });
  subscriber.startReaders();
  await delay(10);
  assert.deepEqual(errors, [error]);
  assert.equal(stream.locked, false);
  subscriber.close();
});
}

test("fragmented objects reassemble and callback failures are not swallowed as incomplete input", async () => {
  const frame = wireFrame();
  const stream = new ReadableStream({ start(c) { c.enqueue(frame.slice(0, 4)); c.enqueue(frame.slice(4)); c.close(); } });
  const failure = new Error("consumer failed");
  const subscriber = new BrowserSubscriber({}, { onObject() { throw failure; } });
  subscriber.alias = 0;
  await assert.rejects(subscriber.readStream(stream), (error) => error === failure);
  assert.equal(stream.locked, false);
});

test("retiring a subscription releases its background reader without an unhandled rejection", async () => {
  let controller;
  const stream = new ReadableStream({ start(value) { controller = value; } });
  controller.enqueue(new Uint8Array([1, 0, 0]));
  assert.deepEqual(await readMoqtControlMessage(stream), new Uint8Array([1, 0, 0]));
  controller.error(new Error("The session is closed."));
  await delay(10);
  assert.equal(stream.locked, false);
});
