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

for (const kind of [
  "second-header",
  "tail",
  "truncated",
  "empty",
  "reset-after-object",
]) {
  test(`live ${kind} produces zero callbacks and releases reader`, async () => {
    const frame = wireFrame();
    const output = [];
    const stream = new ReadableStream({
      start(c) {
        if (kind === "second-header")
          c.enqueue(new Uint8Array([...frame, ...wireFrame(1)]));
        if (kind === "tail") {
          c.enqueue(frame);
          c.enqueue(new Uint8Array([0]));
        }
        if (kind === "truncated") c.enqueue(frame.slice(0, -1));
        if (kind === "reset-after-object") {
          c.enqueue(frame);
          return;
        }
        c.close();
      },
    });
    const subscriber = new BrowserSubscriber(
      {},
      { onObject: (value) => output.push(value) },
    );
    subscriber.alias = 0;
    if (kind === "reset-after-object") {
      let controller;
      const reset = new ReadableStream({
        start(c) {
          controller = c;
          c.enqueue(frame);
        },
      });
      const pending = subscriber.readStream(reset);
      await delay(1);
      assert.deepEqual(output, []);
      controller.error(new Error("reset"));
      await assert.rejects(pending);
      assert.equal(reset.locked, false);
    } else await assert.rejects(subscriber.readStream(stream));
    assert.deepEqual(output, []);
    assert.equal(stream.locked, false);
  });
}

test("live waits for FIN before committing one object", async () => {
  let controller;
  const output = [];
  const stream = new ReadableStream({
    start(c) {
      controller = c;
      c.enqueue(wireFrame());
    },
  });
  const subscriber = new BrowserSubscriber(
    {},
    { onObject: (value) => output.push(value) },
  );
  subscriber.alias = 0;
  const pending = subscriber.readStream(stream);
  await delay(1);
  assert.equal(output.length, 0);
  controller.close();
  await pending;
  assert.equal(output.length, 1);
  assert.equal(stream.locked, false);
});

test("parallel reader cap pauses accept and close cancels all tracked readers", async () => {
  let cancelled = 0;
  const streams = Array.from(
    { length: 40 },
    () =>
      new ReadableStream({
        cancel() {
          cancelled++;
        },
      }),
  );
  let inputCancelled = 0,
    datagramCancelled = 0;
  const incoming = new ReadableStream({
    start(c) {
      streams.forEach((stream) => c.enqueue(stream));
    },
    cancel() {
      inputCancelled++;
    },
  });
  const datagrams = new ReadableStream({
    cancel() {
      datagramCancelled++;
    },
  });
  const subscriber = new BrowserSubscriber({
    transport: {
      datagrams: { readable: datagrams },
      incomingUnidirectionalStreams: incoming,
    },
    close() {},
  });
  subscriber.startReaders();
  await delay(10);
  assert.equal(streams.filter((stream) => stream.locked).length, 32);
  subscriber.close();
  await delay(10);
  assert.equal(cancelled, 32);
  assert.equal(inputCancelled, 1);
  assert.equal(datagramCancelled, 1);
  assert.equal(
    streams.some((stream) => stream.locked),
    false,
  );
  assert.equal(incoming.locked, false);
  assert.equal(datagrams.locked, false);
  assert.equal(subscriber.streamTasks.size, 0);
});

test("FETCH multiple objects survive arbitrary chunks without live single-object restriction", async () => {
  // FETCH_HEADER/request id; each object is flags/group/subgroup/object/priority/length/app.
  const { readVarint, writeVarint } = await import("@moqcast/web-sdk");
  const bytes = [0x05, 2];
  for (let sequence = 0; sequence < 2; sequence++) {
    const frame = wireFrame(sequence);
    let cursor = readVarint(frame, 0);
    cursor = readVarint(frame, cursor.offset);
    cursor = readVarint(frame, cursor.offset);
    const priority = frame[cursor.offset++];
    const id = readVarint(frame, cursor.offset);
    const length = readVarint(frame, id.offset);
    bytes.push(0x1f, 1, 0, sequence, priority);
    writeVarint(length.value, bytes);
    bytes.push(...frame.slice(length.offset));
  }
  const output = [];
  const subscriber = new BrowserSubscriber(
    {},
    { onObject: (value) => output.push(value.sequence) },
  );
  const stream = new ReadableStream({
    start(c) {
      for (const byte of bytes) c.enqueue(new Uint8Array([byte]));
      c.close();
    },
  });
  await subscriber.readStream(stream);
  assert.deepEqual(output, [0, 1]);
  assert.equal(stream.locked, false);
});

test("oversize stream is cancelled without callbacks", async () => {
  let cancelled = false;
  const stream = new ReadableStream({
    start(c) {
      c.enqueue(new Uint8Array(16 * 1024 * 1024 + 1));
    },
    cancel() {
      cancelled = true;
    },
  });
  const output = [];
  const subscriber = new BrowserSubscriber(
    {},
    { onObject: (value) => output.push(value) },
  );
  await assert.rejects(subscriber.readStream(stream), /16 MiB/);
  assert.equal(cancelled, true);
  assert.equal(stream.locked, false);
  assert.deepEqual(output, []);
});

test("concurrent and repeated FETCH reserve unique ids before opening and preserve subscription id", async () => {
  const { readVarint } = await import("@moqcast/web-sdk");
  const opens = [],
    requests = [];
  const subscriber = new BrowserSubscriber({
    transport: {
      createBidirectionalStream() {
        return new Promise((resolve) => opens.push(resolve));
      },
    },
  });
  subscriber.subscriptionId = 8;
  subscriber.requestId = 10;
  const first = subscriber.fetchJoining(),
    second = subscriber.fetchJoining();
  const request = () => ({
    writable: new WritableStream({
      write(bytes) {
        let id = readVarint(bytes, 0);
        id = readVarint(bytes, id.offset + 2);
        const type = readVarint(bytes, id.offset);
        const joining = readVarint(bytes, type.offset);
        requests.push([Number(id.value), Number(joining.value)]);
      },
    }),
    readable: new ReadableStream({
      start(c) {
        c.enqueue(new Uint8Array([0x18, 0, 4, 0, 0, 0, 0]));
        c.close();
      },
    }),
  });
  opens[1](request());
  opens[0](request());
  await Promise.all([first, second]);
  const third = subscriber.fetchJoining();
  opens[2](request());
  await third;
  assert.deepEqual(requests, [
    [12, 8],
    [10, 8],
    [14, 8],
  ]);
  assert.equal(subscriber.subscribeRequestId, 8);
});

test("readCompleteStream accumulates chunks, releases on reset and rejects oversize", async () => {
  const { readCompleteStream } = await import("../src/moqt.ts");
  const stream = new ReadableStream({
    start(c) {
      c.enqueue(new Uint8Array(17000));
      c.enqueue(new Uint8Array([1, 2]));
      c.close();
    },
  });
  assert.equal((await readCompleteStream(stream)).length, 17002);
  assert.equal(stream.locked, false);
  for (const oversized of [false, true]) {
    const bad = new ReadableStream({
      start(c) {
        if (oversized) c.enqueue(new Uint8Array(16 * 1024 * 1024 + 1));
        else c.error(new Error("reset"));
      },
    });
    await assert.rejects(readCompleteStream(bad));
    assert.equal(bad.locked, false);
  }
});

test("close cancels object awaiting FIN without callback", async () => {
  let cancelled = 0;
  const output = [];
  const stream = new ReadableStream({
    start(c) {
      c.enqueue(wireFrame());
    },
    cancel() {
      cancelled++;
    },
  });
  const subscriber = new BrowserSubscriber(
    { close() {} },
    { onObject: (object) => output.push(object) },
  );
  subscriber.alias = 0;
  const pending = subscriber.readStream(stream);
  await delay(1);
  subscriber.close();
  await pending;
  assert.equal(cancelled, 1);
  assert.equal(stream.locked, false);
  assert.deepEqual(output, []);
});

test("second live header in later chunk invalidates whole stream", async () => {
  const output = [];
  const stream = new ReadableStream({
    start(c) {
      c.enqueue(wireFrame());
      c.enqueue(wireFrame(1));
      c.close();
    },
  });
  const subscriber = new BrowserSubscriber(
    {},
    { onObject: (object) => output.push(object) },
  );
  subscriber.alias = 0;
  await assert.rejects(subscriber.readStream(stream), /trailing bytes/);
  assert.deepEqual(output, []);
  assert.equal(stream.locked, false);
});
