import test from "node:test";
import { BrowserPublisher } from "@moqcast/web-sdk";
import { setTimeout as delay } from "node:timers/promises";
import assert from "node:assert/strict";

const header = (priority, sequence = 0n) => ({ priority, sequence, track: priority === "audio" ? "audio" : "video",
  payloadKind: priority === "audio" ? "encoded_audio_batch" : "encoded_video_chunk", groupId: 1n, objectId: sequence,
  captureTimestampUs: 1000n, encodeTimestampUs: 1000n, sendTimestampUs: 1000n });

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

function reliablePublisher(open, timeout = 50) {
  const publisher = new BrowserPublisher(
    {
      transport: {
        createUnidirectionalStream: open,
        datagrams: { maxDatagramSize: 1200 },
      },
      close() {},
    },
    { writeTimeoutMs: timeout },
  );
  publisher.aliases.set("video", 0);
  return publisher;
}
const reliableSend = (publisher, sequence = 0n) =>
  publisher.send({
    header: header("video_keyframe", sequence),
    payload: new Uint8Array([1]),
  });

function fakeStream({ write, close } = {}) {
  const state = { frames: [], closed: 0, aborted: 0, released: 0 };
  return {
    state,
    getWriter() {
      return {
        async write(frame) {
          state.frames.push(frame);
          await write?.();
        },
        async close() {
          state.closed++;
          await close?.();
        },
        async abort() {
          state.aborted++;
        },
        releaseLock() {
          state.released++;
        },
      };
    },
  };
}

test("two reliable objects create two FIN streams and publish actual stream_count", async () => {
  const streams = [];
  const publisher = reliablePublisher(async () => {
    const stream = fakeStream();
    streams.push(stream);
    return stream;
  });
  const done = [];
  publisher.publishRequests.set("video", {
    async write(frame) {
      done.push(frame);
    },
    async close() {},
    async abort() {},
    releaseLock() {},
  });
  await reliableSend(publisher);
  await reliableSend(publisher, 1n);
  assert.equal(streams.length, 2);
  for (const { state } of streams) {
    assert.equal(state.frames.length, 1);
    assert.equal(state.closed, 1);
    assert.equal(state.released, 1);
  }
  await publisher.close();
  assert.equal(done[0][4], 2); // PUBLISH_DONE status then stream_count.
});

test("reset cancels opening object; late old writer never writes or touches replacement", async () => {
  let resolveOpen;
  const old = fakeStream(),
    replacement = fakeStream();
  let opens = 0;
  const publisher = reliablePublisher(() =>
    ++opens === 1
      ? new Promise((resolve) => {
          resolveOpen = resolve;
        })
      : Promise.resolve(replacement),
  );
  const pending = reliableSend(publisher);
  await delay(1);
  publisher.resetReliableTrackWriter("video", "reset old");
  await assert.rejects(pending, /reset old/);
  await reliableSend(publisher, 1n);
  resolveOpen(old);
  await delay(1);
  assert.equal(old.state.frames.length, 0);
  assert.equal(old.state.aborted, 1);
  assert.equal(old.state.released, 1);
  assert.equal(replacement.state.closed, 1);
  assert.equal(publisher.streamCounts.get("video"), 2);
  await publisher.close();
});

test("finish waits for write; retiring reset is object-scoped", async () => {
  let releaseWrite;
  const stream = fakeStream({
    write: () =>
      new Promise((resolve) => {
        releaseWrite = resolve;
      }),
  });
  const publisher = reliablePublisher(async () => stream);
  const pending = reliableSend(publisher);
  await delay(1);
  publisher.finishReliableTrackWriter("video");
  assert.equal(stream.state.closed, 0);
  releaseWrite();
  await pending;
  assert.equal(stream.state.closed, 1);
  await publisher.close();
});

for (const stage of ["opening", "write", "close"]) {
  test(`reliable budget covers ${stage} and close cancels stalled operations`, async () => {
    let resolveOpen;
    const stream = fakeStream({ [stage]: () => new Promise(() => {}) });
    const publisher = reliablePublisher(
      () =>
        stage === "opening"
          ? new Promise((resolve) => {
              resolveOpen = resolve;
            })
          : Promise.resolve(stream),
      5,
    );
    await assert.rejects(reliableSend(publisher), /exceeded/);
    await publisher.close();
    if (resolveOpen) {
      resolveOpen(stream);
      await delay(1);
    }
    assert.ok(stream.state.aborted >= 1);
    assert.ok(stream.state.released >= 1);
    await assert.rejects(reliableSend(publisher), /关闭/);
  });
}

test("close during opening rejects send and cleans late writer without sending", async () => {
  let resolveOpen;
  const stream = fakeStream();
  const publisher = reliablePublisher(
    () =>
      new Promise((resolve) => {
        resolveOpen = resolve;
      }),
  );
  const pending = reliableSend(publisher);
  await delay(1);
  const rejected = assert.rejects(pending, /publisher closed/);
  await publisher.close();
  await rejected;
  resolveOpen(stream);
  await delay(1);
  assert.equal(stream.state.frames.length, 0);
  assert.equal(stream.state.aborted, 1);
  assert.equal(stream.state.released, 1);
});

test("reset during write leaves new object untouched when old write settles", async () => {
  let release;
  const old = fakeStream({
      write: () =>
        new Promise((resolve) => {
          release = resolve;
        }),
    }),
    next = fakeStream();
  let count = 0;
  const publisher = reliablePublisher(async () => (++count === 1 ? old : next));
  const pending = reliableSend(publisher);
  await delay(1);
  publisher.finishReliableTrackWriter("video");
  publisher.resetRetiringReliableTrackWriters("cancel retired");
  await assert.rejects(pending, /cancel retired/);
  await reliableSend(publisher, 1n);
  release();
  await delay(1);
  assert.equal(old.state.closed, 0);
  assert.equal(next.state.closed, 1);
  assert.equal(next.state.aborted, 0);
  assert.equal(publisher.streamCounts.get("video"), 2);
  await publisher.close();
});

test("close and reset cover sends still waiting for track publication", async () => {
  for (const action of ["close", "reset"]) {
    let release;
    let opened = 0;
    const publisher = reliablePublisher(async () => {
      opened++;
      return fakeStream();
    });
    publisher.publishTrack = () =>
      new Promise((resolve) => {
        release = resolve;
      });
    const pending = reliableSend(publisher);
    await delay(1);
    const rejected = assert.rejects(pending);
    if (action === "close") await publisher.close();
    else publisher.resetReliableTrackWriter("video", "reset");
    await rejected;
    release(0);
    await delay(1);
    assert.equal(opened, 0);
  }
});

test("close bounds stalled PUBLISH_DONE and releases its writer", async () => {
  const stream = fakeStream({ write: () => new Promise(() => {}) });
  const publisher = reliablePublisher(async () => fakeStream(), 5);
  publisher.publishRequests.set("video", stream.getWriter());
  await publisher.close();
  assert.equal(stream.state.aborted, 1);
  assert.equal(stream.state.released, 1);
});
