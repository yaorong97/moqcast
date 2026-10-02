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
