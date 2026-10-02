import test from "node:test";
import assert from "node:assert/strict";
import { createClientAppState } from "../src/app/client-state.ts";
import { MediaCodecsController } from "../src/media/media-codecs.ts";
import { setTimeout as delay } from "node:timers/promises";

const object = (sequence, keyframe = false, groupId = 1n) => ({
  trackAlias: 0, groupId, objectId: BigInt(sequence), sequence,
  priority: keyframe ? "video_keyframe" : "video_delta",
  payloadKind: "encoded_video_chunk", payload: new Uint8Array([sequence, 2, 3]), payloadLen: 3,
  captureTimestampUs: Date.now() * 1000, encodeTimestampUs: 0, sendTimestampUs: 0,
  relayIngestTimestampUs: 0, relayFanoutTimestampUs: 0,
});

function setGlobal(t, name, value) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
  t.after(() => {
    if (descriptor) Object.defineProperty(globalThis, name, descriptor);
    else delete globalThis[name];
  });
}

test("decoder integration waits on missing references, requests recovery and resumes only at a keyframe", async (t) => {
  const decoded = [], decoders = [], requests = [];
  class Decoder {
    decodeQueueSize = 0;
    closed = false;
    constructor(callbacks) { this.callbacks = callbacks; decoders.push(this); }
    configure() {}
    decode(chunk) { assert.equal(this.closed, false); decoded.push(chunk.data[0]); }
    close() { this.closed = true; }
  }
  setGlobal(t, "window", { VideoDecoder: Decoder });
  setGlobal(t, "VideoDecoder", Decoder);
  setGlobal(t, "EncodedVideoChunk", class { constructor(init) { Object.assign(this, init); } });
  const state = createClientAppState({ videoProfile: "p720_mid", videoDeltaTransportMode: "stream_first" });
  const controller = new MediaCodecsController({
    state: () => state, recordDrop() {}, requestKeyframe: (reason) => requests.push(reason),
    videoTrack: () => undefined, audioTrack: () => undefined,
    currentVideoProfile: () => ({ id: "p720_mid", width: 1280, height: 720, fps: 30, bitrateBps: 1_000_000 }),
    configuredVideoProfileId: () => "p720_mid", sendObject: async () => {},
    promoteCongestionImmediately() {}, setDecodedVideoFrame() {}, playDecodedAudio() {},
    scheduleMetricsRender() {}, debugMedia() {}, shouldDebugMedia: () => false, log() {},
    keyframeIntervalMs: 2000, staleVideoReceiveLatencyMs: 3000,
    videoDebugLogInterval: 30, audioDebugLogInterval: 50,
    videoDecoderQueueDropThresholds: { stream_first: 5 },
  });
  t.after(() => controller.resetVideoReception());
  controller.decodeMediaObject(object(0, true), Date.now());
  controller.decodeMediaObject(object(2), Date.now());
  controller.decodeMediaObject(object(1), Date.now());
  assert.deepEqual(decoded, [0, 1, 2]);
  controller.decodeMediaObject(object(4), Date.now());
  await delay(60);
  assert.equal(state.codec.video.waitingForKeyframe, true);
  assert.equal(decoders[0].closed, true);
  assert.deepEqual(requests, ["sequence_gap"]);
  controller.decodeMediaObject(object(3), Date.now());
  assert.deepEqual(decoded, [0, 1, 2]);
  controller.decodeMediaObject(object(5, true, 2n), Date.now());
  controller.decodeMediaObject(object(6, false, 2n), Date.now());
  assert.deepEqual(decoded, [0, 1, 2, 5, 6]);
  assert.equal(state.codec.video.waitingForKeyframe, false);
  // A late callback from a replaced decoder cannot close the new decoder.
  decoders[0].callbacks.error(new Error("obsolete decoder"));
  assert.equal(controller.videoDecoder, decoders[1]);
  let frameClosed = false;
  decoders[0].callbacks.output({ close() { frameClosed = true; } });
  assert.equal(frameClosed, true);
  controller.resetVideoReception();
  controller.decodeMediaObject(object(0, true), Date.now());
  assert.equal(decoded.at(-1), 0);
});
