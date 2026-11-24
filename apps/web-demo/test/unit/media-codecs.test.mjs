import test from "node:test";
import assert from "node:assert/strict";
import { createClientAppState } from "../../src/app/client-state.ts";
import { MediaCodecsController } from "../../src/media/media-codecs.ts";
import { VideoEncodingController } from "../../src/media/codecs/video-encoder.ts";
import { videoProfileById } from "../../src/media/video-profiles.ts";
import { encodeAudioPayload } from "@moqcast/web-sdk";
import { setTimeout as delay } from "node:timers/promises";

const object = (objectId, keyframe = false, groupId = 1n, spsProfile = [0x42, 0xe0, 0x1f]) => {
  const payload = new Uint8Array(
    keyframe
      ? [0, 0, 0, 1, 0x67, ...spsProfile, 0x80, 0, 0, 1, 0x68, 0x80, 0, 0, 1, 0x65, objectId]
      : [0, 0, 1, 0x41, objectId],
  );
  return {
    trackAlias: 0,
    groupId,
    objectId: BigInt(objectId),
    priority: keyframe ? "video_keyframe" : "video_delta",
    payloadKind: "encoded_video_chunk",
    payload,
    payloadLen: payload.length,
    captureTimestampUs: Date.now() * 1000,
    encodeTimestampUs: 0,
    sendTimestampUs: 0,
    relayIngestTimestampUs: 0,
    relayFanoutTimestampUs: 0,
  };
};

function setGlobal(t, name, value) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
  t.after(() => {
    if (descriptor) Object.defineProperty(globalThis, name, descriptor);
    else delete globalThis[name];
  });
}

test("recovery feedback cannot produce a keyframe on every captured frame", async (t) => {
  let now = 0,
    frame = 0;
  const encoded = [];
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  state.session.clientState = "publishing";
  const reader = {
    async read() {
      if (frame === 40) return { done: true };
      now = frame++ * 34;
      state.adaptation.video.forceNextKeyframe = true;
      state.adaptation.video.dropDeltasUntilKeyframe = true;
      return { value: { timestamp: now * 1000, close() {} }, done: false };
    },
    releaseLock() {},
  };
  class Processor {
    readable = { getReader: () => reader };
  }
  class Encoder {
    encodeQueueSize = 0;
    configure(config) {
      assert.equal(config.codec, "avc1.42e01f");
      assert.equal(config.avc.format, "annexb");
    }
    close() {}
    encode(value, options) {
      encoded.push({ at: now, key: options.keyFrame });
    }
  }
  setGlobal(t, "window", { VideoEncoder: Encoder, MediaStreamTrackProcessor: Processor });
  setGlobal(t, "VideoEncoder", Encoder);
  setGlobal(t, "MediaStreamTrackProcessor", Processor);
  setGlobal(t, "performance", { now: () => now, timeOrigin: 0 });
  const controller = new VideoEncodingController(
    codecOptions(state, { videoTrack: () => ({ kind: "video" }) }),
  );
  await controller.startVideoEncoder();
  await delay(1);
  assert.equal(encoded.length, 3);
  assert.ok(encoded.every((x) => x.key));
  for (let i = 1; i < encoded.length; i++) assert.ok(encoded[i].at - encoded[i - 1].at >= 500);
  await controller.flushAndClose();
});

test("decoder integration waits on missing references, requests recovery and resumes only at a keyframe", async (t) => {
  const decoded = [],
    decoders = [],
    requests = [];
  class Decoder {
    decodeQueueSize = 0;
    closed = false;
    constructor(callbacks) {
      this.callbacks = callbacks;
      decoders.push(this);
    }
    configure(config) {
      this.config = config;
    }
    decode(chunk) {
      assert.equal(this.closed, false);
      decoded.push(chunk.data.at(-1));
    }
    close() {
      this.closed = true;
    }
  }
  setGlobal(t, "window", { VideoDecoder: Decoder });
  setGlobal(t, "VideoDecoder", Decoder);
  setGlobal(
    t,
    "EncodedVideoChunk",
    class {
      constructor(init) {
        Object.assign(this, init);
      }
    },
  );
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  const controller = new MediaCodecsController({
    state: () => state,
    recordDrop() {},
    requestKeyframe: (reason) => requests.push(reason),
    videoTrack: () => undefined,
    audioTrack: () => undefined,
    currentVideoProfile: () => ({
      id: "p720_mid",
      width: 1280,
      height: 720,
      fps: 30,
      bitrateBps: 1_000_000,
    }),
    sendObject: async () => {},
    promoteCongestionImmediately() {},
    setDecodedVideoFrame() {},
    playDecodedAudio() {},
    scheduleMetricsRender() {},
    debugMedia() {},
    shouldDebugMedia: () => false,
    log() {},
    keyframeIntervalMs: 2000,
    staleVideoReceiveLatencyMs: 3000,
    videoDebugLogInterval: 30,
    audioDebugLogInterval: 50,
    videoDecoderQueueDropThresholds: { stream_first: 5 },
  });
  t.after(() => controller.resetVideoReception());
  controller.decodeMediaObject(object(0, true), Date.now());
  assert.equal(decoders[0].config.codec, "avc1.42e01f");
  assert.equal(decoders[0].config.description, undefined);
  controller.decodeMediaObject(object(2), Date.now());
  await delay(60);
  assert.deepEqual(requests, []);
  controller.decodeMediaObject(object(1), Date.now());
  assert.deepEqual(decoded, [0, 1, 2]);
  controller.decodeMediaObject(object(4), Date.now());
  await delay(280);
  assert.equal(state.codec.video.waitingForKeyframe, true);
  assert.equal(decoders[0].closed, true);
  assert.deepEqual(requests, ["sequence_gap"]);
  controller.decodeMediaObject(object(3), Date.now());
  assert.deepEqual(decoded, [0, 1, 2]);
  controller.decodeMediaObject(object(5, true, 2n, [0x64, 0, 0x28]), Date.now());
  assert.equal(decoders[1].config.codec, "avc1.640028");
  controller.decodeMediaObject(object(6, false, 2n), Date.now());
  assert.deepEqual(decoded, [0, 1, 2, 5, 6]);
  assert.equal(state.codec.video.waitingForKeyframe, false);
  // A late callback from a replaced decoder cannot close the new decoder.
  decoders[0].callbacks.error(new Error("obsolete decoder"));
  assert.equal(decoders[1].closed, false);
  controller.decodeMediaObject(object(7, false, 2n), Date.now());
  assert.equal(decoded.at(-1), 7);
  let frameClosed = false;
  decoders[0].callbacks.output({
    close() {
      frameClosed = true;
    },
  });
  assert.equal(frameClosed, true);
  controller.resetVideoReception();
  controller.decodeMediaObject(object(0, true), Date.now());
  assert.equal(decoded.at(-1), 0);
});

test("decoder keeps decoding across GOPs whose Object IDs restart at 0", (t) => {
  const decoded = [],
    requests = [];
  class Decoder {
    decodeQueueSize = 0;
    configure() {}
    decode(chunk) {
      decoded.push(`${chunk.type}:${chunk.data.at(-1)}`);
    }
    close() {}
  }
  setGlobal(t, "window", { VideoDecoder: Decoder });
  setGlobal(t, "VideoDecoder", Decoder);
  setGlobal(
    t,
    "EncodedVideoChunk",
    class {
      constructor(init) {
        Object.assign(this, init);
      }
    },
  );
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  const controller = new MediaCodecsController(
    codecOptions(state, { requestKeyframe: (reason) => requests.push(reason) }),
  );
  t.after(() => controller.resetVideoReception());
  for (const groupId of [1n, 2n, 3n]) {
    for (const objectId of [0, 1, 2])
      controller.decodeMediaObject(object(objectId, objectId === 0, groupId), Date.now());
  }
  assert.deepEqual(decoded, [
    "key:0",
    "delta:1",
    "delta:2",
    "key:0",
    "delta:1",
    "delta:2",
    "key:0",
    "delta:1",
    "delta:2",
  ]);
  assert.deepEqual(requests, []);
});

function codecOptions(state, overrides = {}) {
  return {
    state: () => state,
    recordDrop() {},
    requestKeyframe() {},
    videoTrack: () => undefined,
    audioTrack: () => undefined,
    currentVideoProfile: () => ({
      id: "p720_mid",
      width: 1280,
      height: 720,
      fps: 30,
      bitrateBps: 1_000_000,
    }),
    sendObject: async () => {},
    promoteCongestionImmediately() {},
    setDecodedVideoFrame() {},
    playDecodedAudio() {},
    scheduleMetricsRender() {},
    debugMedia() {},
    shouldDebugMedia: () => false,
    log() {},
    keyframeIntervalMs: 2000,
    staleVideoReceiveLatencyMs: 3000,
    videoDebugLogInterval: 30,
    audioDebugLogInterval: 50,
    videoDecoderQueueDropThresholds: { stream_first: 5 },
    ...overrides,
  };
}

test("audio reset preserves video decoding and stop releases both decoder owners", async (t) => {
  const audioDecoders = [],
    videoDecoders = [],
    played = [];
  class Decoder {
    decodeQueueSize = 0;
    closed = false;
    constructor(callbacks, collection) {
      this.callbacks = callbacks;
      collection.push(this);
    }
    configure() {}
    decode(chunk) {
      assert.equal(this.closed, false);
      this.lastChunk = chunk;
    }
    close() {
      this.closed = true;
    }
  }
  const Video = class extends Decoder {
    constructor(callbacks) {
      super(callbacks, videoDecoders);
    }
  };
  const Audio = class extends Decoder {
    constructor(callbacks) {
      super(callbacks, audioDecoders);
    }
  };
  setGlobal(t, "window", { VideoDecoder: Video, AudioDecoder: Audio });
  setGlobal(t, "VideoDecoder", Video);
  setGlobal(t, "AudioDecoder", Audio);
  for (const name of ["EncodedVideoChunk", "EncodedAudioChunk"]) {
    setGlobal(
      t,
      name,
      class {
        constructor(init) {
          Object.assign(this, init);
        }
      },
    );
  }
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  const controller = new MediaCodecsController(
    codecOptions(state, { playDecodedAudio: (data) => played.push(data) }),
  );
  t.after(() => controller.stop());
  const payload = encodeAudioPayload(
    {
      byteLength: 2,
      copyTo(buffer) {
        buffer.set([1, 2]);
      },
    },
    { sampleRate: 48000, numberOfChannels: 1 },
  );
  const audio = (objectId) => ({
    ...object(objectId),
    priority: "audio",
    payloadKind: "encoded_audio_batch",
    payload,
    payloadLen: payload.length,
  });
  controller.decodeMediaObject(object(0, true), Date.now());
  controller.decodeMediaObject(audio(0), Date.now());
  controller.resetAudioReception();
  assert.equal(audioDecoders[0].closed, true);
  assert.equal(videoDecoders[0].closed, false);
  controller.decodeMediaObject(object(1), Date.now());
  assert.equal(videoDecoders[0].lastChunk.data.at(-1), 1);
  controller.decodeMediaObject(audio(0), Date.now());
  let retiredOutputClosed = false;
  audioDecoders[0].callbacks.output({
    close() {
      retiredOutputClosed = true;
    },
  });
  audioDecoders[0].callbacks.error(new Error("retired"));
  assert.equal(retiredOutputClosed, true);
  assert.equal(audioDecoders[1].closed, false);
  assert.equal(state.codec.audio.decodeErrors, 0);
  audioDecoders[1].callbacks.output({ sampleRate: 48000 });
  assert.equal(played.length, 1);
  await controller.stop();
  assert.equal(audioDecoders[1].closed, true);
  assert.equal(videoDecoders[0].closed, true);
});

test("encoder starts with the negotiated fallback and rejects out-of-policy reconfiguration", async (t) => {
  const configs = [];
  let resets = 0;
  class Processor {
    readable = { getReader: () => ({ read: async () => ({ done: true }), releaseLock() {} }) };
  }
  class Encoder {
    configure(config) {
      configs.push(config);
    }
    reset() {
      resets++;
    }
    close() {}
  }
  setGlobal(t, "window", { VideoEncoder: Encoder, MediaStreamTrackProcessor: Processor });
  setGlobal(t, "VideoEncoder", Encoder);
  setGlobal(t, "MediaStreamTrackProcessor", Processor);
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  state.session.clientState = "publishing";
  state.session.response = {
    selected: {
      allowed_video_profiles: [
        { codec: "h264", width: 1280, height: 720, fps: 15, bitrate_bps: 400_000 },
      ],
    },
  };
  state.adaptation.profile.current = "p720_floor";
  state.adaptation.profile.useConfiguredSettings = false;
  const options = codecOptions(state);
  const controller = new VideoEncodingController({
    ...options,
    videoTrack: () => ({ kind: "video" }),
    currentVideoProfile: () => videoProfileById(state.adaptation.profile.current),
  });
  await controller.startVideoEncoder();
  assert.equal(state.adaptation.profile.current, "p720_floor");
  assert.equal(state.adaptation.profile.useConfiguredSettings, false);
  assert.equal(configs[0].bitrate, 400_000);
  assert.equal(configs[0].framerate, 15);
  assert.equal(controller.configureVideoEncoder(videoProfileById("p720_mid"), true), false);
  assert.equal(configs.length, 1);
  assert.equal(resets, 0);
  await controller.flushAndClose();
});

test("stopping codecs cancels video capture and closes an encoder even when flush rejects", async (t) => {
  const events = [];
  let finishRead;
  const reader = {
    read: () =>
      new Promise((resolve) => {
        finishRead = resolve;
      }),
    async cancel() {
      events.push("cancel");
      finishRead({ done: true });
    },
    releaseLock() {
      events.push("release");
    },
  };
  class Processor {
    readable = { getReader: () => reader };
  }
  class Encoder {
    configure() {
      events.push("configure");
    }
    reset() {
      events.push("reset");
    }
    async flush() {
      events.push("flush");
      throw new Error("already stopped");
    }
    close() {
      events.push("close");
    }
  }
  setGlobal(t, "window", { VideoEncoder: Encoder, MediaStreamTrackProcessor: Processor });
  setGlobal(t, "VideoEncoder", Encoder);
  setGlobal(t, "MediaStreamTrackProcessor", Processor);
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  state.session.clientState = "publishing";
  const options = codecOptions(state, { videoTrack: () => ({ kind: "video" }) });
  const controller = new MediaCodecsController(options);
  await controller.startVideoEncoder();
  assert.equal(controller.hasVideoEncoder(), true);
  assert.equal(controller.configureVideoEncoder(options.currentVideoProfile(), true), true);
  state.session.clientState = "closed";
  await controller.stop();
  assert.equal(controller.hasVideoEncoder(), false);
  assert.equal(controller.configureVideoEncoder(options.currentVideoProfile(), true), false);
  assert.deepEqual(events, [
    "configure",
    "reset",
    "configure",
    "cancel",
    "release",
    "flush",
    "close",
  ]);
});

test("audio loss restarts the Opus output clock instead of accumulating timestamp drift", async (t) => {
  const decoders = [],
    played = [];
  class Decoder {
    decodeQueueSize = 0;
    constructor(callbacks) {
      this.callbacks = callbacks;
      decoders.push(this);
    }
    configure() {}
    decode(chunk) {
      // Chromium advances Opus output by samples, ignoring later input PTS.
      this.timestamp ??= chunk.timestamp;
      this.callbacks.output({ timestamp: this.timestamp });
      this.timestamp += 20000;
    }
    close() {
      this.closed = true;
    }
  }
  setGlobal(t, "window", { AudioDecoder: Decoder });
  setGlobal(t, "AudioDecoder", Decoder);
  setGlobal(
    t,
    "EncodedAudioChunk",
    class {
      constructor(init) {
        Object.assign(this, init);
      }
    },
  );
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  const controller = new MediaCodecsController(
    codecOptions(state, { playDecodedAudio: (data) => played.push(data.timestamp) }),
  );
  t.after(() => controller.stop());
  const payload = encodeAudioPayload(
    {
      byteLength: 2,
      copyTo(buffer) {
        buffer.set([1, 2]);
      },
    },
    { sampleRate: 48000, numberOfChannels: 1 },
  );
  const audio = (id, timestamp) => ({
    ...object(id),
    priority: "audio",
    payloadKind: "encoded_audio_batch",
    captureTimestampUs: timestamp,
    durationUs: 20000,
    payload,
    payloadLen: payload.length,
  });
  controller.decodeMediaObject(audio(0, 1000000), Date.now());
  controller.decodeMediaObject(audio(1, 1020000), Date.now());
  assert.equal(decoders.length, 1);
  controller.decodeMediaObject(audio(3, 3060000), Date.now());
  await delay(50);
  controller.decodeMediaObject(audio(4, 3080000), Date.now());
  assert.deepEqual(played, [1000000, 1020000, 3060000, 3080000]);
  assert.equal(decoders.length, 2);
  assert.equal(decoders[0].closed, true);
});
