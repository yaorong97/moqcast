import test from "node:test";
import { MediaTransportController } from "../../src/media/media-transport-controller.ts";
import assert from "node:assert/strict";
import { createClientAppState } from "../../src/app/client-state.ts";

function state() {
  return createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
}

const noop = () => {};

const namespace = { tenant_id: "test", room_id: "room", publisher_id: "publisher" };

const audioTrack = { namespace, track: "microphone/main/audio", kind: "audio", codec: "opus" };

const media = (objectId) => ({
  groupId: 0n,
  objectId: BigInt(objectId),
  payload: new Uint8Array([objectId]),
  payloadLen: 1,
});

function setWindow(t) {
  const previous = globalThis.window;
  globalThis.window = {
    location: { hostname: "localhost", protocol: "http:" },
    setTimeout,
    clearTimeout,
  };
  t.after(() => {
    if (previous === undefined) delete globalThis.window;
    else globalThis.window = previous;
  });
}

function transport(t) {
  setWindow(t);
  const value = state();
  value.session.clientState = "subscribing";
  value.session.role = "subscriber";
  value.session.response = { namespace };
  const opened = [],
    delivered = [],
    requests = [];
  const browserSession = {
    async openIndependentSubscriber(options) {
      const subscriber = {
        options,
        closed: false,
        async subscribeTrack(track) {
          this.track = track;
        },
        close() {
          this.closed = true;
        },
        connection: { transport: { closed: new Promise(() => {}) } },
      };
      opened.push(subscriber);
      return subscriber;
    },
  };
  const controller = new MediaTransportController({
    state: () => value,
    browserSession: () => browserSession,
    writeTimeoutMs: () => 1000,
    resetAudioReception: noop,
    resetVideoReception: noop,
    decodeMediaObject: (frame) => delivered.push(frame),
    requestKeyframe: (reason) => requests.push(reason),
    render: noop,
    log: noop,
    scheduleMetricsRender: noop,
    markPublisherTracksReady: noop,
    subscriberReconnectDelayMs: 5,
  });
  t.after(() => controller.stopSubscriberTracks());
  return { value, controller, browserSession, opened, delivered, requests };
}

function publishingTransport(t) {
  const fixture = transport(t);
  const { value, controller, browserSession } = fixture;
  value.session.role = "publisher";
  value.session.clientState = "publishing";
  value.session.response.endpoint = "https://relay.test/moq";
  const sent = [],
    closed = [],
    tracks = [];
  const connection = {
    closed: new Promise(() => {}),
    close() {
      closed.push("transport");
    },
  };
  const publisher = (name) => ({
    connection: { transport: connection },
    async send(object) {
      sent.push([name, object.header.priority]);
    },
    async publishTrack(track) {
      tracks.push([name, track]);
    },
    async close() {
      closed.push(name);
    },
  });
  const video = publisher("video"),
    audio = publisher("audio");
  browserSession.connectMedia = async () => ({ transport: connection });
  browserSession.openPublisher = async () => video;
  browserSession.openIndependentPublisher = async () => audio;
  let ready = 0;
  controller.options.markPublisherTracksReady = () => ready++;
  t.after(() => controller.close());
  return { ...fixture, video, audio, sent, closed, tracks, ready: () => ready };
}

test("publisher audio uses its own connection and both owners close on stop", async (t) => {
  const f = publishingTransport(t);
  await f.controller.connectPublisherTransport();
  assert.deepEqual(f.tracks, [
    ["video", "camera/main/video"],
    ["audio", "microphone/main/audio"],
  ]);
  assert.equal(f.ready(), 1);
  await f.controller.send({ header: { priority: "audio" } });
  await f.controller.send({ header: { priority: "video_keyframe" } });
  assert.deepEqual(f.sent, [
    ["audio", "audio"],
    ["video", "video_keyframe"],
  ]);
  await f.controller.close();
  assert.ok(f.closed.includes("audio"));
  assert.ok(f.closed.includes("video"));
  assert.ok(f.closed.includes("transport"));
});

test("stop during publisher audio setup closes the late owner without advertising tracks", async (t) => {
  const f = publishingTransport(t);
  let resolve;
  f.browserSession.openIndependentPublisher = () =>
    new Promise((accept) => {
      resolve = accept;
    });
  const pending = f.controller.connectPublisherTransport();
  await new Promise((accept) => setImmediate(accept));
  await f.controller.close();
  resolve(f.audio);
  await pending;
  assert.equal(f.ready(), 0);
  assert.equal(f.controller.audioPublisher, undefined);
  assert.ok(f.closed.includes("audio"));
  assert.ok(f.closed.includes("video"));
});

test("audio publication failure cleans up the partly established publisher", async (t) => {
  const f = publishingTransport(t);
  f.audio.publishTrack = async () => {
    throw new Error("audio rejected");
  };
  await assert.rejects(f.controller.connectPublisherTransport(), /audio rejected/);
  assert.equal(f.ready(), 0);
  assert.equal(f.controller.audioPublisher, undefined);
  assert.equal(f.controller.publisher, undefined);
  assert.equal(f.controller.connection, undefined);
  assert.ok(f.closed.includes("audio"));
  assert.ok(f.closed.includes("video"));
});

test("media transport reports unavailable stats and still emits an observation", () => {
  const state = { transport: { media: { statsSupport: "unknown" } } };
  const observations = [];
  const controller = new MediaTransportController({
    state: () => state,
    onStatsUpdated: (stats) => observations.push(stats),
    scheduleMetricsRender: () => {},
  });
  controller.connection = {};
  controller.updateStats();
  assert.equal(state.transport.media.statsSupport, "unavailable");
  assert.deepEqual(observations, [undefined]);
});

test("paired audio matches publisher namespace and can stop without stopping video", async (t) => {
  const { value, controller, opened, delivered } = transport(t);
  value.catalog.audioTracks = [
    { ...audioTrack, namespace: { ...namespace, publisher_id: "other" } },
  ];
  await controller.updateAudioSubscription();
  assert.equal(opened.length, 0);
  value.catalog.audioTracks.push(audioTrack);
  await controller.updateAudioSubscription();
  assert.equal(opened[0].track, audioTrack.track);
  opened[0].options.onObject(media(0));
  assert.equal(delivered.length, 1);
  value.catalog.audioTracks = [];
  await controller.updateAudioSubscription();
  assert.equal(opened[0].closed, true);
  assert.equal(value.session.clientState, "subscribing");
  opened[0].options.onObject(media(1));
  assert.equal(delivered.length, 1);
});

test("an active video subscriber does not take ownership of the audio heartbeat", async (t) => {
  const { value, controller, opened, delivered } = transport(t);
  let videoClosed = false;
  controller.subscriber = {
    subscribeTrack() {
      throw new Error("audio must own its subscription");
    },
    close() {
      videoClosed = true;
    },
  };
  value.catalog.audioTracks = [audioTrack];
  await controller.updateAudioSubscription();
  assert.equal(opened.length, 1);
  opened[0].options.onObject(media(0));
  const observedAt = controller.audio.audioReceivedAt;
  controller.audio.checkHealth(observedAt + 3999);
  await controller.updateAudioSubscription();
  assert.equal(opened.length, 1);
  assert.equal(value.catalog.pairedAudio, audioTrack.track);
  assert.equal(delivered.length, 1);
  value.catalog.audioTracks = [];
  await controller.updateAudioSubscription();
  assert.equal(opened[0].closed, true);
  assert.equal(videoClosed, false);
});

test("stopping during audio connection setup discards the late connection", async (t) => {
  const { value, controller, browserSession } = transport(t);
  value.catalog.audioTracks = [audioTrack];
  let resolve;
  const connection = {
    closed: false,
    close() {
      this.closed = true;
    },
  };
  browserSession.openIndependentSubscriber = () =>
    new Promise((accept) => {
      resolve = accept;
    });
  const pending = controller.updateAudioSubscription();
  controller.stopSubscriberTracks();
  resolve(connection);
  await pending;
  assert.equal(connection.closed, true);
  assert.equal(value.catalog.pairedAudio, undefined);
});

test("retiring a video connection cannot schedule a second reconnect", async (t) => {
  const { value, controller, browserSession } = transport(t);
  value.session.clientState = "connecting_media";
  value.session.response.endpoint = "https://relay.test/moq";
  const oldTransport = {
    close() {
      controller.handleTransportClosed(oldTransport, "retired");
    },
  };
  controller.connection = oldTransport;
  controller.subscriber = { close: noop };
  const replacement = { closed: new Promise(() => {}), close: noop };
  browserSession.connectMedia = async () => ({ transport: replacement });
  browserSession.openSubscriber = async () => ({
    subscribeTrack: async () => 0,
    fetchJoining: async () => {},
    close: noop,
  });
  await controller.connectSubscriberTransport();
  assert.equal(controller.connection, replacement);
  assert.equal(value.session.clientState, "connecting_media");
  assert.equal(controller.reconnectTimer, undefined);
});

test("a late audio connection cannot replace the owner of a newer subscription", async (t) => {
  const { value, controller, browserSession, opened } = transport(t);
  value.catalog.audioTracks = [audioTrack];
  let resolveOld;
  const open = browserSession.openIndependentSubscriber;
  browserSession.openIndependentSubscriber = () =>
    new Promise((resolve) => {
      resolveOld = resolve;
    });
  const pending = controller.updateAudioSubscription();
  controller.stopSubscriberTracks();
  browserSession.openIndependentSubscriber = open;
  await controller.updateAudioSubscription();
  const replacement = opened[0];
  const obsolete = {
    close() {
      this.closed = true;
    },
  };
  resolveOld(obsolete);
  await pending;
  assert.equal(obsolete.closed, true);
  assert.equal(replacement.closed, false);
  controller.stopSubscriberTracks();
  assert.equal(replacement.closed, true);
});

test("stats from a retired connection cannot replace the current observation", async (t) => {
  const { value, controller } = transport(t);
  let resolveStats;
  controller.connection = {
    getStats: () =>
      new Promise((resolve) => {
        resolveStats = resolve;
      }),
  };
  controller.updateStats();
  controller.connection = {};
  controller.updateStats();
  resolveStats({ bytesSent: 1000 });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(value.transport.media.stats, undefined);
  assert.equal(value.transport.media.statsSupport, "unavailable");
});

test("an obsolete audio close callback cannot stop its replacement subscription", async (t) => {
  const { value, controller, browserSession, opened, delivered } = transport(t);
  let closeOld;
  const originalOpen = browserSession.openIndependentSubscriber;
  browserSession.openIndependentSubscriber = async (options) => {
    const subscriber = await originalOpen(options);
    if (opened.length === 1)
      subscriber.connection.transport.closed = new Promise((resolve) => {
        closeOld = resolve;
      });
    return subscriber;
  };
  value.catalog.audioTracks = [audioTrack];
  await controller.updateAudioSubscription();
  value.catalog.audioTracks = [{ ...audioTrack, track: "microphone/second/audio" }];
  await controller.updateAudioSubscription();
  closeOld();
  await Promise.resolve();
  assert.equal(opened[0].closed, true);
  assert.equal(opened[1].closed, false);
  assert.equal(value.catalog.pairedAudio, "microphone/second/audio");
  opened[1].options.onObject(media(1));
  assert.equal(delivered.length, 1);
});
