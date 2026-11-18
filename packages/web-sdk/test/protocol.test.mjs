import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  DEFAULT_CONGESTION_POLICY,
  MoqCastBrowserClient,
  BrowserSignalingConnection,
  parseSessionResponse,
  parseRelayStatsResponse,
  parseServerSignalingMessage,
  validateCreateSessionResponse,
  validateRelayStatsResponse,
} from "@moqcast/web-sdk";

const namespace = { tenant_id: "demo", room_id: "room", publisher_id: "publisher" };
const track = { namespace, track: "camera/main/video", kind: "video", codec: "vp8", width: null };
const session = () => ({
  schema_version: 1,
  session_id: "test-session",
  endpoint: "https://relay.test/moq",
  namespace,
  token: "test-token",
  signaling_ticket: "test-ticket",
  media_certificate_hash: null,
  congestion_policy: { ...DEFAULT_CONGESTION_POLICY },
  selected: {
    transport: "webtransport",
    moq_draft: "draft-18",
    object_format: "opaque",
    video_codec: null,
  },
});
const relay = () =>
  JSON.parse(
    readFileSync(
      path.join(process.env.MOQCAST_WORKSPACE_ROOT, "tests/fixtures/relay-stats.json"),
      "utf8",
    ),
  );
const isProtocolError = (error) => error.code === "protocol";

function setGlobal(t, key, value) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, key);
  Object.defineProperty(globalThis, key, { configurable: true, writable: true, value });
  t.after(() => {
    if (descriptor) Object.defineProperty(globalThis, key, descriptor);
    else delete globalThis[key];
  });
}

test("session wire nulls become absent SDK values and missing profiles become an empty list", () => {
  const wire = session();
  wire.extension = { enabled: true };
  assert.equal(validateCreateSessionResponse(wire), true);
  const decoded = parseSessionResponse(wire);
  assert.equal(decoded.media_certificate_hash, undefined);
  assert.equal(decoded.selected.video_codec, undefined);
  assert.deepEqual(decoded.selected.allowed_video_profiles, []);
  assert.deepEqual(decoded.extension, { enabled: true });
  assert.equal(wire.media_certificate_hash, null);
  assert.equal(wire.selected.allowed_video_profiles, undefined);
  wire.selected.allowed_video_profiles = [
    { codec: "vp8", width: 1280, height: 720, fps: 30, bitrate_bps: 1_000_000 },
  ];
  assert.deepEqual(
    parseSessionResponse(wire).selected.allowed_video_profiles,
    wire.selected.allowed_video_profiles,
  );
});

test("session decoding rejects missing policy, incompatible versions and malformed fields", () => {
  for (const invalid of [
    { ...session(), schema_version: 2 },
    { ...session(), congestion_policy: undefined },
    { ...session(), namespace: { ...namespace, publisher_id: 123 } },
    { ...session(), selected: { ...session().selected, allowed_video_profiles: null } },
  ])
    assert.throws(() => parseSessionResponse(invalid), isProtocolError);
});

test("Relay SDK optional fields do not weaken validation of network statistics", () => {
  const wire = relay();
  wire.extension = "preserved";
  assert.equal(validateRelayStatsResponse(wire), true);
  assert.equal(parseRelayStatsResponse(wire).extension, "preserved");
  const incomplete = { ...wire };
  delete incomplete.track_stats;
  for (const invalid of [
    incomplete,
    { ...wire, schema_version: 2 },
    { ...wire, ingested_bytes: "100" },
  ]) {
    assert.throws(() => parseRelayStatsResponse(invalid), isProtocolError);
  }
});

test("all server event variants flatten their envelope and normalize optional nulls", () => {
  const messages = [
    { type: "room.snapshot", payload: { revision: 1, tracks: [track] } },
    { type: "track.published", payload: { revision: 2, track } },
    { type: "track.unpublished", payload: { revision: 3, track } },
    { type: "session.closed", payload: { session_id: "test-session", role: "publisher" } },
    {
      type: "video.keyframe.request",
      payload: { track: track.track, reason: "gap", publisher_id: null, requested_by: null },
    },
    {
      type: "publisher.adaptation.request",
      payload: {
        publisher_id: "publisher",
        track: track.track,
        target_state: "guarded",
        reason: "queue",
        source: "relay",
        sample_count: 2,
        bad_sample_count: 1,
        severe_sample_count: 0,
        max_score: 10,
        avg_score: 5,
      },
    },
  ];
  for (const message of messages) {
    const event = parseServerSignalingMessage({ schema_version: 1, ...message });
    assert.equal(event.type, message.type);
    assert.equal("payload" in event, false);
    assert.equal("schema_version" in event, false);
    if (event.track && typeof event.track === "object") assert.equal(event.track.width, undefined);
    if (event.type === "room.snapshot") assert.equal(event.tracks[0].width, undefined);
    if (event.type === "video.keyframe.request") assert.equal(event.publisher_id, undefined);
    if (event.type === "publisher.adaptation.request") assert.equal(event.target_state, "guarded");
  }
});

test("signaling validation rejects wrong directions and preserves the envelope discriminator", () => {
  const valid = {
    schema_version: 1,
    type: "session.closed",
    payload: { session_id: "session", role: "publisher" },
  };
  const result = parseServerSignalingMessage({
    ...valid,
    payload: { ...valid.payload, type: "room.snapshot", extra: 7 },
  });
  assert.equal(result.type, "session.closed");
  assert.equal(result.extra, 7);
  for (const invalid of [
    { ...valid, schema_version: 2 },
    { ...valid, type: "subscriber.qoe.report" },
    { ...valid, payload: { session_id: "session" } },
  ])
    assert.throws(() => parseServerSignalingMessage(invalid), isProtocolError);
});

test("HTTP session creation uses the normalized contract and supplies the request version", async (t) => {
  let requestBody;
  setGlobal(t, "fetch", async (_url, init) => {
    requestBody = JSON.parse(init.body);
    return { ok: true, json: async () => session() };
  });
  const client = new MoqCastBrowserClient({
    signalingBaseUrl: "https://signal.test",
    signalingWsUrl: "wss://signal.test/v1/ws",
  });
  const result = await client.createSession({
    role: "publisher",
    tenant_id: "demo",
    room_id: "room",
    user_id: "publisher",
    capabilities: {
      transports: ["webtransport"],
      moq_draft: "draft-18",
      object_formats: ["opaque"],
      media_protocols: ["moqt"],
      video_codecs: [],
      audio_codecs: [],
      tracks: [],
    },
  });
  assert.equal(requestBody.schema_version, 1);
  assert.deepEqual(result.selected.allowed_video_profiles, []);
  assert.equal(result.media_certificate_hash, undefined);
});

test("WebSocket delivery uses normalized events and reports invalid envelopes", async (t) => {
  const listeners = new Map(),
    events = [],
    errors = [];
  const socket = {
    addEventListener: (type, listener) => listeners.set(type, listener),
    close() {},
  };
  setGlobal(
    t,
    "ErrorEvent",
    class {
      constructor(type, options) {
        this.type = type;
        Object.assign(this, options);
      }
    },
  );
  const connection = new BrowserSignalingConnection(socket, parseSessionResponse(session()));
  connection.onEvent((event) => events.push(event));
  connection.onError((error) => errors.push(error));
  listeners.get("open")();
  await connection.ready;
  listeners.get("message")({
    data: JSON.stringify({
      schema_version: 1,
      type: "track.published",
      payload: { revision: 2, track },
    }),
  });
  assert.equal(events[0].track.width, undefined);
  listeners.get("message")({
    data: JSON.stringify({ schema_version: 2, type: "room.snapshot", payload: {} }),
  });
  assert.equal(events.length, 1);
  assert.equal(errors[0].error.code, "protocol");
});

test("signaling snapshot readiness follows the WebSocket handshake", async (t) => {
  const listeners = new Map();
  const socket = {
    addEventListener: (type, listener) => listeners.set(type, listener),
    close() {},
  };
  setGlobal(
    t,
    "ErrorEvent",
    class {
      constructor(type, options) {
        this.type = type;
        Object.assign(this, options);
      }
    },
  );
  const connection = new BrowserSignalingConnection(socket, parseSessionResponse(session()));
  let snapshotReady = false;
  void connection.snapshotReady.then(() => {
    snapshotReady = true;
  });
  listeners.get("open")();
  await connection.ready;
  await Promise.resolve();
  assert.equal(snapshotReady, false);
  listeners.get("message")({
    data: JSON.stringify({
      schema_version: 1,
      type: "room.snapshot",
      payload: { revision: 1, tracks: [] },
    }),
  });
  await connection.snapshotReady;
  assert.equal(snapshotReady, true);
});
