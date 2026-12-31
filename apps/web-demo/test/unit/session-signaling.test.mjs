import test from "node:test";
import { createClientAppState } from "../../src/app/client-state.ts";
import { SessionSignalingController } from "../../src/session/session-signaling-controller.ts";
import assert from "node:assert/strict";

function state() {
  return createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
}

const noop = () => {};

const namespace = { tenant_id: "test", room_id: "room", publisher_id: "publisher" };

const audioTrack = { namespace, track: "microphone/main/audio", kind: "audio", codec: "opus" };

function publisher(limits, overrides = {}) {
  const value = state();
  let closed = 0;
  const config = {
    tenantId: namespace.tenant_id,
    roomId: namespace.room_id,
    userId: namespace.publisher_id,
    videoProfile: "p720_mid",
    videoWidth: 1280,
    videoHeight: 720,
    videoFps: 30,
    videoBitrateKbps: 1000,
    ...overrides,
  };
  const session = {
    selected: { media_protocol: "moqt", allowed_video_profiles: limits },
  };
  const controller = new SessionSignalingController({
    state: () => value,
    config: () => config,
    browserClient: () => ({
      async openSession() {
        return {
          session,
          async close() {
            closed++;
          },
        };
      },
    }),
    render: noop,
    log: noop,
  });
  let socketOpened = false;
  controller.connectSignalingSocket = () => {
    socketOpened = true;
  };
  return { controller, value, closed: () => closed, socketOpened: () => socketOpened };
}

const ceiling = { codec: "h264", width: 1280, height: 720, fps: 15, bitrate_bps: 400_000 };

test("publisher falls back when its configured video profile exceeds the server ceiling", async () => {
  const { controller, value } = publisher([ceiling]);
  await controller.createSession("publisher");
  assert.equal(value.adaptation.profile.current, "p720_floor");
  assert.equal(value.adaptation.profile.useConfiguredSettings, false);
});

test("publisher keeps a permitted custom profile even when no preset fits", async () => {
  const limits = [{ codec: "h264", width: 400, height: 300, fps: 10, bitrate_bps: 150_000 }];
  const { controller, value } = publisher(limits, {
    videoWidth: 400,
    videoHeight: 300,
    videoFps: 10,
    videoBitrateKbps: 150,
  });
  await controller.createSession("publisher");
  assert.equal(value.adaptation.profile.useConfiguredSettings, true);
  assert.equal(value.adaptation.profile.negotiatedInitial.bitrateBps, 150_000);
});

test("publisher rejects an empty video allowlist and closes the unused session", async () => {
  const { controller, value, closed, socketOpened } = publisher([]);
  await assert.rejects(
    controller.createSession("publisher"),
    /no compatible H\.264 video profiles/,
  );
  assert.equal(closed(), 1);
  assert.equal(socketOpened(), false);
  assert.equal(value.session.response, undefined);
});

test("catalog keeps audio separately and reacts to late audio publication/removal", () => {
  const value = state();
  let changes = 0;
  const controller = new SessionSignalingController({
    state: () => value,
    onAudioTracksChanged: () => changes++,
    render: noop,
    config: () => ({ targetPublisherId: "publisher" }),
  });
  controller.handleSignalingEvent({ type: "track.published", track: audioTrack });
  assert.equal(value.catalog.audioTracks.length, 1);
  assert.equal(value.catalog.videoTracks.length, 0);
  controller.handleSignalingEvent({ type: "track.unpublished", track: audioTrack });
  assert.equal(value.catalog.audioTracks.length, 0);
  assert.equal(changes, 2);
});

test("only the active publisher's camera keyframe requests reach video adaptation", () => {
  const value = state();
  const reasons = [];
  const controller = new SessionSignalingController({
    state: () => value,
    onKeyframeRequest: (reason) => reasons.push(reason),
    scheduleMetricsRender: noop,
    log: noop,
  });
  const request = {
    type: "video.keyframe.request",
    track: "camera/main/video",
    reason: "sequence_gap",
  };
  controller.handleSignalingEvent(request);
  value.session.clientState = "publishing";
  controller.handleSignalingEvent({ ...request, track: "screen/main/video" });
  controller.handleSignalingEvent(request);
  assert.deepEqual(reasons, ["sequence_gap"]);
});
