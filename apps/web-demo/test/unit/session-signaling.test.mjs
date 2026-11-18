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
