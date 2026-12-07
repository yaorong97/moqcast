import test from "node:test";
import assert from "node:assert/strict";
import { QoeTelemetryController } from "../../src/observability/qoe-telemetry.ts";
import { createClientAppState } from "../../src/app/client-state.ts";

test("an already satisfied remote suggestion cannot reset uplink recovery", () => {
  const state = createClientAppState({
    videoProfile: "p180_emergency",
    videoDeltaTransportMode: "stream_first",
    rateControlMode: "enforced",
  });
  state.session.role = "publisher";
  state.session.clientState = "publishing";
  state.session.response = { namespace: { publisher_id: "camera" } };
  state.adaptation.congestion.candidateState = "normal";
  state.adaptation.congestion.candidateSince = 100;
  let changes = 0;
  const controller = new QoeTelemetryController({
    state: () => state,
    desiredProfileForCongestion: () => "p180_emergency",
    applyVideoProfile: () => changes++,
    scheduleMetricsRender() {},
  });
  const event = {
    publisher_id: "camera",
    track: "camera/main/video",
    target_state: "guarded",
    reason: "receive_bitrate_low",
    source: "subscriber_qoe",
  };
  controller.handleAdaptationRequest(event);
  controller.handleAdaptationRequest(event);
  assert.equal(changes, 0);
  assert.equal(state.adaptation.congestion.candidateState, "normal");
  assert.equal(state.adaptation.congestion.candidateSince, 100);
  assert.equal(state.telemetry.qoe.adaptationRequestsReceived, 0);
});

for (const mode of ["off", "shadow", "enforced"]) {
  test(`${mode} receives Relay pressure and leaves bitrate decisions to the publisher`, () => {
    const state = createClientAppState({
      videoProfile: "p720_mid",
      videoDeltaTransportMode: "stream_first",
      rateControlMode: mode,
    });
    state.session.role = "publisher";
    state.session.clientState = "publishing";
    state.session.response = {
      namespace: { publisher_id: "camera" },
      selected: {
        allowed_video_profiles: [
          { codec: "h264", width: 1280, height: 720, fps: 30, bitrate_bps: 1_000_000 },
        ],
      },
    };
    let changes = 0;
    const controller = new QoeTelemetryController({
      state: () => state,
      desiredProfileForCongestion: () => "p180_emergency",
      hasVideoEncoder: () => true,
      applyVideoProfile: () => changes++,
      shedSevereCongestion() {},
      congestionLabel: (state) => state,
      log() {},
      scheduleMetricsRender() {},
    });
    controller.handleAdaptationRequest({
      publisher_id: "camera",
      track: "camera/main/video",
      target_state: "severe",
      reason: "relay_queue_pressure",
      source: "relay_pressure",
    });
    assert.equal(state.telemetry.qoe.adaptationRequestsReceived, 1);
    assert.equal(state.telemetry.remote.congestionState, "severe");
    assert.equal(state.telemetry.remote.congestionSource, "relay_pressure");
    assert.equal(changes, mode === "enforced" ? 1 : 0);
    assert.equal(
      state.adaptation.congestion.candidateState,
      mode === "enforced" ? "severe" : undefined,
    );
  });
}
