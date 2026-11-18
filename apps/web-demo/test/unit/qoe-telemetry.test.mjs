import test from "node:test";
import assert from "node:assert/strict";
import { QoeTelemetryController } from "../../src/observability/qoe-telemetry.ts";
import { createClientAppState } from "../../src/app/client-state.ts";

test("an already satisfied remote suggestion cannot reset uplink recovery", () => {
  const state = createClientAppState({
    videoProfile: "p180_emergency",
    videoDeltaTransportMode: "stream_first",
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
