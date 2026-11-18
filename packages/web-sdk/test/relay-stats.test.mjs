import test from "node:test";
import assert from "node:assert/strict";
import { relayPublisherIngestedBytes, deriveRelayPublisherIngressRate } from "@moqcast/web-sdk";

test("Relay ingress estimates publisher goodput from monotonic track counters", () => {
  const namespace = { tenant_id: "demo", room_id: "room", publisher_id: "publisher" };
  const stats = {
    track_stats: [
      {
        namespace: "tenant/demo/room/room/publisher/publisher",
        track: "camera/main/video",
        ingested_bytes: 8_000,
      },
      {
        namespace: "tenant/demo/room/room/publisher/publisher",
        track: "microphone/main/audio",
        ingested_bytes: 2_000,
      },
    ],
  };
  assert.equal(relayPublisherIngestedBytes(stats, namespace), 10_000);
  const rate = deriveRelayPublisherIngressRate(
    { timestamp: 2_000, senderBytes: 110_000, relayIngestedBytes: 88_000 },
    { timestamp: 1_000, senderBytes: 10_000, relayIngestedBytes: 10_000 },
  );
  assert.equal(rate?.sendRateKbps, 800);
  assert.equal(rate?.acknowledgedGoodputKbps, 624);
  assert.equal(rate?.atSendCapacity, true);
  assert.equal(rate?.deliveryDeficitBytes, 22_000);
});
