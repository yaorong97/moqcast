import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { createClientAppState } from "../../src/app/client-state.ts";
import { RelayStatsController } from "../../src/observability/relay-stats.ts";

function harness(t) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, "fetch");
  t.after(() => Object.defineProperty(globalThis, "fetch", descriptor));
  const state = createClientAppState({
    videoProfile: "p720_mid",
    videoDeltaTransportMode: "stream_first",
  });
  const observations = [];
  let url = "https://relay.test/stats",
    renders = 0;
  const controller = new RelayStatsController({
    state: () => state.relayStats,
    url: () => url,
    render: () => renders++,
    onStatsUpdated: (stats) => observations.push(stats),
  });
  const fixture = JSON.parse(
    readFileSync(
      path.join(process.env.MOQCAST_WORKSPACE_ROOT, "tests/fixtures/relay-stats.json"),
      "utf8",
    ),
  );
  return {
    state,
    controller,
    observations,
    fixture,
    setUrl: (value) => (url = value),
    renders: () => renders,
  };
}

test("Relay observations are independent of catalog and session state", async (t) => {
  const h = harness(t);
  const catalog = structuredClone(h.state.catalog),
    session = structuredClone(h.state.session);
  globalThis.fetch = async () => ({ ok: true, json: async () => h.fixture });
  await h.controller.fetch();
  assert.deepEqual(h.state.relayStats.snapshot, h.fixture);
  assert.deepEqual(h.observations, [h.fixture]);
  assert.deepEqual(h.state.catalog, catalog);
  assert.deepEqual(h.state.session, session);
  assert.equal(h.renders(), 1);
});

test("statistics failures retain the last snapshot and a later valid response clears the error", async (t) => {
  const h = harness(t);
  globalThis.fetch = async () => ({ ok: true, json: async () => h.fixture });
  await h.controller.fetch();
  globalThis.fetch = async () => ({ ok: false, status: 503 });
  await h.controller.fetch();
  assert.match(h.state.relayStats.error, /503/);
  globalThis.fetch = async () => ({
    ok: true,
    json: async () => ({ ...h.fixture, schema_version: 2 }),
  });
  await h.controller.fetch();
  assert.match(h.state.relayStats.error, /protocol/);
  assert.deepEqual(h.state.relayStats.snapshot, h.fixture);
  assert.equal(h.observations.length, 1);
  globalThis.fetch = async () => ({
    ok: true,
    json: async () => ({ ...h.fixture, ingested_bytes: 100 }),
  });
  await h.controller.fetch();
  assert.equal(h.state.relayStats.error, undefined);
  assert.equal(h.state.relayStats.snapshot.ingested_bytes, 100);
  assert.equal(h.observations.length, 2);
});

test("removing the stats URL clears only observation state and makes no request", async (t) => {
  const h = harness(t);
  h.state.relayStats.snapshot = h.fixture;
  h.state.relayStats.error = "previous failure";
  h.setUrl("");
  globalThis.fetch = async () => {
    assert.fail("must not fetch without a URL");
  };
  await h.controller.fetch();
  assert.equal(h.state.relayStats.snapshot, undefined);
  assert.equal(h.state.relayStats.error, undefined);
  assert.equal(h.observations.length, 0);
  assert.equal(h.renders(), 1);
});
