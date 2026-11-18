import test from "node:test";
import { setClientState } from "../../src/app/client-lifecycle.ts";
import assert from "node:assert/strict";

test("client lifecycle applies expected transitions and reports unexpected transitions", (t) => {
  const state = { session: { clientState: "idle" } };
  const warnings = [];
  const originalWarn = console.warn;
  console.warn = (message) => warnings.push(message);
  t.after(() => {
    console.warn = originalWarn;
  });

  setClientState(state, "signaling");
  setClientState(state, "publishing");

  assert.equal(state.session.clientState, "publishing");
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /signaling -> publishing/);
});
