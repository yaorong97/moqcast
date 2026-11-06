import test from "node:test";
import { MediaWatchdog } from "../../src/media/media-watchdog.ts";
import assert from "node:assert/strict";

test("watchdog requests one keyframe, escalates without packets, and resets on progress", () => {
  const watchdog = new MediaWatchdog();
  watchdog.progress(100);
  assert.equal(watchdog.check(1599), undefined);
  assert.equal(watchdog.check(1600), "request_keyframe");
  assert.equal(watchdog.check(2000), undefined);
  assert.equal(watchdog.check(4100), "reconnect");
  watchdog.progress(4200);
  assert.equal(watchdog.check(5000), undefined);
});
