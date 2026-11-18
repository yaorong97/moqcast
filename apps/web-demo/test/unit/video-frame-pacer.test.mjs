import test from "node:test";
import { VideoFramePacer } from "../../src/media/video-frame-pacer.ts";
import assert from "node:assert/strict";

for (const targetFps of [15, 24, 30]) {
  test(`30fps capture actually submits ${targetFps}fps to the encoder`, () => {
    const pacer = new VideoFramePacer();
    const encoded = Array.from({ length: 300 }, (_, index) =>
      Math.round((index * 1_000_000) / 30),
    ).filter((timestamp) => pacer.shouldEncode(timestamp, targetFps));
    assert.equal(encoded.length, targetFps * 10);
  });
}

test("frame pacing responds immediately to keyframe requests and profile changes", () => {
  const pacer = new VideoFramePacer();
  assert.equal(pacer.shouldEncode(0, 15), true);
  assert.equal(pacer.shouldEncode(33_333, 15), false);
  assert.equal(pacer.shouldEncode(33_333, 15, true), true);
  assert.equal(pacer.shouldEncode(66_666, 30), true);
  assert.equal(pacer.shouldEncode(0, 30), true); // source timestamp restarts
  assert.equal(pacer.shouldEncode(10_000_000, 30), true);
  assert.equal(pacer.shouldEncode(10_001_000, 30), false); // no catch-up burst
});
