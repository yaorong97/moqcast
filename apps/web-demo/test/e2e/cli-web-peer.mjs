// One browser peer in the Linux CLI cross-client smoke test.
import fs from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { chromium } from "playwright";
import { configurePage } from "../support/configure-page.mjs";

const [role, roomId, output, executablePath] = process.argv.slice(2);
const browser = await chromium.launch({
  executablePath,
  args: [
    "--use-fake-device-for-media-stream",
    "--use-fake-ui-for-media-stream",
    "--autoplay-policy=no-user-gesture-required",
  ],
});

try {
  const page = await browser.newPage({ permissions: ["camera", "microphone"] });
  page.on("pageerror", (error) => console.error(error));
  const snapshot = () => page.evaluate(() => window.MOQCAST_TEST.snapshot());
  const save = (file, data) => fs.writeFile(path.join(output, file), JSON.stringify(data, null, 2));
  try {
    await configurePage(page, "http://127.0.0.1:5173", {
      tenantId: "demo",
      roomId,
      userId: role === "publish" ? "linux_camera" : "web_viewer",
      targetPublisherId: "linux_camera",
      publishSource: "camera",
      signalingBaseUrl: "http://127.0.0.1:8080",
      signalingWsUrl: "ws://127.0.0.1:8080/v1/ws",
    });
    if (role === "publish") {
      await page.evaluate(() => window.MOQCAST_TEST.publish());
      // The driver closes stdin once the CLI has reported sustained reception.
      for await (const _ of process.stdin) {
        /* wait for EOF */
      }
    } else {
      await page.evaluate(() => window.MOQCAST_TEST.subscribe());
      await page.waitForFunction(() => {
        const s = window.MOQCAST_TEST.snapshot();
        return s.painted_frames > 0 && s.decoded_audio_frames > 0 && s.audio_rendered_frames > 0;
      });
      const samples = [await snapshot()];
      for (let i = 0; i < 3; i++) {
        await delay(1000);
        const current = await snapshot();
        const previous = samples.at(-1);
        samples.push(current);
        if (
          current.painted_frames <= previous.painted_frames ||
          current.decoded_audio_frames <= previous.decoded_audio_frames ||
          current.audio_rendered_frames <= previous.audio_rendered_frames ||
          current.decode_errors ||
          current.audio_decode_errors
        ) {
          throw new Error("browser playback stalled or reported decode errors");
        }
      }
      await save(
        "playback.json",
        samples.map((s) => ({
          first_frame_ms: s.first_frame_ms,
          painted_frames: s.painted_frames,
          decoded_audio_frames: s.decoded_audio_frames,
          audio_rendered_frames: s.audio_rendered_frames,
        })),
      );
    }
    await page.evaluate(() => window.MOQCAST_TEST.stop(true));
  } finally {
    await save("browser.json", await snapshot().catch((error) => ({ error: String(error) })));
  }
} finally {
  await browser.close();
}
