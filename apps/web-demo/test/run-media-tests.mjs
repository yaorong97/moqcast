import { build } from "esbuild";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { spawn } from "node:child_process";

const directory = await mkdtemp(path.join(tmpdir(), "moqcast-media-tests-"));
try {
  const outfile = path.join(directory, "media.test.mjs");
  await build({
    entryPoints: [fileURLToPath(new URL("./media-runtime.test.mjs", import.meta.url))],
    outfile,
    bundle: true,
    platform: "node",
    format: "esm",
    target: "node20",
    alias: { "@moqcast/web-sdk": fileURLToPath(new URL("../../../packages/web-sdk/src/index.ts", import.meta.url)) },
  });
  process.exitCode = await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["--test", outfile], { stdio: "inherit", env: {
      ...process.env,
      MOQCAST_TEST_WEB_ROOT: fileURLToPath(new URL("../", import.meta.url)),
      MOQCAST_WORKSPACE_ROOT: fileURLToPath(new URL("../../", import.meta.url)),
    } });
    child.on("error", reject);
    child.on("exit", (code) => resolve(code ?? 1));
  });
} finally {
  await rm(directory, { recursive: true, force: true });
}
