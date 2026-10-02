import { build } from "esbuild";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { spawn } from "node:child_process";

const repoRoot = fileURLToPath(new URL("../../", import.meta.url));
const [packageDirectory, ...selectedTests] = process.argv.slice(2);
if (!packageDirectory)
  throw new Error(
    "Usage: run-web-tests.mjs <package-directory> [test files...]",
  );
const testRoot = path.join(repoRoot, packageDirectory, "test");
const tests = selectedTests.length
  ? selectedTests
  : (await readdir(testRoot))
      .filter((name) => name.endsWith(".test.mjs"))
      .sort();
if (!tests.length) throw new Error(`No tests found in ${testRoot}`);
const directory = await mkdtemp(path.join(tmpdir(), "moqcast-web-tests-"));
try {
  await build({
    entryPoints: tests.map((name) => path.join(testRoot, name)),
    outdir: directory,
    bundle: true,
    outExtension: { ".js": ".mjs" },
    platform: "node",
    format: "esm",
    target: "node20",
  });
  process.exitCode = await new Promise((resolve, reject) => {
    const child = spawn(
      process.execPath,
      ["--test", ...tests.map((name) => path.join(directory, name))],
      {
        stdio: "inherit",
        env: {
          ...process.env,
          MOQCAST_TEST_WEB_ROOT: path.join(repoRoot, "apps/web-demo"),
          MOQCAST_WORKSPACE_ROOT: repoRoot,
        },
      },
    );
    child.on("error", reject);
    child.on("exit", (code) => resolve(code ?? 1));
  });
} finally {
  await rm(directory, { recursive: true, force: true });
}
