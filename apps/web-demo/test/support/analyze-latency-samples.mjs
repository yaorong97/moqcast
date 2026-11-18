import fs from "node:fs/promises";
import path from "node:path";
import process from "node:process";
import { summarizeSamples } from "./latency-metrics.mjs";

const input = process.argv[2];
if (!input) {
  process.stderr.write(
    "usage: node test/support/analyze-latency-samples.mjs <paint-samples.jsonl>\n",
  );
  process.exit(2);
}

const text = await fs.readFile(input, "utf8");
const samples = text
  .split(/\r?\n/)
  .filter(Boolean)
  .map((line, index) => {
    try {
      return JSON.parse(line);
    } catch (error) {
      throw new Error(`${input}:${index + 1}: JSON 解析失败：${error}`, { cause: error });
    }
  });
const phases = Object.groupBy
  ? Object.groupBy(samples, (sample) => sample.phase ?? "unlabeled")
  : samples.reduce((groups, sample) => {
      const phase = sample.phase ?? "unlabeled";
      (groups[phase] ??= []).push(sample);
      return groups;
    }, {});
const report = {
  version: 2,
  protocol: "opaque",
  generated_at: new Date().toISOString(),
  input: path.resolve(input),
  total_samples: samples.length,
  phases: Object.fromEntries(
    Object.entries(phases).map(([phase, values]) => [phase, summarizeSamples(values)]),
  ),
};
process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
