import Ajv2020 from "ajv/dist/2020.js";
import standaloneCode from "ajv/dist/standalone/index.js";
import { compile } from "json-schema-to-typescript";
import { promises as fs } from "fs";
import path from "path";
import { fileURLToPath } from "url";

const packageRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const workspaceRoot = path.resolve(packageRoot, "../..");
const schemaRoot = path.join(workspaceRoot, "schemas/protocol/v1");
const outputRoot = path.join(packageRoot, "src/generated");

const contracts = [
  ["create-session-request.schema.json", "CreateSessionRequest", "create-session-request.ts"],
  ["create-session-response.schema.json", "CreateSessionResponse", "create-session-response.ts"],
  ["client-signaling-message.schema.json", "ClientSignalingMessage", "client-signaling-message.ts"],
  ["server-signaling-message.schema.json", "ServerSignalingMessage", "server-signaling-message.ts"],
  ["relay-stats-response.schema.json", "RelayStatsResponse", "relay-stats-response.ts"],
];

function stripRustFormats(value) {
  if (Array.isArray(value)) return value.map(stripRustFormats);
  if (!value || typeof value !== "object") return value;
  const result = { ...value };
  delete result.format;
  for (const [key, child] of Object.entries(result)) result[key] = stripRustFormats(child);
  return result;
}

async function writeMoqtConstants() {
  const groups = JSON.parse(
    await fs.readFile(path.join(schemaRoot, "moqt-constants.json"), "utf8"),
  );
  const exports = Object.entries(groups).map(([group, constants]) => {
    const entries = Object.entries(constants).map(([name, value]) => {
      if (typeof value === "string" && /^[0-9]+$/.test(value)) {
        return `  ${name}: ${BigInt(value)}n,`;
      }
      if (Number.isSafeInteger(value) && value >= 0) {
        return `  ${name}: ${value},`;
      }
      throw new Error(`Invalid MOQT constant ${group}.${name}`);
    });
    return `export const ${group} = {\n${entries.join("\n")}\n} as const;`;
  });
  await fs.writeFile(
    path.join(outputRoot, "moqt-constants.ts"),
    `// Generated from moqcast-transport constants. Do not edit.\n${exports.join("\n\n")}\n`,
  );
}

async function main() {
  await fs.rm(outputRoot, { recursive: true, force: true });
  await fs.mkdir(outputRoot, { recursive: true });

  const { schema_version: schemaVersion } = JSON.parse(
    await fs.readFile(path.join(schemaRoot, "protocol-metadata.json"), "utf8"),
  );
  if (!Number.isInteger(schemaVersion)) {
    throw new Error("protocol metadata must contain an integer schema_version");
  }

  const schemas = [];
  for (const [schemaFile, typeName, outputFile] of contracts) {
    const schema = stripRustFormats(
      JSON.parse(await fs.readFile(path.join(schemaRoot, schemaFile), "utf8")),
    );
    schema.$id = `https://moqcast.dev/protocol/v1/${schemaFile}`;
    schema.title = typeName;
    schemas.push([schema, typeName]);
    const source = await compile(schema, typeName, {
      additionalProperties: false,
      bannerComment: "// Generated from Rust protocol definitions. Do not edit.\n",
      enableConstEnums: false,
      unknownAny: true,
    });
    await fs.writeFile(path.join(outputRoot, outputFile), source);
  }

  const ajv = new Ajv2020({
    schemas: schemas.map(([schema]) => schema),
    code: { esm: true, source: true },
    strict: false,
  });
  const validatorExports = Object.fromEntries(
    schemas.map(([schema, typeName]) => [`validate${typeName}`, schema.$id]),
  );
  await fs.writeFile(
    path.join(outputRoot, "validators.js"),
    `${standaloneCode(ajv, validatorExports)}\n`,
  );
  await fs.writeFile(
    path.join(outputRoot, "validators.d.ts"),
    `${schemas
      .map(
        ([, typeName]) =>
          `export function validate${typeName}(value: unknown): value is import("./index").${typeName};`,
      )
      .join("\n")}\n`,
  );

  const congestionPolicy = JSON.parse(
    await fs.readFile(path.join(schemaRoot, "congestion-policy.default.json"), "utf8"),
  );

  await fs.writeFile(
    path.join(outputRoot, "defaults.ts"),
    `// Generated from Rust protocol defaults. Do not edit.\nexport const PROTOCOL_SCHEMA_VERSION = ${schemaVersion} as const;\nexport const GENERATED_CONGESTION_POLICY = ${JSON.stringify(congestionPolicy, null, 2)} as const;\n`,
  );
  await writeMoqtConstants();

  await fs.writeFile(
    path.join(outputRoot, "index.ts"),
    `// Generated protocol exports. Do not edit.\nexport type { CreateSessionRequest } from "./create-session-request";\nexport type { CreateSessionResponse } from "./create-session-response";\nexport type { ClientSignalingMessage } from "./client-signaling-message";\nexport type { ServerSignalingMessage } from "./server-signaling-message";\nexport type { RelayStatsResponse } from "./relay-stats-response";\nexport { GENERATED_CONGESTION_POLICY, PROTOCOL_SCHEMA_VERSION } from "./defaults";\n`,
  );
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
