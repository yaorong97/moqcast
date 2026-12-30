# Protocol schemas

**English** · [Simplified Chinese](README.zh-CN.md) · [Documentation](../docs/README.md)

MoqCast defines the signaling and relay statistics formats in Rust. The [Web SDK](../packages/web-sdk/README.md) uses the generated JSON files to build TypeScript types, runtime validators and protocol constants.

## What to edit and commit

| Location | How to maintain it |
| --- | --- |
| [Core protocol types](../crates/moqcast-core/src/protocol) and [transport code](../crates/moqcast-transport/src) | Edit the Rust definitions, defaults or MOQT constants here. |
| [`protocol/v1/`](protocol/v1/) | Regenerate and commit the JSON files with the corresponding Rust changes. |
| `packages/web-sdk/src/generated/` | The SDK generator recreates this directory. Git ignores the output. |
| `schemas/media/` | Reserved for application-defined payload schemas. Create it only if needed. MOQT treats payloads as opaque bytes. |

## Regenerate the protocol

Use Rust, Cargo, npm and a [supported Node.js version](../package.json). Run these commands from the repository root.

```sh
npm ci
npm run generate:protocol
git diff -- schemas/protocol/v1 Cargo.lock
```

The [generation script](../scripts/generate-web-protocol.sh) runs two steps.

1. The [Rust exporter](../tools/protocol-schema/src/main.rs) writes schemas for session requests and responses, client and server signaling messages, and relay statistics. It also exports the schema version, default congestion policy and MOQT constants.
2. The [SDK generator](../packages/web-sdk/scripts/generate-protocol.mjs) reads those files and writes the browser bindings. MOQT variable-length integer identifiers are stored as decimal strings in JSON and become TypeScript `bigint` constants.

If the checked-in JSON is already current, regenerate just the SDK after installing dependencies.

```sh
npm run generate:protocol --workspace @moqcast/web-sdk
npm run build --workspace @moqcast/web-sdk
```

Review any changes to the generated JSON and lockfile before committing. The [CI checks](../scripts/ci/check.sh) regenerate the protocol and check for differences under `schemas/` and in `Cargo.lock`.

For protocol details, see the [signaling reference](../docs/zh-CN/protocol/signaling.md) and [MOQT profile](../docs/zh-CN/protocol/moqt-profile.md) in Simplified Chinese.
