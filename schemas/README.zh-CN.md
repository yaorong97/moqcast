# 协议制品

[English](README.md) · **简体中文** · [文档导航](../docs/zh-CN/README.md)

| 目录 | 来源与维护方式 |
|---|---|
| [`protocol/v1/`](protocol/v1/) | 从 `moqcast-core` 的 Rust DTO 和默认策略，以及 `moqcast-transport` 的 MOQT 常量生成，提交版本管理，不手工修改 |
| `media/` | 预留给应用自定义 Schema 的目录，按需创建；MOQT codec 本身只定义 opaque bytes，不维护媒体 payload schema |

生成器只覆盖 `protocol/v1/`；应用 payload schema 不属于 MOQT codec 或信令 validator 的输入。

安装 Rust、Cargo 和符合[工作区要求](../package.json)的 Node.js 与 npm。在仓库根目录运行以下命令，检查生成结果。

```sh
npm ci
npm run generate:protocol
git diff -- schemas/protocol/v1 Cargo.lock
```

[生成脚本](../scripts/generate-web-protocol.sh)依次调用 [Rust 导出器](../tools/protocol-schema/src/main.rs)和 [Web SDK 生成器](../packages/web-sdk/scripts/generate-protocol.mjs)。

```text
crates/moqcast-core + crates/moqcast-transport
  -> tools/protocol-schema -> schemas/protocol/v1 -> packages/web-sdk/src/generated
```

只需根据已有 JSON 重新生成 SDK 时，在安装依赖后运行 `npm run generate:protocol --workspace @moqcast/web-sdk`。

`packages/web-sdk/src/generated/` 是被 Git 忽略的构建产物，不直接编辑或提交。
MOQT 的变长整数编号在 JSON 中保存为十进制字符串，生成 TypeScript 时转换为 `bigint` 常量。
协议说明见 [信令协议](../docs/zh-CN/protocol/signaling.md)和 [MOQT profile](../docs/zh-CN/protocol/moqt-profile.md)。
