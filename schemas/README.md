# 协议制品

| 目录 | 来源与维护方式 |
|---|---|
| `protocol/v1/` | 从 `moqcast-core` 的 Rust DTO 和默认策略生成，提交版本管理，不手工修改 |
| `media/` | 保留应用自定义 schema 的位置；MOQT codec 本身只定义 opaque bytes，不维护媒体 payload schema |

生成器只覆盖 `protocol/v1/`；应用 payload schema 不属于 MOQT codec 或信令 validator 的输入。

在仓库根目录执行 `npm ci`，再运行 `npm run generate:protocol`，生成链路为：

```text
crates/moqcast-core -> tools/protocol-schema -> schemas/protocol/v1
                                          -> packages/web-sdk/src/generated
```

`packages/web-sdk/src/generated/` 是被 Git 忽略的构建产物，不直接编辑或提交。
协议说明见 [信令协议](../docs/protocol/signaling.md)和 [MOQT profile](../docs/protocol/moqt-profile.md)。
