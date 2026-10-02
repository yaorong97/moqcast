# 协议制品

| 目录 | 来源与维护方式 |
|---|---|
| `protocol/v1/` | 从 `moqcast-core` 的 Rust DTO 和默认策略生成，提交版本管理，不手工修改 |
| `media/encoded-frame-v3.schema.json` | 手工维护的媒体对象字段与二进制 payload 布局描述，与 MOQT profile 和编解码实现同步修改 |

信令 Schema 的 `v1` 与媒体 payload 的 `v3` 是独立版本，不能互相替代。
生成器只覆盖 `protocol/v1/`；媒体 Schema 不属于信令 validator 的输入。

在仓库根目录执行 `npm ci`，再运行 `npm run generate:protocol`，生成链路为：

```text
crates/moqcast-core -> tools/protocol-schema -> schemas/protocol/v1
                                          -> packages/web-sdk/src/generated
```

`packages/web-sdk/src/generated/` 是被 Git 忽略的构建产物，不直接编辑或提交。
协议说明见 [信令协议](../docs/protocol/signaling.md)和 [MOQT profile](../docs/protocol/moqt-profile.md)。
