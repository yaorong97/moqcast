# 兼容性与版本策略

最后更新：2026-09-18。

MoqCast 当前仍处于 `0.x` 阶段。协议版本是硬边界，不承诺旧 wire format 自动降级。

## 当前版本组合

| 层 | 当前值 | 兼容行为 |
|---|---|---|
| JSON protocol schema | `1` | 请求/响应和 WebSocket envelope 必须匹配 |
| MOQT transport profile | `draft-18` | 不与其他 draft 自动协商 |
| media protocol | `moqt` | 当前唯一值 |
| object format | `encoded-frame-v3` | v1/v2 payload 被拒绝 |
| application header | version `3`, 58 bytes | 大端字段布局，以媒体对象文档为准 |
| media token | `mct1` | Signaling/Relay secret 必须一致 |

JSON Schema 位于 `schemas/protocol/v1`，应用 payload registry 位于
`docs/protocol/media-object-v3.schema.json`。生成类型不是独立的兼容来源。

## 客户端能力

| 客户端 | 视频 | 音频 | 状态 |
|---|---|---|---|
| Web Demo | VP8 | Opus | Chrome/Edge 主链路已实现，真实环境持续验收 |
| Linux | VP8 或 H.264，取决于 GStreamer plugin/config | Opus | publish/watch 已实现，实机与 Web 长稳待验收 |
| Android | H.264 | Opus | arm64 首版已实现，真机互操作待验收 |
| iOS | 未实现 | 未实现 | 规划阶段 |

Signaling 会校验 capability 结构、尺寸、FPS、码率和协议版本，但不会证明客户端机器
实际拥有对应 codec。最终 codec 可用性仍由平台初始化和端到端互操作验证决定。

## 浏览器和系统

- Web 目标为支持 WebTransport、WebCodecs、Web Streams 和安全上下文的最新版
  Chrome/Edge；Safari/Firefox 不在当前验收范围；
- Linux release job 构建 Ubuntu 24.04 amd64 `.deb`；其他发行版和 arm64 可本地构建，
  但不属于当前发布制品保证；
- Android `minSdk=26`、`targetSdk=35`，当前 native ABI 为 `arm64-v8a`。

## 升级规则

### 不改变 schema version

- Rust 内部 DTO 从扁平结构重构为组合结构，但序列化字段不变；
- 增加内部模块、缓存或显式转换函数；
- 修改实现算法，不改变 wire 字段含义；
- 更新生成代码而生成结果无 contract 变化。

### 需要新 schema 或明确兼容策略

- 删除、重命名必填字段；
- 修改字段类型、单位、累计/窗口语义或枚举含义；
- 改变 WebSocket envelope；
- 让旧 validator 无法接受新消息。

### 需要提升 payload version

- 改变 58 字节头布局、字节序或字段单位；
- 改变 `payload_kind` 数值含义；
- 改变 codec payload 封装，例如 MCA1 header。

### 需要新的 MOQT profile

- 切换 IETF draft；
- 改变 request stream、Track Alias、subgroup、FETCH 或 OBJECT_DATAGRAM wire 语义；
- 启用当前 profile 明确不支持的 discovery、namespace subscription 或 relay forwarding。

## 发布与回滚

Signaling、Relay、Web 和 Admin 应使用同一 release tag。协议发生变化时，原生客户端也
应使用相同版本矩阵进行验证。当前没有跨 schema/payload 版本的滚动升级承诺：

1. 先在隔离环境生成 Schema 并运行 Rust/Web contract 测试；
2. 验证 Web、Linux、Android 需要支持的组合；
3. 同时升级服务端组件；
4. 完成真实 publish/subscribe smoke test；
5. 保留上一完整版本的四个镜像和客户端制品用于整体回滚。

第三方 MOQT draft-18 互操作尚未完成，因此“符合 profile”当前表示仓库内实现一致，
不表示已经获得外部实现兼容性证明。
