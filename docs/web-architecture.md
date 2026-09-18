# MoqCast Web 架构

本文档描述当前 Web 端实现，覆盖 `packages/web-sdk`、`apps/web-demo`，以及为 Web 生成协议代码的工具链。

Web 端遵循三层边界：

- Rust 定义 wire contract，并导出带版本的 JSON Schema。
- `packages/web-sdk` 实现可复用的信令、WebTransport、MOQT、协议校验和浏览器平台能力。
- `apps/web-demo` 负责设备、WebCodecs、媒体策略、页面状态、展示和自动化测试入口。

Relay、信令服务和 native client 不在本文档展开，只描述它们与 Web 端相接的协议边界。

## 总体结构

```text
moqcast-core protocol DTO
  -> tools/protocol-schema
  -> schemas/protocol/v1
  -> packages/web-sdk/scripts/generate-protocol.mjs
  -> packages/web-sdk/src/generated
  -> web-sdk runtime/type exports
  -> web-demo controllers
```

运行时的主要依赖方向为：

```text
main.ts
  -> ClientAppState
  -> UI / Session / Media / Telemetry controllers
  -> @moqcast/web-sdk
  -> Signaling HTTP + WebSocket / WebTransport + MOQT
```

`web-demo` 可以依赖 `web-sdk`，`web-sdk` 不理解 Demo 的 DOM、表单、视频档位或测试桥。

## 协议来源与生成

Rust 是 Web wire contract 的唯一源定义。协议包括：

- session request/response；
- client/server signaling envelope 和事件 payload；
- track catalog；
- subscriber QoE 和 publisher telemetry；
- Relay stats；
- congestion policy 默认值和 `schema_version`。

协议生成分两步：

1. `tools/protocol-schema` 读取 `moqcast-core` DTO，生成 `schemas/protocol/v1/*.json`。
2. `packages/web-sdk/scripts/generate-protocol.mjs` 根据 Schema 生成 TypeScript 类型、Ajv standalone validators、协议版本常量和 congestion policy 默认值。

统一入口为：

```bash
npm --prefix packages/web-sdk ci
./scripts/generate-web-protocol.sh
```

版本管理规则：

- `schemas/protocol/v1` 是可审查、可供纯 Node/Docker 构建消费的协议制品，需要提交。
- `packages/web-sdk/src/generated` 是本地构建产物，不提交。
- `packages/web-sdk/package-lock.json` 固定生成工具依赖，需要提交。

session REST、signaling WebSocket 和 Relay `/stats` 契约都要求 `schema_version: 1`。WebSocket wire envelope 为：

```json
{
  "schema_version": 1,
  "type": "subscriber.qoe.report",
  "payload": {}
}
```

`BrowserSignalingConnection` 在 SDK 边界校验 envelope，然后向 Demo 暴露便于消费的 `{ type, ...payload }` 事件。Demo 发出的扁平事件也由 SDK 包装成版本化 envelope。

## packages/web-sdk

`packages/web-sdk/src/index.ts` 是公开入口。当前 Web Demo 通过 Vite alias 和 TypeScript paths 直接引用该源码入口，没有独立的 SDK `dist` 构建阶段。

### `client.ts`

负责浏览器公开 API、session 生命周期、信令和媒体连接：

- `MoqCastBrowserClient`：创建 session、校验 session response、构造 session WebSocket。
- `MoqCastBrowserSession`：持有一个逻辑 session，懒加载 signaling/media connection，并提供幂等关闭。
- `BrowserSignalingConnection`：管理 WebSocket ready/close/error，校验 server event，包装 client event。
- `BrowserMediaConnection`：持有一个 WebTransport 和 MOQT control session。
- `BrowserPublisher`：执行 `PUBLISH`，管理 track alias，发送 datagram/subgroup stream，并管理可靠 track writer。
- `BrowserSubscriber`：执行 `SUBSCRIBE`/joining FETCH，统一输出 datagram、subgroup 和 fetch object。
- `MoqCastClientError`：把 configuration、network、HTTP、protocol 和 closed 错误归一化。

`congestion_policy` 是 session response 必填字段。`DEFAULT_CONGESTION_POLICY` 来自 Rust 生成值，作为 SDK 的具名导出和测试输入存在；Demo 运行时不再用它兼容缺失的服务端字段。

### `generated/`

包含生成的协议类型和运行时文件：

- session request/response 类型；
- client/server signaling message 类型；
- Relay stats response 类型；
- Ajv standalone validators；
- `PROTOCOL_SCHEMA_VERSION`；
- `GENERATED_CONGESTION_POLICY`。

JSON 边界使用生成 validator。`client.ts`、`relay-stats.ts` 中仍保留面向 SDK 使用者的领域友好类型；生成类型以 `Protocol*` 别名从 `index.ts` 导出，用于核对原始 wire contract。

### `moqt.ts`

负责 MOQT wire 编解码：

- varint 和 setup/control message；
- publish、subscribe、fetch helper；
- subgroup stream 和 object datagram；
- application payload header；
- WebTransport certificate hash options。

Demo 不直接解析或构造 MOQT control frame。

### `media-protocol.ts`

负责应用媒体协议常量和对象元数据映射，包括 MOQT draft、application payload format、`ObjectPriority`、`PayloadKind` 及其 wire 编码。

### `media-utils.ts`

提供浏览器与媒体通用 helper：

- WebCodecs 音频 payload 编解码；
- capture/receive latency 和墙钟时间戳；
- namespace path 和媒体对象调试摘要；
- Network Information API 快照；
- WebTransport stats 归一化。

### `relay-stats.ts`

提供 Relay `/stats` 的 SDK 类型和 `relayPressureForTrack()`。Demo 在 JSON 边界先使用生成 validator，再用该模块完成 track/subscriber 压力归一化。

## apps/web-demo

Web Demo 是一个 composition-root 风格的单页应用。状态存放在一个 `ClientAppState` 中，业务行为分散到 controller；`main.ts` 负责实例化、依赖注入和跨 controller 接线。

### 状态模型

`client-state.ts` 组合以下状态切片：

| 状态切片 | 所有者 |
| --- | --- |
| `session`、`catalog` | `session-signaling-controller.ts` |
| `capture` | `media-capture.ts` |
| `codec` | `media-codecs.ts` |
| `audio` | `audio-playback.ts` |
| `video` | `video-renderer.ts` |
| `transport` | `media-transport-controller.ts` |
| `publisherSend`、`adaptation` | `publisher-send-controller.ts` |
| `telemetry` | `qoe-telemetry.ts` |
| `counters` | `metrics.ts` |
| `view` | `ui-renderer.ts` |

状态切片创建函数与其行为模块放在一起，`createClientAppState()` 只负责组合初始值。

`client-lifecycle.ts` 定义顶层状态机：

```text
idle -> signaling -> connecting_media -> publishing/subscribing
                                      -> reconnecting
任意活动状态 -> failed/closed
```

所有顶层状态写入通过 `setClientState()`，异常迁移会记录 warning，但允许 teardown/reconnect 的异步竞态完成。

### `main.ts`

`main.ts` 当前是 composition root，而不是具体媒体逻辑的所有者。它负责：

- 创建唯一 `ClientAppState`；
- 实例化 config、capture、codec、transport、signaling、send、telemetry、UI 等 controller；
- 用回调连接 controller，避免模块直接相互导入实例；
- 安装 `window.MOQCAST_TEST`；
- 启动周期 scheduler；
- 在 `pagehide`/`beforeunload` 触发同步 teardown。

少量跨模块策略仍在入口中，例如服务端视频 profile 上限应用、日志汇总和派生指标触发。

### Session 与信令

`session-signaling-controller.ts` 负责：

- 构造 publisher/subscriber capabilities 并创建 session；
- 持有 `MoqCastBrowserSession` 和 Demo `SignalingChannel`；
- 消费 room snapshot、track publish/unpublish、keyframe request 和 adaptation request；
- 发布 track catalog、发送 keyframe/QoE/telemetry 事件；
- subscriber 首次发现 track 后，按目标 publisher 重新绑定 session；
- 拉取 Relay stats，并在写入状态前执行生成 validator。

`signaling-channel.ts` 是 SDK `BrowserSignalingConnection` 的轻量事件适配器，只负责 ready/event/close/error 接线和发送状态判断。

### 媒体生命周期

`media-pipeline-controller.ts` 是发布、观看和停止流程的上层协调器：

- `publish()`：必要时停止旧会话、确保本地预览、创建 publisher session、连接媒体、启动音视频 encoder。
- `subscribe()`：清理接收指标、解锁音频、创建并绑定 subscriber session、连接媒体并订阅音视频。
- `stop()`：按 subscriber、signaling、send queue、codec/playback、transport、capture 的顺序释放资源并重置状态。
- `closeOnPageExit()`：在浏览器退出阶段执行不等待异步完成的最小清理。

### 采集与编解码

- `media-capture.ts`：管理 camera/screen/microphone stream、预览和设备释放。
- `media-codecs.ts`：管理 VideoEncoder/Decoder、AudioEncoder/Decoder、帧节奏、接收 buffer、关键帧依赖恢复和 codec metrics。
- `video-frame-pacer.ts`：根据采集时间戳限制送入 encoder 的帧率。
- `video-receive-buffer.ts`：有界等待乱序视频对象，缺失依赖时触发关键帧恢复。
- `audio-receive-buffer.ts`：整理音频 object 的接收顺序。
- `audio-timestamp-clock.ts`：把输入采集时间映射到 codec 输出时间戳。

### 传输

`media-transport-controller.ts` 负责：

- 建立 publisher/subscriber media connection；
- 持有 `BrowserPublisher`、视频 `BrowserSubscriber` 和独立音频 subscriber；
- 处理 track 切换、joining FETCH 和音频订阅更新；
- 采集 WebTransport stats 和 signaling health；
- 把累计 QUIC 计数转换为发送速率、ACK goodput、窗口丢包和排队延迟；
- 使用 generation 防止旧 reader/reconnect 任务污染新连接；
- 通过 `MediaWatchdog` 检测视频接收或绘制停滞；
- 管理 subscriber reconnect timer 和 transport teardown。

### 发送与拥塞控制

`publisher-congestion-policy.ts` 是纯策略模块，负责拥塞分级、pending limit、视频档位选择和单对象发送决策。

`publisher-send-controller.ts` 持有运行状态并执行策略：

- 管理 pending media queue、pending bytes 和 write latency window；
- latest-video-delta-wins 和过期 delta 丢弃；
- 记录 drop reason；
- 结合写入耗时、队列、object age 和 WebTransport stats 推导 congestion state；
- 降低/恢复视频 profile；
- 严重拥塞时清理 delta、重置可靠 writer 并要求新关键帧；
- 最终调用 `MediaTransportController.send()`。

`packages/web-sdk/src/quic-media-rate-controller.ts` 是 WebTransport 统计适配下的实验估算器；
Native SDK 的对应纯状态机位于 `moqcast-core::MediaRateController`。两者都不修改
QUIC 的拥塞窗口或 pacing，只输出目标媒体码率、状态、置信度和原因。Demo 支持
`off`、`shadow`、`enforced` 三种模式，默认 `shadow`；实验结果稳定前不扩展公共
`congestion_policy`，而以 SDK 本地配置提供给平台 shell。

策略参数来自服务端 session response 中的完整 `congestion_policy`。

### 接收、播放与 QoE

- `video-renderer.ts`：合并 `requestAnimationFrame` 绘制、维护最新 `VideoFrame`、paint latency 和测试样本。
- `audio-playback.ts`：管理 AudioContext、AudioWorklet jitter buffer、fallback 播放及小步 A/V sync trim。
- `public/audio-jitter-worklet.js`：缓存 PCM，报告 queue/render/drop/underflow，并执行 trim。
- `qoe-telemetry.ts`：周期发送 subscriber QoE 和 publisher telemetry，消费远端 adaptation request，并记录拥塞摘要。
- `metrics.ts`：从累计计数计算 encode/paint FPS 和发送/接收码率。

### UI、配置与调度

- `ui-renderer.ts`：创建页面 shell、绑定控件、渲染状态/指标/Relay stats，并合并高频 metrics render。
- `client-config.ts`：定义默认连接配置、环境 URL 和 namespace helper。
- `client-config-store.ts`：校验表单、持久化 localStorage，并在信令 URL 变化时重建 browser client。
- `client-logs.ts`：结构化日志、console 输出和 JSONL 导出。
- `runtime-scheduler.ts`：统一驱动 health probe、Relay stats、transport stats、QoE/telemetry 和 metrics 更新。
- `display-format.ts`：展示层数字、字节和 HTML escape helper。
- `video-profiles.ts`：Demo 的 VP8/Opus 参数、视频档位和 encoder config。
- `test-bridge.ts`：定义并安装 E2E 使用的 `window.MOQCAST_TEST`。

## 发布流程

```text
UiRenderer publish action
  -> MediaPipelineController.publish()
  -> SessionSignalingController.createSession("publisher")
  -> MediaTransportController.connectPublisherTransport()
  -> MediaCodecsController starts video/audio encoders
  -> PublisherSendController queue + congestion decision
  -> BrowserPublisher.send()
  -> WebTransport datagram/subgroup stream
  -> Relay
```

track 只有在媒体 publisher 和对应 encoder 准备后才通过 signaling 宣告。视频 delta 可配置为 stream-first 或 datagram-first；音频优先 datagram，过大时回退 stream。

## 观看流程

```text
UiRenderer subscribe action
  -> MediaPipelineController.subscribe()
  -> temporary/discovered publisher session binding
  -> MediaTransportController.connectSubscriberTransport()
  -> BrowserSubscriber + joining FETCH
  -> MediaCodecsController decode
  -> VideoRenderer / AudioPlayback
  -> QoeTelemetryController report
```

视频和音频使用独立 subscriber 生命周期。视频序号缺口、decoder queue 压力或 watchdog 停滞会清理依赖链并请求关键帧；连接退出后由 transport controller 调度重连。

## 构建与检查

开发环境需要 Node.js 20 或更高版本。协议变更后运行：

```bash
npm --prefix packages/web-sdk ci
./scripts/generate-web-protocol.sh
```

Web Demo 构建：

```bash
npm --prefix apps/web-demo ci
npm --prefix apps/web-demo run build
```

完整仓库检查：

```bash
sh scripts/release/ci-check.sh
```

CI 会重新生成 Schema 和 TypeScript 协议代码，并用 `git diff` 检查已提交 Schema 是否与 Rust 定义一致。

## 边界规则

- 理解 wire format、session contract、协议版本、Relay stats schema 或通用浏览器 transport 差异的代码放到 `web-sdk`。
- 理解 DOM、localStorage、Demo 文案、具体 profile、设备交互或测试自动化的代码留在 `web-demo`。
- 纯策略优先写成无副作用函数，例如 `publisher-congestion-policy.ts`；资源所有权放到 controller。
- controller 优先写入自己负责的状态切片；跨模块操作通过 `main.ts` 注入回调。
- `main.ts` 只保留实例组装和真正跨域的协调，不再回收具体媒体循环。
- JSON 数据必须在 SDK/Demo 边界通过生成 validator，不能仅使用 TypeScript `as` 断言。

## 当前限制

- web-sdk 仍由 Web Demo 直接编译源码，尚未形成 `src/generated -> dist` 的独立发布构建。
- SDK 的公开领域类型和生成 wire 类型目前并存；新增 wire 字段时需要优先使用生成类型或 validator，避免继续扩大手写镜像。
- `main.ts` 仍保留若干跨 controller callback 和 profile policy，继续拆分应以明确资源所有权为前提。
- Web Demo 面向 Chrome/WebCodecs/WebTransport；其他浏览器需要单独评估能力和降级策略。
