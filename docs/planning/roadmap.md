# MoqCast Roadmap

最后更新：2026-10-24。

## 当前进度

- Web MVP 主链路已跑通：信令、Relay、WebTransport + MOQT、QoE 面板和关键帧请求已接上。
- 已完成 Relay 压力进入控制面的第一版闭环：Signaling 可轮询 Relay stats，把队列压力聚合成标准化 adaptation request。
- 后端职责拆分已完成：Signaling 与 Relay 的入口文件只保留配置、组装和连接分派，session、WebSocket、registry、QoE、publisher、subscriber、queue 和 stats 已进入独立模块。
- Relay stats 已收敛为 Signaling 内唯一后台服务；管理 API 与压力控制共享快照和累计计数差值窗口，避免重复请求和口径漂移。
- 后端已增加真实 HTTP 路由与 TCP WebSocket 生命周期测试，并覆盖 Relay 快照首次无数据、过期、失败恢复和计数器重置。
- 已补齐 Relay / Web Demo 的 datagram 与 reliable stream 传输统计。
- 已把 Relay datagram 失败率和 stream 回退比纳入控制面自适应判断。
- 管理后台已经能看到每个流的传输态分布和 datagram / stream 传输压力，首页也能看状态分布。
- WebTransport datagram / partial reliability 已接入；Web Demo 与 native client 的 video delta 都默认 stream-first，可配置 datagram-first 实验，正在继续做公网弱网验证和阈值校准。
- Web Demo 已增加摄像头 / 共享屏幕发布源切换，方便做会议、屏幕推流和端到端互测。
- 客户端产品化已启动：Web SDK 提供可嵌入的 session、信令与 WebTransport/MOQT 连接生命周期和统一错误分类，Demo 仍保持兼容。
- Web SDK 已补齐 `BrowserPublisher` / `BrowserSubscriber`、joining FETCH 和对象收发 API，并提供独立使用说明。
- Android 发布/观看首版已将应用、Kotlin SDK 和 Rust FFI 统一放在 `apps/android`，底层复用 `crates/moqcast-client` 的 session、MOQT 和传输策略；App 已接入 CameraX/MediaCodec 发布及 MediaCodec/AudioTrack 观看，待真机与 Web 互操作验收。
- macOS ARM64 CLI 首版已接入 GStreamer、Cocoa 主线程入口、采集/播放配置、媒体权限用途说明及本地构建脚本，暂不接入 macOS CI。默认使用软件 H.264 编解码；VideoToolbox 静态参数及 Annex-B 输出已接入，动态码率/FPS 未启用。已在 macOS 14 ARM64 + 官方 GStreamer 1.28.8 SDK 上通过原生构建、两个命令的 `--help`、9 项常规测试及 2 项媒体测试（测试画面 Annex-B/SPS/PPS、VideoToolbox 参数初始化）；真实设备与媒体互通仍待验收，见 [macOS 平台文档](../platforms/macos.md)。
- MOQT draft-18 子集已经收敛到明确协议契约，覆盖 `PUBLISH` / `SUBSCRIBE` / `FETCH` / `OBJECT` / `ERROR` 边界。
- 当前仍是单节点 Relay、单活跃发布者 namespace 模型，尚未进入多节点 mesh。

## 近期目标

1. 把 Web MVP 的摄像头、共享屏幕、观看和停止流程变成固定端到端测试清单。
2. 用标准化 MOQT 子集和第三方 MoQ 实现做 publish / subscribe / fetch 互操作冒烟测试。
3. 收敛拥塞控制和自适应反馈链路，先证明单节点公网弱网下稳定。
4. 完成 Linux 原生客户端与 Web SDK 的双向互测，形成可持续的双端样板。

## 核心判断

MoqCast 的长期核心不是单独的客户端或服务端，而是“端到端实时媒体系统”：客户端决定用户是否愿意用，服务端决定它是否能稳定扩展。但在当前阶段，优先级应该偏向客户端和互操作体验。

原因：

- 用户直接感知的是客户端：采集、共享屏幕、播放、音画同步、延迟、弱网恢复和错误提示。
- 协议价值需要客户端证明：如果 Web、Linux 和后续移动端都能复用同一套 MoqCast / MOQT 语义，项目才不是一个只服务 Web Demo 的 Relay。
- 服务端是规模化基础：Relay、Signaling、Catalog、QoE 聚合和多节点调度决定系统上限，但过早做多节点会掩盖客户端媒体质量和协议互通问题。

因此近期资源分配建议是：客户端体验与互操作 50%，单节点服务端稳定性与拥塞控制 35%，部署观测 15%。多节点拓扑等单节点闭环稳定后再进入。

## 后续怎么做

### 第一阶段：端到端稳定化

- 固化 Web Demo 测试矩阵：摄像头发布、共享屏幕发布、同页观看、双浏览器观看、停止共享、释放设备、重连失败提示。
- 固化 Docker 本地联调路径：Web、Signaling、Relay 一键启动，CORS / HTTPS / WebTransport 证书问题有明确日志。
- 补一份公网测试记录：网络环境、浏览器、发布源、码率、首帧、端到端延迟、丢帧、Relay 队列和拥塞状态。
- 每次协议、拥塞控制或客户端改动后，先跑端到端清单，再决定是否进入下一项。

### 第二阶段：MOQT 互操作与标准化（标准路径已完成）

- 以 [MOQT draft-18 协议](../protocol/moqt-profile.md) 为当前 wire 契约，以 [MOQT 生态评估与标准化路线](../protocol/moqt-ecosystem-assessment.md) 为互操作路线。
- P0 先固定目标 draft、外部实现 commit、术语和可审计 wire vectors；明确 signaling 的 draft 名称、WebTransport subprotocol 和 CLI 参数不是同一个标识。
- P1 已完成独立 draft-18 标准路径：真实 `moqt-18` CONNECT 选择、u64 整数编码、通用 binary namespace、multi-object subgroup、properties/status、datagram 和 FETCH，以及 opaque Relay 和 Rust/Web 接入。
- P2 选择固定版本的第三方实现做双向 publish / subscribe / FETCH 冒烟互测，并在结果中记录实现、版本、认证、namespace、方向和已知限制。
- 继续将 Relay 的标准 object delivery metadata 与 `opaque` 媒体语义解耦，并补齐第三方实现的双向互操作证据。
- 把互操作用例沉淀成测试：成功响应、拒绝响应、alias 隔离、subgroup、OBJECT_DATAGRAM、FETCH joining、版本不匹配和 malformed stream。
- 在单节点标准闭环稳定前，不扩大 discovery、namespace subscription、relay-to-relay forwarding 或多节点 mesh。

### 第三阶段：拥塞控制二阶段

- 继续用公网样本调优 Relay pressure -> adaptation request 的阈值、节流和失败路径。
- 继续校准视频 delta datagram 的收益、回退和失败路径。
- 统一 Web、Linux 发布端的关键帧请求、QoE 上报和发布端降级逻辑。
- 明确下一步是否做 NACK / repair / FEC；没有压测证据前，先不引入复杂恢复机制。

### 第四阶段：客户端产品化（进行中）

- Web Client：已完成 SDK 收口。Web Demo 已通过 `MoqCastBrowserSession`、`BrowserPublisher` 和 `BrowserSubscriber` 处理信令、WebTransport、MOQT 发布 / 订阅、joining FETCH 与对象收发；页面保留采集、WebCodecs、渲染和高级观测面板。尚待真实浏览器端到端与弱网回归。
- Linux Client：关键帧请求、QoE 上报、退避重连和基础 A/V 时钟已接入。下一优先级是实机长稳和与 Web 连续双向互测，而不是再复制一套协议逻辑。
  - 在软件和目标硬件 encoder 上验证 force-key-unit，并扩展 fps/profile 重配。
  - 用实机长稳与弱网样本校准重排 buffer、A/V 时钟、退避重连和 QoE 指标。
  - 完善 H.264 SPS/PPS、AVCC/Annex-B 约定；确定嵌入式 SoC/BSP 后，接入对应硬件管线。
- Android：已完成发布/观看首版，下一步做真机互操作、关键帧恢复、QoE/重连和后台网络状态；iOS 继续复用 `moqcast-client` 的 signaling、WebTransport、MOQT 和对象优先级逻辑。
- 跨端分层与验收矩阵见 [客户端架构与跨端验收](../architecture/client.md)。

### 第五阶段：控制面和部署收口

- 结构重构、token、registry persistence、管理投影、统一 Relay stats 缓存和优雅关闭已完成；继续补结构化 API 错误、速率限制和生产鉴权集成。
- 完善 Docker、GitHub Actions 和公网部署流程。
- 明确健康检查、就绪检查、回滚和镜像版本策略。

### 第六阶段：多节点媒体拓扑

- 引入多节点 Relay mesh 和 edge 选择。
- 完成 namespace 归属、跨节点转发和 replay cache 策略。
- 让发布者和观看者能在不同边缘节点间平滑切换。

### 第七阶段：录制与回放

- 增加录制入口和对象存储落盘。
- 接入 CMAF、MP4、HLS 和 DASH 输出。
- 为后续分发和回看预留标准化对象模型。

## 里程碑建议

- M1：Web 摄像头 / 共享屏幕端到端测试稳定。
- M2：MOQT 子集与第三方实现完成互操作冒烟测试。
- M3：单节点公网拥塞控制稳定，Web 与 Linux 客户端共用同一反馈链路。
- M4：Linux 原生客户端可发布可观看，并能和 Web 互测。
- M5：单 region 多节点 Relay 可用。
- M6：录制、回放和运维闭环完成。

## 参考文档

- [目标架构](../architecture/architecture-plan.md)
- [Signaling 架构](../architecture/signaling.md)与 [Relay 架构](../architecture/relay.md)
- [客户端架构与跨端验收](../architecture/client.md)
- [公网拥塞控制方案](../architecture/congestion-control.md)
- [公网压测记录模板](../testing/public-test-record.md)
- [服务端部署](../deployment/server.md)与 [Linux CLI 部署](../deployment/linux-cli.md)
