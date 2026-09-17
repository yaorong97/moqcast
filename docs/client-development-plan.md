# MoqCast 客户端开发计划

最后更新：2026-09-17。

本文定义 MoqCast 客户端主线。目标不是堆多个 demo，而是沉淀一套跨 Web、Linux、Android 和 iOS 可复用的实时媒体客户端能力。

## 核心目标

- 所有客户端都使用同一套信令、MOQT 子集、媒体对象模型和拥塞反馈语义。
- Web Client 先承担产品体验和公网互测入口。
- Linux Client 先承担原生端协议互通、GStreamer 管线和嵌入式前置验证。
- 移动端后续复用 `moqcast-client`，只替换平台采集、编码、渲染和音频输出。

## 当前进度（2026-09-17）

### Web Client / SDK：核心收口完成，待真实环境验收

- Web SDK 入口为 `packages/web-sdk/src/index.ts`；`MoqCastBrowserClient.openSession()` 返回带生命周期的 `MoqCastBrowserSession`。
- SDK 统一管理 WebSocket 信令、WebTransport、MOQT control stream，以及幂等关闭；`MoqCastClientError` 提供配置、网络、HTTP、协议、关闭五类稳定错误码。
- `BrowserPublisher` 已封装 track PUBLISH、对象发送、音频 datagram 优先、video delta 可选 datagram-first、超限回退 subgroup stream 与 `PUBLISH_DONE`。
- `BrowserSubscriber` 已封装 SUBSCRIBE、joining FETCH、datagram、subgroup stream 和 FETCH 对象接收，并通过统一 `onObject` 回调交给平台层。
- Web Demo 已完全调用 SDK 执行 MOQT 控制与对象收发；页面只保留采集、WebCodecs 编解码、渲染、A/V 同步、QoE / 拥塞策略和调试 UI。
- SDK 使用说明和最小发布/观看示例见 [Web SDK 使用说明](web-sdk.md)。

已完成静态与协议回归：Web Demo 构建、延迟指标测试、`moqcast-transport` 协议测试均通过。尚待本地或公网真实浏览器端到端回归：双窗口摄像头、共享屏幕、停止释放、断线重连和弱网恢复。

### Linux Client：策略与 Web 对齐完成，待实机长稳验收

- `moqcast-client` 现已向平台层返回 `NativePublishOutcome`，集中决定 video delta 过期丢弃、协商 datagram 上限、音频 datagram 优先、video delta 的 stream-first / datagram-first，以及 datagram 回退到 subgroup stream。
- Linux publisher 已使用该结果记录实际传输路径并驱动 GStreamer 编码器的拥塞配置；不再在 CLI 内复制 MOQT transport 选择。
- `video.keyframe.request` 现发送 `GstForceKeyUnit` upstream event 给编码器；具体硬件编码器是否接受该事件仍须在目标设备实测。
- SDK 已提供类型化的发布端 telemetry、订阅端 QoE、关键帧请求、track catalog 事件、重连退避和有界媒体重排缓冲；Linux CLI 不再手写这些信令 payload。
- Linux watch 每 2 秒上报首帧、接收速率、对象级解码/播放近似帧率、采集时间延迟、jitter 丢失、等待关键帧和 A/V 偏差；音视频 appsrc 使用同一媒体时间原点。
- Linux publish 每 10 秒上报实际 datagram/stream/fallback、发送速率、对象过期和拥塞状态；信令或 WebTransport 关闭时，watch/publish 均按 1 秒起步、最多 10 秒的退避重建 session。
- Linux watch 可在等待关键帧或 appsrc 拒绝视频对象时限频请求关键帧；配置可传递完整 video profile（宽高、帧率、码率）给 SDK 的 capability/profile 协商。
- 已新增 `scripts/test/linux-web-smoke.sh`，以操作员启动的方式覆盖 Web -> Linux 和 Linux -> Web 双向冒烟；真实设备、浏览器和弱网 30 分钟记录仍需在 CI 外环境执行。

### Android Client：发布/观看首版，待设备互操作验收

- Android 专属实现统一放在 `apps/android`（`app`、`sdk`、`native`）；App 已接通 CameraX YUV → MediaCodec H.264、AudioRecord → Opus 发布，以及 `MoqCastAndroidSubscriber` → MediaCodec/SurfaceView + AudioTrack 观看，Rust 继续复用 `crates/moqcast-client`。
- 已打通 Publisher/Subscriber 配置、MCA1 音频封装、关键帧分组、生命周期关闭和 `arm64-v8a` native 构建；Gradle debug APK 已可在本机离线构建。
- 尚待真机与 Web 互操作、首帧/解码失败关键帧请求、自动重连、后台/熄屏、网络切换和 QoE 上报验收。

## 分层边界

| 层 | 责任 | 产物 |
| --- | --- | --- |
| `moqcast-core` | session、namespace、track、object、capabilities、token 领域模型 | 跨端 Rust crate |
| `moqcast-transport` | MOQT draft-18 子集、subgroup、OBJECT_DATAGRAM、FETCH、application payload 编解码 | 跨端 Rust crate |
| `moqcast-client` | signaling、WebTransport、publish/subscribe/fetch、对象优先级、反馈事件 | 原生客户端公共库 |
| Web Client | WebCodecs、getUserMedia、getDisplayMedia、Canvas/AudioWorklet、调试面板 | 浏览器 SDK / Demo |
| Linux Client | GStreamer 采集、编码、解码、播放、CLI 生命周期 | `moqcast-linux-watch` / `moqcast-linux-publish` |
| Mobile Client | CameraX/AVFoundation、MediaCodec/VideoToolbox、AudioTrack/AVAudioEngine | Android / iOS SDK |

客户端禁止复制协议逻辑。平台层只负责媒体设备、编解码、渲染和进程生命周期。

## 第一阶段：Web Client 稳定化（实现完成，待真实环境回归）

目标：让 Web 成为最稳定的端到端互测入口。

必做：

- 固化发布源：摄像头、共享屏幕、麦克风、屏幕无麦克风 fallback。
- 固化观看流程：track catalog、首帧等待、关键帧请求、解码失败恢复。
- 固化停止流程：停止媒体、释放设备、浏览器停止共享屏幕、页面退出。
- 固化诊断日志：信令 URL、Origin、CORS、HTTPS/HTTP 混用、WebTransport 连接失败。
- 高级观测面板已保留；核心发布 / 观看协议逻辑已迁移到可嵌入 SDK。

验收：

- 同一台机器两个浏览器窗口可完成摄像头发布和观看。
- 共享屏幕发布可被另一个浏览器窗口观看。
- 关闭共享屏幕后发布端能自动停止，不留下悬挂 encoder 或 track。
- 信令、Relay、WebTransport 任一环节失败时，页面日志能定位到 URL 和失败阶段。

## 第二阶段：Linux Client 互操作样板（实现完成，待真实环境验收）

目标：证明 MoqCast 不是 Web-only，实现 Web 和原生端双向互通。

已实现：

- `moqcast-linux-watch` 能稳定观看 Web 摄像头和共享屏幕发布。
- `moqcast-linux-publish` 能被 Web Client 观看。
- 支持 `video.keyframe.request`，映射到 GStreamer force-key-unit。
- 支持 adaptation request，映射到编码器 bitrate/fps profile。
- 增加 QoE 上报：首帧、接收、解码、播放、丢帧、音画偏差。
- 增加重连状态机：信令断开、WebTransport 断开、Relay 重启。
- 补独立 jitter buffer 和统一 A/V 时钟，减少音画漂移。

尚待实机验收：

- Web 发布 -> Linux 观看，Linux 发布 -> Web 观看，均能连续运行 30 分钟。
- 弱网下 Linux 发布端能响应 Web Subscriber 的关键帧请求和降级建议。
- `.deb` 包安装后不需要源码即可运行 watch/publish。

## 第三阶段：客户端公共 SDK 收口（Web 已完成，跨端对齐进行中）

目标：把 Web 与 Linux 中已经验证的客户端语义下沉成稳定 API。

必做：

- Web API 已明确：`openSession`、`connectSignaling`、`openPublisher`、`openSubscriber`、`publishTrack`、`subscribeTrack`、`fetchJoining`、`send`、`close`。
- Web 端已统一 session / 信令 / WebTransport / MOQT request 错误；媒体采集与编解码错误仍由平台层报告。
- Web SDK 与 Rust `moqcast-client` 已具备 track catalog、关键帧请求、QoE、adaptation request 的类型化事件接口；下一步是抽取跨端测试向量并继续收紧公开 API。
- Web 端已经落地音频优先、关键帧优先、video delta stream-first / 可选 datagram-first 与 datagram 回退；需抽取跨端测试向量。
- 建立协议互操作测试夹具，能和第三方 MoQ 实现做冒烟测试。

验收：

- Linux Client 只依赖 SDK 暴露的 publish/subscribe API，不直接拼 MOQT wire。
- Web Client 与 Rust SDK 的协议编解码保持测试向量一致。
- 新客户端接入时，不需要重新理解 Relay 内部实现。

## 第四阶段：Android Client（首版完成，设备验收进行中）

目标：完成第一个移动端原生客户端，并验证与 Web 的双向互操作。

首版已覆盖：

- Kotlin 外壳 + Rust `moqcast-client` FFI。
- CameraX + MediaCodec H.264 和 AudioRecord + Opus 发布。
- WebTransport / MOQT 连接、token 和证书 hash 参数传递。
- MediaCodec + SurfaceView 视频观看和 AudioTrack 音频播放。
- App 生命周期关闭和 `arm64-v8a` native 构建。

待补：关键帧恢复、QoE/自动重连、后台/熄屏、网络切换和真机长稳记录。

验收：

- Android 发布可被 Web 观看。
- Web 发布可被 Android 观看。
- 熄屏、切后台、网络切换、权限拒绝都有明确状态。

## 第五阶段：iOS Client

目标：补齐移动端覆盖，优先观看端和屏幕/摄像头发布能力评估。

建议顺序：

1. Swift 外壳 + Rust `moqcast-client` FFI 可行性验证。
2. AVFoundation 摄像头采集。
3. VideoToolbox H.264 编码 / 解码。
4. AVAudioEngine 或 AudioUnit 音频采集播放。
5. ReplayKit 屏幕采集可行性评估。
6. 后台、权限、证书和弱网状态处理。

验收：

- iOS 与 Web 完成基础 publish / subscribe 互通。
- ReplayKit 不作为第一阶段硬依赖，先把摄像头和观看跑稳。

## 测试矩阵

每个客户端至少覆盖：

- 摄像头发布。
- 屏幕发布或平台等价采集能力。
- 音频发布。
- 视频观看。
- 音频观看。
- 关键帧请求。
- 拥塞降级。
- 发布端停止和观看端恢复。
- 信令失败、Relay 失败、网络断开。
- 与 Web Client 互通。

## 优先级判断

近期最重要的是客户端体验和互操作，其次是单节点服务端稳定性。服务端能力决定规模上限，但客户端决定项目能否被真实使用。多节点、录制和复杂 repair 都应建立在客户端主链路稳定之后。
