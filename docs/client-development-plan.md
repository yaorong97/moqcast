# MoqCast 客户端开发计划

最后更新：2026-08-15。

本文定义 MoqCast 客户端主线。目标不是堆多个 demo，而是沉淀一套跨 Web、Linux、Android 和 iOS 可复用的实时媒体客户端能力。

## 核心目标

- 所有客户端都使用同一套信令、MOQT 子集、媒体对象模型和拥塞反馈语义。
- Web Client 先承担产品体验和公网互测入口。
- Linux Client 先承担原生端协议互通、GStreamer 管线和嵌入式前置验证。
- 移动端后续复用 `moqcast-client`，只替换平台采集、编码、渲染和音频输出。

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

## 第一阶段：Web Client 稳定化

目标：让 Web 成为最稳定的端到端互测入口。

必做：

- 固化发布源：摄像头、共享屏幕、麦克风、屏幕无麦克风 fallback。
- 固化观看流程：track catalog、首帧等待、关键帧请求、解码失败恢复。
- 固化停止流程：停止媒体、释放设备、浏览器停止共享屏幕、页面退出。
- 固化诊断日志：信令 URL、Origin、CORS、HTTPS/HTTP 混用、WebTransport 连接失败。
- 把高级观测面板保留下来，但把核心发布 / 观看控件做成更接近可嵌入组件的结构。

验收：

- 同一台机器两个浏览器窗口可完成摄像头发布和观看。
- 共享屏幕发布可被另一个浏览器窗口观看。
- 关闭共享屏幕后发布端能自动停止，不留下悬挂 encoder 或 track。
- 信令、Relay、WebTransport 任一环节失败时，页面日志能定位到 URL 和失败阶段。

## 第二阶段：Linux Client 互操作样板

目标：证明 MoqCast 不是 Web-only，实现 Web 和原生端双向互通。

必做：

- `moqcast-linux-watch` 能稳定观看 Web 摄像头和共享屏幕发布。
- `moqcast-linux-publish` 能被 Web Client 观看。
- 支持 `video.keyframe.request`，映射到 GStreamer force-key-unit。
- 支持 adaptation request，映射到编码器 bitrate/fps profile。
- 增加 QoE 上报：首帧、接收、解码、播放、丢帧、音画偏差。
- 增加重连状态机：信令断开、WebTransport 断开、Relay 重启。
- 补独立 jitter buffer 和统一 A/V 时钟，减少音画漂移。

验收：

- Web 发布 -> Linux 观看，Linux 发布 -> Web 观看，均能连续运行 30 分钟。
- 弱网下 Linux 发布端能响应 Web Subscriber 的关键帧请求和降级建议。
- `.deb` 包安装后不需要源码即可运行 watch/publish。

## 第三阶段：客户端公共 SDK 收口

目标：把 Web 与 Linux 中已经验证的客户端语义下沉成稳定 API。

必做：

- 明确 `Publisher` / `Subscriber` API：connect、publish_track、subscribe_track、fetch_joining、close。
- 统一错误类型：信令错误、鉴权错误、WebTransport 错误、MOQT request error、媒体编解码错误。
- 统一事件回调：track catalog、keyframe request、QoE report、adaptation request、congestion state。
- 统一对象优先级策略：音频、关键帧、delta、datagram fallback。
- 建立协议互操作测试夹具，能和第三方 MoQ 实现做冒烟测试。

验收：

- Linux Client 只依赖 SDK 暴露的 publish/subscribe API，不直接拼 MOQT wire。
- Web Client 的协议编解码和 Rust SDK 行为保持测试向量一致。
- 新客户端接入时，不需要重新理解 Relay 内部实现。

## 第四阶段：Android Client

目标：做第一个移动端原生客户端，优先发布端。

建议顺序：

1. Kotlin 外壳 + Rust `moqcast-client` FFI。
2. CameraX + MediaCodec H.264 编码。
3. AudioRecord + Opus 或 AAC 策略确认。
4. WebTransport / QUIC 连接与证书校验。
5. 发布端 QoE / congestion feedback。
6. 观看端 MediaCodec 解码 + Surface 渲染 + AudioTrack 播放。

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
