# 客户端架构与跨端验收

最后更新：2026-10-03。

本文只定义跨端职责、复用边界和验收矩阵。Web、Linux、Android 的当前完成状态和
实施优先级以 [Roadmap](../planning/roadmap.md) 为准，具体构建操作见各平台文档。

## 目标

- Web、Linux、Android 和未来 iOS 使用同一套 session、MOQT 和媒体对象语义；
- 平台只实现采集、编解码、播放、权限和生命周期；
- 控制事件、发送策略、token、namespace 和 wire parser 不在平台层重复实现；
- 每个客户端都能与 Web 基准端双向互操作。

## 分层边界

| 层 | 负责 | 不负责 |
|---|---|---|
| `moqcast-core` | 领域对象、拥塞策略、版本化 wire DTO | 网络 I/O、平台媒体 API |
| `moqcast-transport` | MOQT profile wire 编解码、应用媒体 payload 与 MOQT 对象映射 | 网络 I/O、UI、采集和 codec 生命周期 |
| `moqcast-client` | 原生 session、信令、WebTransport 连接、publish/subscribe/FETCH、发送策略、typed 控制事件 | GStreamer、CameraX、MediaCodec、VideoToolbox |
| Web SDK | 浏览器 session、信令、WebTransport/MOQT、协议校验 | 设备、WebCodecs、渲染、完整拥塞队列 |
| 平台外壳 | 权限、设备、codec、播放、平台网络状态 | 自定义 wire contract 或 token 解析 |

Rust 与 TypeScript 不强求相同 API 形状，但必须共享协议 Schema、测试向量和行为语义。

Rust 的 `moqcast_transport::moqt` 只处理控制消息与 opaque object framing；
`moqcast_transport::media` 处理 encoded-frame-v3、媒体优先级及媒体对象转换。
客户端与 Relay 从 `media::MediaObject` 引用应用媒体对象，crate 根路径的旧导出继续有效。
媒体 payload 编解码与优先级函数现归属 `media`，不再从 `moqt` 导出。

## 公共客户端能力

每个正式客户端需要具备：

- 创建/关闭 session，校验 schema version 和 selected capability；
- 建立 WebSocket 和 WebTransport/MOQT，处理断开和幂等关闭；
- 发布、订阅和 joining FETCH；
- 解析 `room.snapshot`、track、关键帧和 adaptation 事件；
- 按公共策略选择 stream/datagram，并在 datagram 不可用或过大时回退；
- 上报 Subscriber QoE 或 Publisher telemetry；
- 采用有界发送/接收队列，避免弱网下无限积压；
- 暴露稳定错误分类，不要求应用解析错误字符串。

编码器重配、强制关键帧和动态分辨率仍由平台外壳执行，公共 SDK 只提供决策和控制
事件。

## 原生客户端源码组织

`crates/moqcast-client/src/lib.rs` 保持原有 crate 根路径的公开导出；实现模块按职责划分，
平台调用方继续使用 `moqcast_client::NativeSenderController` 等既有路径。

| 模块 | 职责 |
|---|---|
| [`media.rs`](../../crates/moqcast-client/src/media.rs) | 音视频 profile、能力协商、track catalog 与媒体对象构造 |
| [`sender.rs`](../../crates/moqcast-client/src/sender.rs) | stream/datagram 决策、拥塞策略适配、发送结果与传输反馈 |
| [`jitter.rs`](../../crates/moqcast-client/src/jitter.rs) | 有界序号重排与缺失对象跳过 |
| [`reconnect.rs`](../../crates/moqcast-client/src/reconnect.rs) | 重试间隔与退避上限 |
| [`audio_payload.rs`](../../crates/moqcast-client/src/audio_payload.rs) | MCA1 音频载荷配置与封装、解析 |
| [`session.rs`](../../crates/moqcast-client/src/session.rs) | 客户端配置、HTTP 会话创建/关闭与连接协调 |
| [`session/publisher.rs`](../../crates/moqcast-client/src/session/publisher.rs) / [`session/subscriber.rs`](../../crates/moqcast-client/src/session/subscriber.rs) | 发布/订阅会话建立、媒体收发入口、信令交互与会话结束 |
| [`signaling.rs`](../../crates/moqcast-client/src/signaling.rs) | WebSocket 连接、消息发送和接收 |
| [`signaling/messages.rs`](../../crates/moqcast-client/src/signaling/messages.rs) | 原生信令事件模型、解析与 wire 类型转换，不依赖 WebSocket I/O |
| [`transport.rs`](../../crates/moqcast-client/src/transport.rs) | WebTransport 连接配置与 MOQT 握手、控制流管理 |
| [`transport/publisher.rs`](../../crates/moqcast-client/src/transport/publisher.rs) / [`transport/subscriber.rs`](../../crates/moqcast-client/src/transport/subscriber.rs) | MOQT 发布/订阅、发送指标与策略应用、stream/datagram 接收和 joining FETCH |

单元测试放在对应实现模块内；跨端共用测试向量继续位于仓库根目录 `tests/fixtures/`。

## Web

Web SDK 的公开入口是 `packages/web-sdk/src/index.ts`，当前由 Web Demo 直接编译源码，
尚未发布独立 `dist` 包。Web Demo 负责 MediaDevices、WebCodecs、AudioWorklet、Canvas、
页面状态和自动化测试桥。

公开 API、最小发布/观看示例见 [Web SDK](../../packages/web-sdk/README.md)，内部模块边界见
[Web 架构](web-demo.md)。

## Linux

Linux publisher/watch 使用 GStreamer，并通过 TOML 替换 source、encoder、decoder 和
sink。协议与发送策略由 `moqcast-client` 提供。发布制品和配置见
[Linux 客户端](../platforms/linux.md)。

## Android

Android Kotlin SDK 管理 app 生命周期和平台媒体 API，Rust FFI 复用
`moqcast-client`。当前只发布 arm64 首版；构建与待验收项见
[Android 客户端](../platforms/android.md)。

## iOS

iOS 尚未实现。开始前应先验证 Swift FFI 与 Rust async 生命周期，再依次接入：

1. AVFoundation 摄像头/麦克风；
2. VideoToolbox H.264 编解码；
3. AVAudioEngine 或 AudioUnit；
4. ReplayKit 屏幕采集；
5. 后台、权限、证书、网络切换和 QoE。

iOS 不应复制 `moqcast-client` 已有的 session、token、MOQT 或拥塞决策。

## 跨端验收矩阵

| 场景 | Web 基准端 | Linux | Android | iOS 目标 |
|---|---|---|---|---|
| 视频发布 | 摄像头采集与回归 | 设备或可配置视频源 | CameraX | AVFoundation |
| 音频发布 | 麦克风采集与回归 | 设备或可配置音频源 | Android 音频采集 | AVAudioEngine / AudioUnit |
| 屏幕发布 | 浏览器共享屏幕 | 等价可配置源 | MediaProjection | ReplayKit |
| 视频与音频观看 | WebCodecs / WebAudio | GStreamer | MediaCodec / AudioTrack | VideoToolbox / 平台音频输出 |
| 关键帧恢复 | 请求与解码恢复 | 请求与解码恢复 | 请求与解码恢复 | 请求与解码恢复 |
| QoE / adaptation | 上报与执行建议 | 上报与执行建议 | 上报与执行建议 | 上报与执行建议 |
| 自动重连 | 发布与观看 | 发布与观看 | 发布与观看 | 发布与观看 |

此表定义验收场景，不表示各端已经通过。当前实现进度见 [Roadmap](../planning/roadmap.md)。

## 每个平台的最低验收

1. 与 Web 完成 publish 和 subscribe 双向互通；
2. 验证视频、音频、关键帧、停止和重新发布；
3. 验证信令失败、Relay 失败、网络断开和恢复；
4. 记录首帧、连续播放 gap、A/V 同步、队列和错误；
5. 执行至少一次 30 分钟长稳和固定弱网模型；
6. 保存 commit、设备、系统、codec、网络模型和原始结果。

测试方法见 [延迟自动化](../testing/latency-automation.md)，结果保存在
`docs/testing/results/`。
