# MoqCast Web 架构

最后更新：2026-10-03。

本文说明 `packages/web-sdk` 与 `apps/web-demo` 的职责和数据流。公开 API 与完整示例见
[Web SDK](../../packages/web-sdk/README.md)，协议行为以[信令协议](../protocol/signaling.md)和
[MOQT profile](../protocol/moqt-profile.md)为准。

## 分层与依赖

```text
moqcast-core wire DTO
  -> tools/protocol-schema -> schemas/protocol/v1
  -> packages/web-sdk/src/generated
  -> packages/web-sdk 公共 API
  -> apps/web-demo 页面与媒体 controller
```

Rust 定义 wire contract，Schema 是已提交的版本化制品，Web SDK 从 Schema 生成类型与
运行时 validator。生成目录 `packages/web-sdk/src/generated` 不提交。Web Demo 可依赖
Web SDK；SDK 不依赖 Demo 的 DOM、设备 UI、视频档位或测试桥。

`packages/web-sdk/src/index.ts` 是公开入口。Demo 通过根目录 npm workspace 链接和包的 `exports` 编译 SDK
源码，没有独立的 SDK `dist` 发布构建。

| SDK 模块 | 职责 |
|---|---|
| `client.ts` / `index.ts` | 保持兼容的公开导出入口 |
| `types.ts` / `errors.ts` / `config.ts` / `defaults.ts` | 浏览器运行时类型、协议类型兼容导出、错误、配置工具和默认策略 |
| `protocol/types.ts` / `protocol/decoders.ts` | 从生成 wire DTO 派生 SDK 类型；统一验证、可空字段转换及信令事件展开 |
| `session/` | 浏览器客户端与 session 生命周期 |
| `signaling/` | HTTP 和 WebSocket 信令连接 |
| `transport/` | WebTransport/MOQT 连接与请求超时 |
| `publisher/` / `subscriber/` | 发布、订阅和对象收发 |
| `moqt.ts` | setup、PUBLISH/SUBSCRIBE/FETCH、subgroup 与 datagram wire 编解码 |
| `media-protocol.ts` / `media-utils.ts` | 应用媒体元数据、时间戳、namespace 与调试辅助；`media-utils.ts` 保留旧工具导出 |
| `media/audio-payload.ts` | MCA1 音频封装与解析 |
| `transport/stats.ts` | 浏览器网络信息、WebTransport 统计采样与窗口差值 |
| `relay-stats.ts` | Relay stats 类型与逐 track 压力归一化 |
| `quic-media-rate-controller.ts` | WebTransport 可见统计到实验性媒体码率建议 |
| `generated/` | Schema 类型、validator、协议版本和默认拥塞策略 |

`MoqCastBrowserSession` 持有逻辑 session 并懒加载信令和媒体连接；
`BrowserPublisher` 管理 PUBLISH、alias 与对象发送，`BrowserSubscriber` 管理 SUBSCRIBE、
joining FETCH 和对象接收。SDK 在 JSON 边界使用生成 validator，并向应用返回统一的
错误分类。具体调用方式见 [Web SDK](../../packages/web-sdk/README.md)。

SDK 的协议字段来源是 `generated/`。`protocol/types.ts` 仅定义 SDK 视图和明确的兼容差异：
可空值转换为缺省值、缺失的 `allowed_video_profiles` 转为空数组、部分统计观测和 adaptation
附加字段保持可选。生成 validator 同时提供 TypeScript 类型谓词；SDK 视图的可选性不会放宽
网络响应的校验。服务端信令 envelope 在校验后转换成既有的扁平事件，未知扩展字段按同样规则处理。

## Demo 目录

`src/main.ts` 保留应用组装；`app/` 管理状态、配置、调度和测试桥，`session/` 管理信令，
`media/` 管理采集、编解码、收发和播放，`observability/` 管理 QoE 与指标，`ui/` 管理页面与日志展示。

## Demo 状态与资源所有权

`main.ts` 是 composition root：创建唯一的 `ClientAppState`、实例化 controller、注入
跨模块回调、安装测试桥和启动调度器。顶层生命周期为
`idle -> signaling -> connecting_media -> publishing/subscribing`，活动状态可以进入
`reconnecting`、`failed` 或 `closed`。具体媒体循环由拥有资源的 controller 管理。

| 模块 | 拥有的资源和行为 |
|---|---|
| `session/session-signaling-controller.ts` | session、room catalog、信令事件及 QoE/telemetry 发出 |
| `media/media-pipeline-controller.ts` | publish、subscribe、stop 的跨模块顺序与退出清理 |
| `media/media-capture.ts` | 本地预览与设备 stream |
| `media/media-codecs.ts` | 编解码统一入口、对象分派与停止顺序 |
| `media/codecs/video-encoder.ts` / `audio-encoder.ts` | 各自的 encoder、采集 reader、编码循环与媒体对象封装 |
| `media/codecs/video-decoder.ts` / `audio-decoder.ts` | 各自的 decoder、接收缓冲与错误恢复；视频额外维护关键帧依赖和帧时间关联 |
| `media/media-transport-controller.ts` | 主媒体连接、Publisher、视频订阅、joining FETCH、watchdog 与重连协调 |
| `media/transport/audio-subscription.ts` | 独立音频订阅、namespace 配对、generation 隔离、重试与无数据恢复 |
| `media/transport/metrics.ts` | 信令健康探测与当前媒体连接的统计采样；忽略旧连接的异步结果 |
| `media/publisher-send-controller.ts` | 有界发送队列、音视频独立发送通道、delta 丢弃、关键帧恢复与发送计数 |
| `media/publisher/adaptation.ts` | 拥塞状态保持、profile 降级/恢复；通过回调协调 encoder、队列与 writer |
| `media/publisher/rate-control.ts` | 浏览器/Relay 入口统计选择、码率采样间隔与估计历史 |
| `media/video-renderer.ts` / `media/audio-playback.ts` | 视频帧绘制、AudioWorklet jitter buffer 与播放时钟 |
| `observability/relay-stats.ts` | Relay 统计 HTTP 拉取、协议校验、快照和错误状态；通过回调提供码率控制观测 |
| `observability/qoe-telemetry.ts` / `observability/metrics.ts` | QoE、Publisher telemetry、速率和帧率聚合 |
| `ui/ui-renderer.ts` / `ui/client-config-store.ts` | 页面控件、配置持久化、指标与日志展示 |

编解码、发送与传输的状态切片和初始值分别放在 `media/codecs/state.ts`、
`media/publisher/state.ts`、`media/transport/state.ts`，由 `app/client-state.ts` 直接组合；
`state.relayStats` 独立保存 Relay 统计快照与错误，不属于 session 或 track catalog。
各目录的 `types.ts` 定义协作接口。原有三个 controller 文件继续保留调用入口与兼容导出。
controller 通过 `main.ts`
注入的回调协作，不直接导入彼此的单例。`app/runtime-scheduler.ts` 统一驱动 health、传输
统计、QoE 和 UI 更新；`app/test-bridge.ts` 提供 E2E 使用的 `window.MOQCAST_TEST`。

## 发布与观看

```text
发布：UI -> MediaPipeline.publish -> session/signaling -> WebTransport/PUBLISH
      -> capture + encode -> PublisherSendController -> BrowserPublisher -> Relay

观看：UI -> MediaPipeline.subscribe -> session/signaling -> WebTransport/SUBSCRIBE
      -> joining FETCH + live objects -> decode -> video/audio playback -> QoE
```

发布端在媒体连接和 encoder 就绪后宣告 track。视频关键帧走可靠 subgroup stream，音频
优先 datagram；视频 delta 默认 stream-first，可切换 datagram-first 对照。发送端按
session 下发的 `congestion_policy` 决定过期 delta、队列限制和档位，实验性速率控制
默认只在 `shadow` 模式记录建议。具体机制见 [拥塞控制](congestion-control.md)。

观看端分别管理视频和音频订阅。序号缺口、解码失败或播放 watchdog 停滞会清理受损
依赖链并请求关键帧；旧 reader/reconnect 任务通过 generation 隔离，不能污染新连接。
停止流程依次释放订阅、信令、发送队列、codec/playback、transport 和采集设备。

## 维护边界

- 理解 wire、session、MOQT 或通用浏览器 transport 的代码放在 Web SDK；DOM、
  localStorage、设备交互、具体 profile 与测试桥留在 Demo。
- JSON 输入必须先经过生成 validator，不能仅用 TypeScript 断言。
- 纯策略优先写成无副作用函数；连接、stream、codec 和设备由 controller 明确拥有。
- Demo 主要面向 Chrome/Edge 的 WebCodecs 与 WebTransport；其他浏览器需要单独验收。

媒体回归测试仍按能力放在 `test/media-codecs.test.mjs`、`test/media-transport.test.mjs`、
`test/publisher-send.test.mjs` 等文件，覆盖资源释放、旧回调隔离、独立音视频发送、
码率历史清理及档位切换后的关键帧恢复。

本地启动与协议生成见[项目 README](../../README.md)，CI 命令见
[`check.sh`](../../scripts/ci/check.sh)。
