# Web MVP 执行清单

最后更新：2026-09-17。

Web MVP 的目标是用最小闭环验证 MoqCast 主链路：Web 发布端、Web 观看端、Rust 单节点 Relay、WebTransport 上承载 MOQT，以及 encoded frame per object 的对象模型。

## 范围

- 目标浏览器：Chrome / Edge 最新版。
- 操作系统：macOS 和 Windows 至少各验证一次。
- 场景：单节点内每 namespace 单发布者、多观看者；多个 namespace 可并发。
- 发布源：摄像头、麦克风、共享屏幕；共享屏幕发布可选麦克风，麦克风失败时继续发布屏幕画面。
- 视频：720p、30fps，MVP 使用 VP8 先跑通浏览器端转发和解码；默认视频码率按公网演示调到 1Mbps。
- 音频：48kHz Opus，当前使用 one EncodedAudioChunk -> one object 的 MVP 映射。
- 主链路：HTTPS 信令 + WebSocket 事件 + WebTransport 媒体。
- 不考虑 WebRTC 降级。

## 必做能力

- 本地 HTTPS 开发环境。
- 摄像头、麦克风枚举与预览。
- 共享屏幕采集与预览。
- 创建 session，返回 endpoint、namespace、token、selected capabilities。
- WebTransport 连接和错误状态机。
- WebTransport publish/subscribe 最小互通。
- 视频 encoded chunk 到 MoQ object 的映射。
- 音频 encoded chunk 到 MoQ object 的映射。
- 发布端关键帧间隔控制。
- Relay 缓存最近关键帧 group。
- Relay 按 track 订阅过滤。
- 观看端等待关键帧和 decoder 错误恢复。
- QoE 面板：首帧、估算延迟、发送/接收码率、丢帧、解码失败、编码/解码/绘制 FPS。
- Relay stats 面板：活跃连接、ingest、fanout、replay、缓存 group。
- 发布端公网低延迟保护：监控 WebTransport 写入耗时和待发送对象数，拥塞时优先丢弃过期视频 delta object，保留音频和视频关键帧。

## 状态机

```mermaid
stateDiagram-v2
  [*] --> idle
  idle --> signaling
  signaling --> connecting_media
  connecting_media --> publishing
  connecting_media --> subscribing
  publishing --> reconnecting
  subscribing --> reconnecting
  reconnecting --> publishing
  reconnecting --> subscribing
  signaling --> failed
  connecting_media --> failed
  publishing --> closed
  subscribing --> closed
  failed --> idle
  closed --> idle
```

## Object 映射

```text
video: one EncodedVideoChunk -> one MoQ object
audio: 20ms 或 40ms EncodedAudioChunk batch -> one MoQ object
keyframe: 开启新 group
delta frame: 跟随当前 group
```

最小 object header：

```json
{
  "track": "camera/main/video",
  "group_id": 42,
  "object_id": 7,
  "sequence": 1024,
  "capture_timestamp_us": 123456789,
  "encode_timestamp_us": 123456999,
  "send_timestamp_us": 123457111,
  "relay_ingest_timestamp_us": 123457222,
  "relay_fanout_timestamp_us": 123457240,
  "duration_us": 33333,
  "priority": "video_keyframe",
  "payload_kind": "encoded_video_chunk"
}
```

## 第一阶段任务拆分

1. 搭建 Rust workspace 和 Web demo。已完成。
2. 定义 core 类型：session、namespace、track、object header、capabilities。已完成。
3. 实现 dev signaling：`POST /v1/session` 和 WebSocket 事件模型。已完成。
4. Web demo 接入 dev signaling。已完成。
5. 定义 object wire format，并实现 Rust/Web 编码。已完成。
6. 接入 WebCodecs 视频编码和本地预览。已完成。
7. 接入 WebTransport 发布连接和 Relay 接收。已完成。
8. 实现 publish object 写入和 relay 按 track 转发。已完成。
9. 实现 subscribe object 读取和 WebCodecs 解码播放。已完成。
10. 补 QoE 采集、Relay stats 和日志面板。已完成。
11. 新观看者 latest group 重放，避免从 delta frame 起播。已完成。
12. 增加发布端 backpressure 指标和 delta object 丢弃保护。已完成。
13. 增加 Relay per-track / per-subscriber 明细 stats。已完成。
14. 增加 `video.keyframe.request`，新观看者和解码错误可请求发布端立即出关键帧。已完成。
15. 增加 subscriber QoE 周期上报和 MVP adaptation request。已完成。
16. 增加 session 鉴权 token 和持久 room registry。已完成；`MOQCAST_REGISTRY_PATH` 仅恢复 room/track catalog，不恢复失效 session。
17. 增加 Relay stats 驱动的 adaptation signal。已完成：Signaling 统一轮询、缓存和计算窗口差值，管理页与压力控制共享快照；公网阈值仍需校准。
18. 增加视频 delta WebTransport datagram / partial reliability 通道。实现已完成，默认 stream-first，可开启 datagram-first 对照；待继续公网弱网验证。
19. 增加共享屏幕发布源，支持屏幕画面 + 麦克风组合发布。已完成。
20. 固化 Web 端端到端测试清单，覆盖摄像头、共享屏幕、观看、停止、错误诊断和 Docker 本地联调。下一步。
21. 用标准化 MOQT 子集和第三方实现做 publish / subscribe / fetch 互操作冒烟测试。下一步。

## 公网低延迟保护

当前 Web MVP 使用 WebTransport 可靠单向 stream 为主的混合传输。音频继续支持 datagram 发送，视频关键帧和视频 delta 默认走可靠 stream；这样公网弱网下优先保稳定画面，而不是依赖 partial reliability。因此 MVP 同时保留应用层媒体感知保护：

- 关键帧间隔：5s，降低编码器开销；起播和错误恢复仍可通过 `video.keyframe.request` 立即补帧。
- 发布端使用 `writer.write()` p50/p95、pending object/bytes 和 object age 计算 Normal / Guarded / Congested / Severe 状态。
- 发布端拥塞时优先跳过普通视频 delta object；音频 object 和视频关键帧不参与主动 delta 丢弃。
- 发布端根据拥塞状态在 720p30 1.2Mbps、720p30 1.0Mbps、720p24 700kbps、720p15 400kbps 之间自动切换；降级快，升级慢，切换后强制关键帧。
- Relay 已增加 per-subscriber live fanout 队列隔离：慢观看者队列超限时优先丢弃旧视频 delta；如果 10s 内累计 12 次 slow strike，会自动断开该观看者。
- 应用 payload 当前固定为 v3（58 字节头），携带 Publisher→Relay、Relay 内部队列和 Relay→Subscriber 的逐帧 wall-clock 时间戳；v1/v2 客户端不兼容。
- Relay 已增加 per-track / per-subscriber 明细 stats，Web Demo 可展示热点 track、慢观看者队列、丢弃和 slow strike。
- Signaling 已接入 Relay stats 轮询、差值窗口和 adaptation signal；管理 API 与压力控制不会重复请求 Relay。
- Web Demo 已展示发布端拥塞状态、写入耗时、待发送队列、delta 丢弃原因，以及 Relay 侧队列丢弃、慢观看者、慢观看断开和明细 stats。
- Web Demo 已展示 datagram 发送、接收和 Relay datagram stats。
- 观看端会在起播、等待关键帧、解码失败时通过信令发送 `video.keyframe.request`，发布端收到后强制下一帧关键帧；发布端本地保留 5s 的自然关键帧节奏，避免编码器过于频繁地产生关键帧。
- 观看端每 2s 通过信令上报 QoE 和 Relay 队列压力摘要；Signaling 服务端按 room/publisher/track 聚合最近样本并节流触发定向 adaptation request，发布端收到后会保守降一级 profile。

这个策略不是完整拥塞控制。它的目标是防止公网弱网时可靠 stream 队列持续堆积，把“延迟越来越大”控制成“必要时牺牲部分视频流畅度”。datagram 仍保留在实现里，但当前默认不用于视频 delta，仍需要继续公网验证后再决定是否重新打开。

完整状态见 [../congestion-control.md](../congestion-control.md)。

## MVP 已知后续项

- 音频播放优先使用带线性重采样的 AudioWorklet jitter buffer（40ms 起播、160ms 上限）；不支持 Worklet 的浏览器仍回退 AudioBufferSourceNode。
- 观看端已有音频 AudioWorklet jitter buffer，以及有界视频/音频 receive buffer；仍需用真实弱网样本继续校准等待窗口和 A/V 同步。
- 媒体外层已实现 MOQT PUBLISH/SUBSCRIBE、subgroup、OBJECT_DATAGRAM 和 joining FETCH；第三方互操作验证仍待完成。
- Web Demo 已支持共享屏幕发布，但仍需要把共享屏幕场景纳入固定端到端测试和公网测试记录。
- 当前 Relay 为单节点、每 namespace 单活跃发布者模型；可并发承载多个 tenant / room / publisher namespace，尚未形成多节点 Relay mesh。
- 拥塞控制仍缺少 FEC/NACK/repair 和完整公网压测；动态分辨率和 audio-only profile 本阶段暂不做。

## 本地联调命令

启动信令服务：

```bash
cargo run -p moqcast-signaling --bin moqcast-signaling-server
```

启动 Relay：

```bash
cargo run -p moqcast-relay --bin moqcast-relay-node
```

启动 Web demo：

```bash
cd apps/web-demo
npm install
npm run dev
```
