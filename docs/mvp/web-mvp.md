# Web MVP 执行清单

Web MVP 的目标是用最小闭环验证 MoqCast 主链路：Web 发布端、Web 观看端、Rust 单节点 Relay、WebTransport 上承载 MOQT，以及 encoded frame per object 的对象模型。

## 范围

- 目标浏览器：Chrome / Edge 最新版。
- 操作系统：macOS 和 Windows 至少各验证一次。
- 场景：单房间、单发布者、多观看者。
- 视频：720p、30fps，MVP 使用 VP8 先跑通浏览器端转发和解码。
- 音频：48kHz，优先 Opus。
- 主链路：HTTPS 信令 + WebSocket 事件 + WebTransport 媒体。
- 不考虑 WebRTC 降级。

## 必做能力

- 本地 HTTPS 开发环境。
- 摄像头、麦克风枚举与预览。
- 创建 session，返回 endpoint、namespace、token、selected capabilities。
- WebTransport 连接和错误状态机。
- WebTransport publish/subscribe 最小互通。
- 视频 encoded chunk 到 MoQ object 的映射。
- 发布端关键帧间隔控制。
- Relay 缓存最近关键帧 group。
- Relay 按 track 订阅过滤。
- 观看端等待关键帧和 decoder 错误恢复。
- QoE 面板：首帧、估算延迟、发送/接收码率、丢帧、解码失败、编码/解码/绘制 FPS。
- Relay stats 面板：活跃连接、ingest、fanout、replay、缓存 group。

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
  "timestamp_us": 123456789,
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

## MVP 已知后续项

- 音频 Opus encoded chunk / batch 到 MoqCast object 的映射尚未实现。
- 观看端还没有独立 jitter buffer，目前依赖 WebCodecs 解码队列和关键帧等待。
- 当前是 MoqCast 私有 `MQC1` object framing，尚未替换为真实 MOQT 控制帧。
- 当前 Relay 为单节点、单房间、单活跃发布者模型。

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
