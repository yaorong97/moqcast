# Web MVP 验收记录

最后更新：2026-09-18。

本文保留 Web MVP 的范围和验收状态，不再承担后续路线规划。当前实现结构见
[Web 架构](../web-architecture.md)，拥塞策略见
[拥塞控制](../congestion-control.md)，未完成事项见 [Roadmap](../roadmap.md)。

## 固定范围

- 目标浏览器：Chrome / Edge 最新版；
- 发布源：摄像头、麦克风和共享屏幕；
- 视频：Web 侧 VP8，默认 720p，动态调整帧率和码率；
- 音频：48kHz Opus；
- 控制面：HTTPS session + WebSocket event；
- 媒体面：WebTransport 上承载 MOQT draft-18 profile；
- 拓扑：单节点 Relay，每个 publisher namespace 一个活跃发布者、多个观看者；
- 不提供 WebRTC 降级、多节点 Relay、录制或转码。

## 已交付能力

- session 创建、关闭、token 鉴权、capability/profile 协商；
- 房间快照、track published/unpublished、关键帧和 adaptation 事件；
- WebTransport/MOQT PUBLISH、SUBSCRIBE、joining FETCH、subgroup 和 datagram；
- 摄像头、麦克风、共享屏幕采集与本地预览；
- WebCodecs VP8/Opus 编码、解码和播放；
- latest-group replay 和等待关键帧恢复；
- Publisher backpressure、过期 delta 丢弃和动态 profile；
- Relay per-subscriber 队列、慢观看隔离和 stats；
- Subscriber QoE、Publisher telemetry 和 Relay pressure 控制闭环；
- 管理后台、逐帧延迟采样和公网压测模板。

## 媒体对象映射

```text
video: one EncodedVideoChunk -> one MoQ object
audio: one EncodedAudioChunk + MCA1 header -> one MoQ object
keyframe: starts a new group
delta frame: follows the current group
```

应用 payload 使用 `encoded-frame-v3` 的 58 字节头，携带 sequence、capture、encode、
send、Relay ingest/fanout 和 duration 时间。准确 wire layout 见
[媒体对象格式](../protocol/object-wire-format.md)。

## 传输策略

- 音频优先 datagram，过大或不可用时回退 subgroup stream；
- 视频关键帧使用可靠 subgroup stream；
- 视频 delta 默认 stream-first，可切换 datagram-first 做对照；
- 拥塞时只主动丢弃过期视频 delta，不主动丢音频和关键帧；
- 新观看者、等待关键帧或解码失败时通过信令请求关键帧。

这套策略已经实现，但 datagram-first 是否优于 stream-first 仍需要公网弱网样本验证，
不能仅凭功能接入状态判断收益。

## 尚未完成的验收

1. 固化摄像头、共享屏幕、观看、停止和设备释放的真实浏览器回归；
2. 在 macOS、Windows 和公网环境记录稳定的健康、弱网和恢复样本；
3. 完成第三方 draft-18 实现的 publish/subscribe/FETCH 互操作；
4. 校准 Relay pressure、QoE adaptation 和 datagram fallback 阈值；
5. 验证长时间播放、A/V 同步、断线重连和资源释放。

自动化脚本和采样字段见
[端到端延迟自动化](../testing/latency-automation.md)，人工记录使用
[公网压测模板](../public-test-record.md)。

## 本地联调

完整依赖和检查命令见 [开发指南](../development.md)。最短路径为：

```bash
docker compose up --build
```

Web Demo 默认访问 `http://127.0.0.1:5173`，Admin Console 默认访问
`http://127.0.0.1:5174`。
