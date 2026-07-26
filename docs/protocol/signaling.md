# 信令协议草案

MoqCast 主链路不使用 SDP。信令使用 JSON，负责会话、鉴权、端点发现、能力协商、房间事件和 track catalog。

## 创建 Session

```http
POST /v1/session
```

请求：

```json
{
  "role": "publisher",
  "tenant_id": "demo",
  "room_id": "live_123",
  "user_id": "user_456",
  "capabilities": {
    "transports": ["webtransport"],
    "moq_draft": "draft-18",
    "object_formats": ["encoded-frame"],
    "video_codecs": [
      {
        "codec": "avc1.4d0034",
        "width": 1280,
        "height": 720,
        "fps": 30,
        "bitrate_bps": 1500000
      }
    ],
    "audio_codecs": [
      {
        "codec": "opus",
        "sample_rate": 48000,
        "channels": 2
      }
    ],
    "tracks": ["camera/main/video", "microphone/main/audio"]
  }
}
```

响应：

```json
{
  "session_id": "00000000-0000-0000-0000-000000000000",
  "endpoint": "https://localhost:4443/moq",
  "namespace": {
    "tenant_id": "demo",
    "room_id": "live_123",
    "publisher_id": "user_456"
  },
  "token": "mct1.***",
  "selected": {
    "transport": "webtransport",
    "moq_draft": "draft-18",
    "object_format": "encoded-frame",
    "video_codec": "avc1.4d0034",
    "audio_codec": "opus"
  }
}
```

## 关闭 Session

```http
DELETE /v1/session/{session_id}
```

MVP 行为：

- 服务端从 session registry 删除该 session；启用 `MOQCAST_REGISTRY_PATH` 时会把 session 和 room catalog 落盘为 JSON 快照。
- 如果被删除的是 Publisher session，服务端会清理该 publisher 的 track catalog。
- 服务端向同房间广播对应的 `track.unpublished` 和 `session.closed`。
- 如果 session 不存在，当前仍返回 `200 OK`，方便前端重复关闭时保持幂等。
- 如果配置了 `MOQCAST_SIGNALING_SECRET`，`DELETE /v1/session/{session_id}` 和 `/v1/ws` 需要带签名 token；开发模式下仍可使用 `mcdev.*` dev token。

## WebSocket 事件

```json
{ "type": "room.snapshot", "tracks": [] }
{ "type": "track.published", "track": { "namespace": { "tenant_id": "demo", "room_id": "live_123", "publisher_id": "user_456" }, "track": "camera/main/video", "kind": "video", "codec": "vp8", "width": 1280, "height": 720, "fps": 30, "bitrate_bps": 1000000 } }
{ "type": "track.unpublished", "track": { "namespace": { "tenant_id": "demo", "room_id": "live_123", "publisher_id": "user_456" }, "track": "camera/main/video", "kind": "video", "codec": "vp8" } }
{ "type": "session.closed", "session_id": "00000000-0000-0000-0000-000000000000", "role": "publisher" }
{ "type": "video.keyframe.request", "publisher_id": "user_456", "track": "camera/main/video", "reason": "decoder_error", "requested_by": "00000000-0000-0000-0000-000000000000" }
{ "type": "subscriber.qoe.report", "session_id": "00000000-0000-0000-0000-000000000000", "publisher_id": "user_456", "track": "camera/main/video", "receive_kbps": 780.5, "decode_fps": 28.8, "paint_fps": 28.4, "latency_ms": 260, "decode_errors": 0, "waiting_for_keyframe": false, "relay_track_dropped_delta": 0, "relay_track_slow_subscribers": 0, "relay_subscriber_queued_objects": 0, "relay_subscriber_queued_bytes": 0, "relay_subscriber_slow_strikes": 0 }
{ "type": "publisher.adaptation.request", "publisher_id": "user_456", "track": "camera/main/video", "target_state": "congested", "reason": "subscriber_qoe_aggregate_congested", "sample_count": 3, "bad_sample_count": 2, "severe_sample_count": 0 }
```

MVP 当前 WebSocket 行为：

- 客户端连接 `/v1/ws?tenant_id=demo&room_id=live_123&role=publisher&publisher_id=user_456&session_id=...` 后，服务端立即发送当前房间的 `room.snapshot`。
- 服务端会按 `tenant_id + room_id` 隔离广播客户端发送的文本消息，形成房间级 MVP 事件总线。
- Signaling 服务端在内存里维护每个房间的 track catalog，新加入 Subscriber 可以从 `room.snapshot` 直接看到已发布 track。
- Publisher 发布时广播 `track.published`，主动停止时广播 `track.unpublished`，Subscriber 用它更新 track catalog。
- Publisher WebSocket 断开时，Signaling 服务端会清理该 publisher 在内存 track catalog 中的所有 track，并向同房间广播对应 `track.unpublished` 和 `session.closed`。
- 前端主动停止时会调用 `DELETE /v1/session/{session_id}`；如果浏览器刷新、关闭 Tab 或网络中断，WebSocket 断线清理会兜底。
- Subscriber 可发送 `video.keyframe.request`，服务端按 `publisher_id` 定向给目标 Publisher；缺少 `publisher_id` 时会尝试从 track catalog 反查。
- Subscriber 每 2s 发送 `subscriber.qoe.report`，其中包含观看端 QoE 和从 Relay stats 轮询得到的队列压力摘要。
- Signaling 服务端按 `room + publisher_id + track` 保留最近 8s QoE 样本；严重问题立即触发 adaptation request，普通拥塞需要达到当前活跃样本的一半。
- Signaling 服务端对每个 `room + publisher_id + track` 的 `publisher.adaptation.request` 做 6s 节流，并定向给目标 Publisher。
- 当前已经接入 session 鉴权 token、持久 room registry 和 Relay direct adaptation control endpoint，但仍属于 MVP 实现，后续需要继续验证公网部署和失败路径。

## QoE 判定

`subscriber.qoe.report` 的 MVP 判定规则：

| 条件 | 判定 |
|---|---|
| `waiting_for_keyframe = true` | Severe |
| `decode_errors >= 3` | Severe |
| `latency_ms >= 1200` | Severe |
| `paint_fps > 0 && paint_fps < 12` | Congested |
| `decode_fps > 0 && decode_fps < 12` | Congested |
| `latency_ms >= 700` | Congested |
| `receive_kbps > 0 && receive_kbps < 250` | Congested |
| `relay_subscriber_slow_strikes >= 8` | Severe |
| `relay_subscriber_queued_objects >= 48` | Severe |
| `relay_subscriber_queued_bytes >= 786432` | Severe |
| `relay_track_dropped_delta > 0` | Congested |
| `relay_track_slow_subscribers > 0` | Congested |
| `relay_subscriber_slow_strikes > 0` | Congested |
| `relay_subscriber_queued_objects >= 16` | Congested |
| `relay_subscriber_queued_bytes >= 262144` | Congested |

聚合规则：

- 最近样本窗口：8s。
- Severe 样本数大于 0 时触发 `target_state = "severe"`。
- 否则 Congested 及以上样本数达到活跃样本数的一半时触发 `target_state = "congested"`。
- 触发后该 track 进入 6s 冷却期。

## Relay 控制面信号

Relay 可以直接向 Signaling 上报队列压力：

```http
POST /v1/control/adaptation
Authorization: Bearer ${MOQCAST_CONTROL_TOKEN}
```

请求：

```json
{
  "tenant_id": "demo",
  "room_id": "live_123",
  "publisher_id": "user_456",
  "track": "camera/main/video",
  "target_state": "congested",
  "reason": "relay_queue_dropped_delta",
  "queued_objects": 16,
  "queued_bytes": 262144,
  "dropped_delta": 1,
  "slow_subscribers": 1,
  "slow_strikes": 2
}
```

MVP 行为：

- Signaling 接收后转换为 `publisher.adaptation.request`，定向推给目标 Publisher。
- 如果配置了 `MOQCAST_CONTROL_TOKEN`，Relay 必须使用 Bearer token。
- Relay 侧对同一 `tenant + room + publisher + track` 做 6s 节流，避免连续压力事件刷屏。
