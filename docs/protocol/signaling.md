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
  "token": "dev-token",
  "selected": {
    "transport": "webtransport",
    "moq_draft": "draft-18",
    "object_format": "encoded-frame",
    "video_codec": "avc1.4d0034",
    "audio_codec": "opus"
  }
}
```

## WebSocket 事件

```json
{ "type": "room.snapshot", "tracks": [] }
{ "type": "track.published", "namespace": "tenant/demo/room/live_123/publisher/user_456", "track": "camera/main/video" }
{ "type": "track.unpublished", "namespace": "tenant/demo/room/live_123/publisher/user_456", "track": "camera/main/video" }
{ "type": "quality.request", "track": "camera/main/video", "layer": "720p" }
{ "type": "session.closed", "reason": "publisher_left" }
```

MVP 当前 WebSocket 行为：

- 客户端连接 `/v1/ws` 后，服务端立即发送 `room.snapshot`。
- 服务端会 echo 客户端发送的文本消息，方便前端调试状态机。
- 后续会把 WebSocket 接入真实 room registry 和 track catalog。
