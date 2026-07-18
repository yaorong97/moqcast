# 当前信令协议

本文档描述 MoqCast MVP 当前已经实现的信令，而不是最终生产协议。

当前信令不使用 SDP。信令只负责创建 session、返回媒体端点、返回 WebTransport 自签名证书 hash、返回能力选择结果，以及提供一个用于调试的 WebSocket 房间事件通道。

## 服务地址

默认地址：

```text
http://127.0.0.1:8080
```

启动命令：

```bash
cargo run -p moqcast-signaling --bin moqcast-signaling-server
```

可配置环境变量：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `MOQCAST_SIGNALING_ADDR` | `127.0.0.1:8080` | 信令 HTTP/WebSocket 监听地址 |
| `MOQCAST_MEDIA_ENDPOINT` | `https://127.0.0.1:4443/moq` | 返回给客户端的媒体 WebTransport endpoint |
| `MOQCAST_WEB_ORIGIN` | `https://127.0.0.1:5173` | CORS 允许的 Web Demo origin |
| `MOQCAST_MEDIA_CERT_PEM` | `dev-certs/moqcast-relay.cert.pem` | Relay 证书路径，用于生成 `media_certificate_hash` |

## 健康检查

```http
GET /healthz
```

响应：

```text
ok
```

## 创建 Session

```http
POST /v1/session
content-type: application/json
```

### 请求字段

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `role` | string | `publisher` 或 `subscriber` |
| `tenant_id` | string | 租户 ID，Demo 固定使用 `demo` |
| `room_id` | string | 房间 ID，Demo 固定使用 `live_123` |
| `user_id` | string | 用户 ID，Web Demo 使用 `web_<random>` |
| `capabilities` | object | 客户端能力 |
| `capabilities.transports` | string[] | 当前 Demo 发送 `["webtransport"]` |
| `capabilities.moq_draft` | string | 当前 Demo 发送 `draft-18` |
| `capabilities.object_formats` | string[] | 当前 Demo 发送 `["encoded-frame"]` |
| `capabilities.video_codecs` | object[] | 视频能力列表，当前 Demo 使用 VP8 |
| `capabilities.audio_codecs` | object[] | 音频能力列表，当前 Demo 声明 Opus，但音频链路尚未实现 |
| `capabilities.tracks` | string[] | 发布者声明 track；订阅者当前发送空数组 |

Publisher 请求示例：

```json
{
  "role": "publisher",
  "tenant_id": "demo",
  "room_id": "live_123",
  "user_id": "web_abcd1234",
  "capabilities": {
    "transports": ["webtransport"],
    "moq_draft": "draft-18",
    "object_formats": ["encoded-frame"],
    "video_codecs": [
      {
        "codec": "vp8",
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

Subscriber 请求示例：

```json
{
  "role": "subscriber",
  "tenant_id": "demo",
  "room_id": "live_123",
  "user_id": "web_efgh5678",
  "capabilities": {
    "transports": ["webtransport"],
    "moq_draft": "draft-18",
    "object_formats": ["encoded-frame"],
    "video_codecs": [
      {
        "codec": "vp8",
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
    "tracks": []
  }
}
```

### 响应字段

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `session_id` | UUID string | 服务端生成的 session ID |
| `endpoint` | string | 媒体 WebTransport endpoint |
| `namespace` | object | 当前 session 对应 namespace |
| `namespace.tenant_id` | string | 租户 ID |
| `namespace.room_id` | string | 房间 ID |
| `namespace.publisher_id` | string | 当前实现直接使用请求中的 `user_id` |
| `token` | string | dev 媒体 token，当前以 `mcdev.` 开头 |
| `media_certificate_hash` | number[] \| null | Relay 证书 SHA-256 bytes，用于浏览器 `serverCertificateHashes` |
| `selected` | object | 服务端选择的传输和编解码结果 |

响应示例：

```json
{
  "session_id": "7c7b0634-a0c0-4416-9d26-6bc270efd308",
  "endpoint": "https://127.0.0.1:4443/moq",
  "namespace": {
    "tenant_id": "demo",
    "room_id": "live_123",
    "publisher_id": "web_abcd1234"
  },
  "token": "mcdev.role=publisher;tenant=demo;room=live_123;publisher=web_abcd1234;session=7c7b0634-a0c0-4416-9d26-6bc270efd308",
  "media_certificate_hash": [56, 44, 204, 89],
  "selected": {
    "transport": "webtransport",
    "moq_draft": "draft-18",
    "object_format": "encoded-frame",
    "video_codec": "vp8",
    "audio_codec": "opus"
  }
}
```

注意：上面 `media_certificate_hash` 示例被截断，真实响应是 32 个字节。

## WebSocket 信令

```http
GET /v1/ws
```

当前行为：

1. 客户端建立 WebSocket 连接。
2. 服务端立即发送一个房间快照 `room.snapshot`，其中包含当前内存 Track Catalog。
3. 发布者创建 session 时，信令服务会根据 capabilities 中的 `tracks` 注册 track，并向 WebSocket 广播 `track.published`。
4. 服务端 echo 客户端发送的文本消息。
5. 服务端响应 ping/pong。

当前快照：

```json
{
  "type": "room.snapshot",
  "tracks": [
    {
      "namespace": {
        "tenant_id": "demo",
        "room_id": "live_123",
        "publisher_id": "web_abcd1234"
      },
      "track": "camera/main/video",
      "kind": "video",
      "codec": "vp8",
      "width": 1280,
      "height": 720,
      "fps": 30,
      "bitrate_bps": 1500000
    }
  ]
}
```

当前 WebSocket 还没有 session 绑定和 token 校验；Track Catalog 是信令服务内存态，服务重启会丢失。

## 媒体连接 URL

Publisher 当前连接：

```text
https://127.0.0.1:4443/moq?token=dev-token
```

Subscriber 当前连接：

```text
https://127.0.0.1:4443/moq?role=subscriber&track=camera%2Fmain%2Fvideo&token=dev-token
```

Relay 当前通过 URL 中是否包含 `role=subscriber` 判断连接角色，通过 `track` 参数做订阅过滤，并对 `token` 做最小 dev 校验：必须以 `mcdev.` 开头。

## 当前限制

- `token` 是 dev token，没有过期时间、签名和权限声明。
- 信令服务没有持久化 session，也没有房间状态存储。
- WebSocket 没有绑定 session，也没有鉴权。
- `track.unpublished`、权限变化等事件尚未实现。
- 能力协商当前只是选择请求里的第一个 video/audio codec，没有做兼容性判断。

## 下一步协议补齐

MVP 下一步应补齐：

- session token 签名、过期时间、Relay 权限校验和 namespace 绑定。
- Track Catalog 持久化或接入外部控制面状态。
- WebSocket 事件：`track.unpublished`、`session.closed`、权限变化。
- Subscriber 通过标准 MOQT subscribe 控制帧发送要订阅的 track。
