# 信令协议

[English](../../protocol/signaling.md) · **简体中文** · [文档导航](../README.md)

最后更新：2026-10-12。

MoqCast 主链路不使用 SDP。信令使用 JSON，负责会话、鉴权、端点发现、能力协商、房间事件和 track catalog。

发布、观看、停止及恢复流程的时序图见 [信令连接与交互时序](signaling-interactions.md)。

观看端可先调用 `GET /v1/catalog?tenant_id=...&room_id=...` 获取当前目录，再把选中的
`publisher_id` 放入一次 `POST /v1/session` 请求。目录发现不会创建临时媒体 session。

## 创建 Session

```http
POST /v1/session
```

请求：

```json
{
  "schema_version": 1,
  "role": "publisher",
  "tenant_id": "demo",
  "room_id": "live_123",
  "user_id": "user_456",
  "capabilities": {
    "transports": ["webtransport"],
    "moq_draft": "draft-23",
    "object_formats": ["opaque"],
    "media_protocols": ["moqt"],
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
  "schema_version": 1,
  "session_id": "00000000-0000-0000-0000-000000000000",
  "endpoint": "https://localhost:4443/moq",
  "namespace": {
    "tenant_id": "demo",
    "room_id": "live_123",
    "publisher_id": "user_456"
  },
  "token": "mct1.***",
  "signaling_ticket": "single-use-websocket-ticket",
  "congestion_policy": {
    "write_sample_window": 64,
    "guarded_write_p95_ms": 60,
    "congested_write_p95_ms": 120,
    "severe_write_p95_ms": 250,
    "guarded_rtt_ms": 250,
    "congested_rtt_ms": 500,
    "severe_rtt_ms": 1000,
    "guarded_loss_per_mille": 10,
    "congested_loss_per_mille": 30,
    "severe_loss_per_mille": 100,
    "severe_pto_count": 3,
    "send_rate_safety_margin_per_mille": 800,
    "guarded_pending_objects": 4,
    "congested_pending_objects": 6,
    "severe_pending_objects": 8,
    "guarded_object_age_ms": 300,
    "congested_object_age_ms": 600,
    "severe_object_age_ms": 1000,
    "max_pending_objects": 8,
    "guarded_pending_limit": 6,
    "congested_pending_limit": 4,
    "severe_pending_limit": 1,
    "normal_delta_max_age_ms": 250,
    "guarded_delta_max_age_ms": 180,
    "congested_delta_max_age_ms": 120,
    "severe_delta_max_age_ms": 80,
    "guarded_video_profile_downshift_steps": 1,
    "congested_video_profile_downshift_steps": 2,
    "severe_video_profile_downshift_steps": 3,
    "guarded_video_bitrate_scale_per_mille": 800,
    "congested_video_bitrate_scale_per_mille": 600,
    "severe_video_bitrate_scale_per_mille": 400,
    "promote_hold_ms": 500,
    "recovery_hold_ms": 15000,
    "profile_min_switch_interval_ms": 1000,
    "profile_downgrade_hold_ms": 500,
    "profile_upgrade_hold_ms": 45000
  },
  "selected": {
    "transport": "webtransport",
    "moq_draft": "draft-23",
    "object_format": "opaque",
    "media_protocol": "moqt",
    "video_codec": "avc1.4d0034",
    "audio_codec": "opus",
    "allowed_video_profiles": [
      {
        "codec": "avc1.4d0034",
        "width": 1280,
        "height": 720,
        "fps": 30,
        "bitrate_bps": 1500000
      }
    ]
  }
}
```

`congestion_policy` 的完整字段由 `schemas/protocol/v1/create-session-response.schema.json` 和
`schemas/protocol/v1/congestion-policy.default.json` 定义。

`selected.media_protocol` 是应用媒体映射的显式协商字段。当前唯一支持值为 `moqt`，对应 MOQT draft-23 的内部 PUBLISH/SUBSCRIBE/subgroup profile。

## 关闭 Session

```http
DELETE /v1/session/{session_id}
```

MVP 行为：

- 请求必须携带该 session 的媒体 token：`Authorization: Bearer <token>`。服务端校验 token 签名/过期时间（开发模式仅接受显式 `mcdev.*` token）并比对 session、role 和 namespace；session 已经被关闭时，同一有效 token 的重复 `DELETE` 仍返回 `200 OK`。
- 服务端从内存 session registry 删除该 session；启用 `registry_path` 时只把 room revision 游标落盘。活跃 track、session 和 WebSocket 都不会跨重启恢复。
- 如果被删除的是 Publisher session，服务端会清理该 publisher 的 track catalog。
- 服务端向同房间广播对应的 `track.unpublished` 和 `session.closed`。
- 如果 session 不存在，当前仍返回 `200 OK`，方便前端重复关闭时保持幂等。
- WebSocket 使用一次性 `signaling_ticket`，session 删除使用媒体 token 鉴权；session 创建可通过 trusted gateway secret 绑定业务身份。未配置 gateway secret 时，`POST /v1/session` 属于本地开发兼容模式，应仅部署在可信 HTTPS 边界之后。

### 媒体 Token 验证

配置 `auth.media_token_secret` 后，Signaling 会签发有过期时间的 `mct1` HMAC token，Relay 必须配置**相同的值**才能接受媒体连接。Relay 会校验签名、过期时间、token 内 role 与 URL role，并从 token claims 绑定 tenant / room / publisher namespace。未配置 secret 时仅用于本地开发，双方使用显式 `mcdev.*` token；公网部署不得省略该配置。

## WebSocket 事件

| 方向 | 事件 | 用途 |
|---|---|---|
| 客户端 → 服务端 | `track.published`、`track.unpublished` | 单条 track 通告或撤销，保留现有入口。 |
| 客户端 → 服务端 | `tracks.published`、`tracks.unpublished` | `payload.tracks` 批量通告或撤销；服务端应用后广播一次完整快照。 |
| 客户端 → 服务端 | `video.keyframe.request` | 观看端请求其 session 绑定的发布端发送关键帧。 |
| 客户端 → 服务端 | `subscriber.qoe.report`、`publisher.telemetry.report` | QoE 和发布遥测。 |
| 服务端 → 客户端 | `room.snapshot` | 初始目录、批量变更结果或接收滞后后的目录同步。 |
| 服务端 → 客户端 | `track.published`、`track.unpublished` | 单条目录变更和清理产生的增量。 |
| 服务端 → 客户端 | `session.closed` | 发布 session 结束，广播给同房间连接。 |
| 服务端 → 发布端 | `video.keyframe.request`、`publisher.adaptation.request` | 服务端验证身份后定向发送的控制请求。 |

下面是三条独立的 WebSocket 消息：

```json
{
  "schema_version": 1,
  "type": "room.snapshot",
  "payload": { "revision": 0, "tracks": [] }
}
```

```json
{
  "schema_version": 1,
  "type": "track.published",
  "payload": {
    "revision": 1,
    "track": {
      "namespace": {
        "tenant_id": "demo",
        "room_id": "live_123",
        "publisher_id": "user_456"
      },
      "track": "camera/main/video",
      "kind": "video",
      "codec": "h264",
      "width": 1280,
      "height": 720,
      "fps": 30,
      "bitrate_bps": 1000000
    }
  }
}
```

```json
{
  "schema_version": 1,
  "type": "publisher.adaptation.request",
  "payload": {
    "publisher_id": "user_456",
    "track": "camera/main/video",
    "target_state": "congested",
    "source": "subscriber_qoe",
    "reason": "paint_fps_low",
    "sample_count": 3,
    "bad_sample_count": 2,
    "severe_sample_count": 0,
    "max_score": 55,
    "avg_score": 41
  }
}
```

所有 WebSocket 消息都使用 `{schema_version, type, payload}` envelope。完整 client/server
事件结构以 `schemas/protocol/v1/client-signaling-message.schema.json` 和
`server-signaling-message.schema.json` 为准；前端必须先通过生成 validator，再转换为领域事件。
Web SDK 与 Rust native client 使用同一套 envelope 和 `moqcast-core` 事件模型，不再维护独立的
flat JSON 方言。

MVP 当前 WebSocket 行为：

- 客户端连接 `/v1/ws?session_id=...&ticket=...` 后，服务端消费 session 响应中一次性的 `signaling_ticket`，并只从 server-side session record 取得 tenant、room、role 和 publisher 身份；缺失、失效、不匹配或已使用的 ticket 会收到 `401`。媒体 token 不会再出现在 WebSocket URL 中。验证成功后服务端立即发送当前房间的 `room.snapshot`，其中包含单调递增的 `revision`；客户端可将后续 `track.*` 视为目录增量，并在重连或接收滞后后以 snapshot 重新同步。
- 服务端按 `tenant_id + room_id` 隔离事件。经认证和授权后，服务端用 canonical 协议对象重新编码事件；不会把客户端原始文本直接转发给其他连接。
- Signaling 服务端维护每个房间的活跃 track catalog。设置 `registry_path=/data/moqcast/registry.json` 时，v2 文件只保存 revision 游标，并在 track 发布、取消发布和 Publisher 断连清理后以原子替换方式写回。文件缺失、损坏或版本不支持时会记录告警并以空状态启动；v1 文件中的旧 track 会被丢弃。
- 单条 Publisher 目录变更广播带 revision 的 `track.published` / `track.unpublished`。批量变更完成后广播一次 `room.snapshot`，session 清理仍按 track 广播 `track.unpublished`。房间变空时 revision 不重置。历史游标被回收后，未知房间的空快照使用已回收游标的最大值，首次发布的 revision 可能大于 1。客户端应按大小比较 revision，允许序号跳跃。
- 客户端以 `room.snapshot.revision` 建立目录基线，并忽略 revision 小于或等于当前值的 `track.*`，避免订阅和首个 snapshot 之间的重复事件被应用两次。
- 只有 Publisher session 可以变更 track catalog，且 event 中 namespace 必须和该 session 的 room/publisher 完全一致；Subscriber 的 keyframe request 和 QoE report 也只能指向其 session 绑定的 publisher。
- 每个 track 还绑定发布它的 session。Publisher WebSocket 断开时只清理该 session 拥有的 track；旧连接的延迟清理不会删除同一 Publisher 新 session 的 track。
- 前端主动停止时会调用 `DELETE /v1/session/{session_id}`；如果浏览器刷新、关闭 Tab 或网络中断，WebSocket 断线清理会兜底。
- Subscriber 可发送 `video.keyframe.request`，服务端按 `publisher_id` 定向给目标 Publisher；缺少 `publisher_id` 时会尝试从 track catalog 反查。
- Subscriber 每 2s 发送 `subscriber.qoe.report`，其中包含观看端 QoE 和从 Relay stats 轮询得到的队列压力摘要。
- `receive_latency_ms`、`decode_latency_ms` 与 `paint_latency_ms` 均以应用层采集时间为起点；MOQT payload 本身保持 opaque，Relay ingest/fanout 时间戳通过独立统计字段提供。
- `audio_playout_queue_ms` 是浏览器 AudioWorklet jitter buffer 的当前 PCM 队列时长；`audio_playout_latency_ms` 以应用层采集时间为起点估算音频进入输出队列时的总延迟；`av_sync_skew_ms` 为视频绘制延迟减音频输出延迟，正值表示视频较音频晚。underflow / dropped 字段为距上次报告的增量 PCM frame 数；`av_sync_corrections` 是客户端在音频明显落后时限频裁剪少量旧 PCM 的计数。视频较慢时客户端不做强制 seek，而由 jitter buffer 与关键帧恢复保持时钟连续。
- Signaling 服务端按 `room + publisher_id + track` 保留最近 8s QoE 样本；严重问题立即触发 adaptation request，普通拥塞需要达到当前活跃样本的一半。
- Signaling 服务端对每个 `room + publisher_id + track` 的 `publisher.adaptation.request` 做 6s 节流，并定向给目标 Publisher。
- 当前已经接入 session 鉴权 token、持久化 room revision，以及基于 Relay stats 快照的 adaptation 控制链路；仍需继续验证公网部署和阈值。

`POST /v1/session` 目前接收的 tenant、room、user 等业务身份仍由调用方提供；生产环境需要在该入口前接入业务登录态、JWT/JWKS 或 API gateway，并据此生成请求字段，而不是直接信任浏览器提交值。

### Trusted gateway 身份边界

如果配置 `auth.session_creation_secret`，`POST /v1/session` 必须由可信 API gateway 调用，并携带：

```http
Authorization: Bearer <session_creation_secret>
X-MoqCast-Tenant-Id: demo
X-MoqCast-Room-Id: live_123
X-MoqCast-User-Id: user_456
X-MoqCast-Publisher-Id: publisher_789
```

服务端会用这些已认证头覆盖 JSON 中的 `tenant_id`、`room_id`、`user_id` 和订阅目标 publisher；Publisher 请求则强制以自己的 `user_id` 发布。缺失、错误或不合法的头会拒绝请求。该 secret 只能保存在 gateway/服务端，不能下发给浏览器。未配置时仍是本地开发兼容模式。

无论是否开启 gateway，session 创建都会校验身份字段长度与控制字符，并只接受 `webtransport`、`draft-23` 和 `opaque` 的能力组合。`opaque` 表示 MOQT 原样传输应用 payload，不附加 MoqCast 私有媒体头；其他 draft 或对象格式不会协商成功。能力列表、视频尺寸/FPS/码率以及音频采样率/声道数均有服务端上限；不合法请求返回 `400`。

`POST /v1/session` 的响应包含短期媒体 token，因此会返回 `Cache-Control: no-store` 与 `Pragma: no-cache`；API gateway 不应缓存或记录响应体中的 token。

### 视频 Profile 协商

发布端在 `capabilities.video_codecs` 中声明可用 encoder profile。Session 响应的
`selected.allowed_video_profiles` 是控制面允许的子集；发布端只能使用不超过其中任一
profile 的分辨率、帧率和码率。信令服务可用 YAML 配置字段设置上限：

- `video.max_width`
- `video.max_height`
- `video.max_fps`
- `video.max_bitrate_bps`

未配置服务端上限时不会额外限制。Web Demo 在发布前应用白名单：本地配置不被允许时回退到允许的内置 profile；没有可用档位（包括空白名单）时拒绝启动发布。运行中的自适应切档也必须符合白名单。

## QoE 判定

`subscriber.qoe.report` 的 MVP 判定规则：

| 条件 | 判定 |
|---|---|
| `waiting_for_keyframe = true` | Severe |
| `decode_errors >= 3` | Severe |
| `receive_latency_ms >= 1200`，或 `decode_latency_ms >= 1400`，或 `paint_latency_ms >= 1500` | Severe |
| `paint_fps > 0 && paint_fps < 12` | Congested |
| `decode_fps > 0 && decode_fps < 12` | Congested |
| `receive_latency_ms >= 700`，或 `decode_latency_ms >= 850`，或 `paint_latency_ms >= 950` | Congested |
| `audio_playout_queue_ms >= 140`，或本周期 underflow / dropped PCM frame >= 960 | Congested |
| 本周期 audio jitter underflow PCM frame >= 4800 | Severe |
| `receive_kbps > 0 && receive_kbps < 250` | Congested |
| `relay_subscriber_slow_strikes >= 8` | Severe |
| `relay_subscriber_queued_objects >= 48` | Severe |
| `relay_subscriber_queued_bytes >= 786432` | Severe |
| 本周期 `relay_track_dropped_delta` 增量大于 0 | Congested |
| 本周期 `relay_track_slow_subscribers` 增量大于 0 | Congested |
| `relay_subscriber_slow_strikes > 0` | Congested |
| `relay_subscriber_queued_objects >= 16` | Congested |
| `relay_subscriber_queued_bytes >= 262144` | Congested |

聚合规则：

- 最近样本窗口：8s。
- `decode_errors` 或 Relay severe queue 属于硬故障，可立即触发 `target_state = "severe"`。
- 单观看者普通 Severe/Congested 需要连续两次坏报告；多观看者需要至少两条且达到活跃样本多数。
- Relay pressure 同样需要连续窗口或多数样本确认，首个累计快照只建立差值基线。
- 触发后该 track 进入 6s 冷却期。

## Relay 控制面信号

当前没有 Relay 主动调用的 adaptation HTTP endpoint。Signaling 的
`RelayStatsService` 每 2 秒读取 Relay `GET /stats`，把同一份原始快照交给管理读模型和
`RelayPressureWindow`，再由后者提供统一的压力窗口：

- 管理 API 的 room/stream/queue 投影；
- per-track 累计计数器差值窗口；
- subscriber 当前队列压力；
- `publisher.adaptation.request` 的 Relay pressure 输入。

Relay 压力感知和通知默认持续运行，与管理后台统一使用 `relay.stats_url` 作为统计源，
无需服务端开关，也不依赖管理 API。发布端自行决定是否调整编码参数：CLI 的
`rate_control.mode`、Web 的 `rateControlMode` 为 `enforced` 时执行自动调整；
`shadow` 和 `off` 继续接收压力信息但不调整编码器。管理请求本身不会访问 Relay。快照超过 6 秒
未成功更新时，管理 API 将 `relay_available` 设为 `false`；成功轮询后自动恢复。

Relay 的累计 datagram/stream/slow 指标必须先转换为相邻快照差值，避免历史累计值在
每次轮询时重复触发压力。队列 objects/bytes 和 `slow_strikes` 是当前状态，直接参与判定。
Relay 按上表的队列阈值将 Normal、Congested、Severe 分别编码为 0、1、8。
QoE 连续上报相同的非零 `relay_subscriber_slow_strikes` 时，持续计入当前压力。
