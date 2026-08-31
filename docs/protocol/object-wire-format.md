# MoqCast MOQT 媒体映射

MoqCast 的媒体传输使用 IETF MOQT `draft-18` 语义，不再使用私有 object framing 或固定长度前缀。

## Track 与请求

每条 track 都有 MOQT Full Track Name：

```text
namespace = ("tenant", tenantId, "room", roomId, "publisher", publisherId)
track     = "camera/main/video" | "microphone/main/audio"
```

发布端在 bidirectional request stream 上发 `PUBLISH`，Relay 使用 token 对 namespace 授权并回 `PUBLISH_OK`。观看端在独立 bidirectional request stream 上发 `SUBSCRIBE`，Relay 回 `SUBSCRIBE_OK` 和 session-local Track Alias。URL query 不参与 track 选择。

## 媒体对象

当前内部 profile 的可靠媒体对象为一个 object 一个 MOQT `SUBGROUP_HEADER` unidirectional stream：

```text
SUBGROUP_HEADER(track_alias, group_id, subgroup_id=0, publisher_priority)
  Object ID Delta
  Object Payload Length
  Opaque Application Payload
```

音频和视频关键帧优先级更高。视频 delta 优先走标准 `OBJECT_DATAGRAM` 路径，datagram 不可用或过大时回退到 subgroup；不存在自定义 datagram 格式。

## Opaque Application Payload v3

MOQT 定义 delivery metadata，而 codec payload、WebCodecs 生命周期时间与 payload kind 属于应用层。MoqCast 的 opaque payload 是：

| Offset | 字段 | 长度 | 说明 |
|---:|---|---:|---|
| 0 | `version` | 1 | 固定 `3`；不兼容 v1/v2 |
| 1 | `payload_kind` | 1 | 1=video, 2=audio, 3=metadata |
| 2 | `sequence` | 8 | 应用调试与 QoE 顺序号 |
| 10 | `capture_timestamp_us` | 8 | 发布端 wall-clock capture 时间 |
| 18 | `encode_timestamp_us` | 8 | 编码完成时间 |
| 26 | `send_timestamp_us` | 8 | Publisher 开始发送 object 的时间 |
| 34 | `relay_ingest_timestamp_us` | 8 | Relay 完成接收/解码 object 的时间 |
| 42 | `relay_fanout_timestamp_us` | 8 | Relay 开始向 Subscriber 入队广播的时间 |
| 50 | `duration_us` | 8 | `u64::MAX` 表示未知 |
| 58 | payload | 剩余 | WebCodecs 编码字节 |

视频 payload 是 VP8 `EncodedVideoChunk` 字节；音频 payload 是 `MCA1` codec config header 加 Opus chunk。Relay 将 payload 视为 opaque，不拆分或修改它。

字段 registry 见 [media-object-v3.schema.json](media-object-v3.schema.json)。实施边界、缺失的 `FETCH` 和标准 datagram 计划见 [moqt-migration.md](moqt-migration.md)。v3 是当前唯一支持的应用 payload 版本；v1/v2 客户端不再兼容。
