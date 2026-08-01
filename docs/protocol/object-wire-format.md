# 当前媒体传输与数据包格式

本文档描述 MoqCast MVP 当前已经实现的媒体传输格式。

一句话概括：当前媒体不是直接传标准 MOQT 帧，而是在 WebTransport 单向 stream 上承载 MoqCast 私有 `MQC1` / `MQC2` object framing；每个 object 的 payload 是 WebCodecs 编码后的媒体字节。当前 Web Demo 已实现视频和音频，视频 payload 是 VP8 `EncodedVideoChunk` 的裸字节，音频 payload 是一个 8 字节 `MCA1` config header 加 Opus `EncodedAudioChunk` 字节。

字段、枚举和 delivery policy 的 machine-readable registry 见 [media-object-v2.schema.json](media-object-v2.schema.json)。Rust 的 `moqcast-core` 与 Web 的 `media-protocol.ts` 以它为同步基线；它描述的是临时 MQC2 映射，并不等同于 MOQT 控制帧。

## 传输层

当前媒体层使用 WebTransport：

```text
Web Publisher  -- WebTransport uni stream -->  Relay
Web Subscriber <-- WebTransport uni stream --  Relay
```

默认媒体 endpoint：

```text
https://127.0.0.1:4443/moq
```

连接 URL：

```text
publisher:  https://127.0.0.1:4443/moq?token=<mcdev-token>
subscriber: https://127.0.0.1:4443/moq?role=subscriber&token=<mcdev-token>
```

当前 Relay 行为：

- Publisher 连接后，Relay 接收客户端创建的 WebTransport unidirectional stream。
- Subscriber 连接后，Relay 主动打开一条 WebTransport unidirectional stream 下发媒体。
- Relay 从 publisher stream 中读取对象，按 track 分发给订阅同一 track 的 subscriber。
- Subscriber 如果不带 `track` query 参数，Relay 会下发所有 track；Web Demo 当前用这个模式同时接收音频和视频。
- Relay 对直播 fanout 复用收到的原始 stream frame，避免 decode 后再 re-encode。
- Relay 缓存每个 track 的 latest group：关键帧开启 group，后续同 group delta 追加进缓存。
- 新 subscriber 连接时，Relay 会先重放订阅 track 的 latest group，再继续下发实时对象。
- Relay 当前会对媒体 URL 中的 token 做最小 dev 校验：token 必须以 `mcdev.` 开头。
- MVP Relay 当前每个 namespace 只允许一个活跃 publisher；不同 tenant / room / publisher namespace 可并发。publisher 断开后会清理其对应 namespace 的 replay group。

当前还没有真实 MOQT `ANNOUNCE`、`SUBSCRIBE`、`OBJECT` 控制语义，订阅语义仍通过 WebTransport URL query 表达。

## Relay Stats

Relay 当前提供本地 JSON stats endpoint：

```http
GET http://127.0.0.1:4444/stats
```

响应包含：

- publisher/subscriber 总连接数和当前活跃数。
- ingest object/bytes。
- fanout object/bytes。
- replay object/bytes。
- dropped subscriber 数。
- 每个 replay group 的 namespace、track、group_id、objects、payload_bytes。

## Stream Frame

WebTransport 单向 stream 是字节流。为了在字节流中切出一个个媒体 object，当前 MVP 在每个 object 前加 4 字节长度前缀。

所有整数均为 big-endian。

| 字段 | 长度 | 说明 |
| --- | ---: | --- |
| `object_len` | 4 | 后续 `MQC1` 或 `MQC2` object 的字节长度 |
| `object` | N | 一个完整 MoqCast object |

伪代码：

```text
stream_frame = u32_be(object_len) || mqc1_object_bytes
```

Relay 使用 `StreamFrameDecoder` 处理半包和粘包：

1. 不足 4 字节时继续缓存。
2. 读出 `object_len`。
3. 当前 buffer 不足 `4 + object_len` 时继续缓存。
4. object 完整后调用 `MediaObject::decode_wire`。

单个 stream frame 当前最大为 `16 * 1024 * 1024` 字节。

## MQC1 / MQC2 Object

`MQC1` / `MQC2` object 是当前 MoqCast MVP 的私有媒体对象格式。它负责描述 track、group/object/sequence、时间戳、payload 类型和 payload 字节。新发送端默认使用 `MQC2`；接收端必须继续接受 `MQC1`。

`MQC1` 固定头长度是 56 字节；`MQC2` 固定头长度是 72 字节。

| 偏移 | 字段 | 长度 | 类型 | 当前含义 |
| ---: | --- | ---: | --- | --- |
| 0 | `magic` | 4 | bytes | ASCII `MQC1` 或 `MQC2` |
| 4 | `priority` | 1 | u8 | 对象优先级 |
| 5 | `payload_kind` | 1 | u8 | payload 类型 |
| 6 | `track_len` | 2 | u16 | UTF-8 track 名称长度 |
| 8 | `group_id` | 8 | u64 | group ID |
| 16 | `object_id` | 8 | u64 | group 内 object ID |
| 24 | `sequence` | 8 | u64 | track 内单调递增序号 |
| 32 | `send_timestamp_us` | 8 | u64 | object 进入媒体发送路径的 wall-clock 时间，微秒 |
| 40 | `duration_us` | 8 | u64 | duration，未知时为 `u64::MAX` |
| 48 | `payload_len` | 4 | u32 | payload 字节数 |
| 52 | `reserved` | 4 | u32 | 保留字段，当前写 0 |
| 56 | `capture_timestamp_us` | 8 | u64 | 仅 `MQC2`：采集源帧/音频样本的 wall-clock 时间 |
| 64 | `encode_timestamp_us` | 8 | u64 | 仅 `MQC2`：编码完成、object 组装时的 wall-clock 时间 |
| 56 / 72 | `track` | N | bytes | UTF-8 track 名称 |
| header + N | `payload` | M | bytes | 编码后的媒体或元数据 payload |

伪代码：

```text
mqc1_object =
  "MQC2"
  || u8(priority)
  || u8(payload_kind)
  || u16_be(track_len)
  || u64_be(group_id)
  || u64_be(object_id)
  || u64_be(sequence)
  || u64_be(send_timestamp_us)
  || u64_be(duration_us_or_u64_max)
  || u32_be(payload_len)
  || u32_be(0)
  || u64_be(capture_timestamp_us)
  || u64_be(encode_timestamp_us)
  || utf8(track)
  || payload
```

长度校验：

```text
object_len == header_len + track_len + payload_len
```

`MQC1` 没有扩展时间字段；解码时将其唯一的 `timestamp_us` 同时映射为 capture / encode / send 时间，使旧端的链路延迟指标保持可用。`MQC2` 的时间戳只用于 QoE 与链路观测，不替代编码 payload 自身的呈现时间戳。

## 枚举值

### priority

| 值 | 名称 | 说明 |
| ---: | --- | --- |
| 1 | `audio` | 音频对象 |
| 2 | `video_keyframe` | 视频关键帧对象 |
| 3 | `video_delta` | 视频 delta frame 对象 |
| 4 | `metadata` | 元数据对象，当前未使用 |

### payload_kind

| 值 | 名称 | 当前 payload |
| ---: | --- | --- |
| 1 | `encoded_video_chunk` | WebCodecs `EncodedVideoChunk` 字节，当前是 VP8 |
| 2 | `encoded_audio_batch` | WebCodecs `EncodedAudioChunk` 字节，当前是 Opus |
| 3 | `metadata_json` | 预留给 JSON 元数据，尚未实现 |

## 当前视频包格式

当前 Web Demo 的视频链路：

```text
MediaStreamTrack(VideoFrame)
  -> WebCodecs VideoEncoder(codec="vp8")
  -> EncodedVideoChunk
  -> chunk.copyTo(payload)
  -> MQC2 object(payload_kind=encoded_video_chunk)
  -> stream frame(u32 length prefix)
  -> WebTransport unidirectional stream
```

当前具体配置：

| 项 | 值 |
| --- | --- |
| codec | `vp8` |
| width | 1280 |
| height | 720 |
| fps | 30 |
| bitrate | 1,500,000 bps |
| latencyMode | `realtime` |
| keyframe interval | 约 2000 ms |
| track | `camera/main/video` |
| payload_kind | `encoded_video_chunk` |

关键帧映射：

```text
EncodedVideoChunk.type == "key"
  -> priority = video_keyframe
  -> group_id += 1
  -> object_id = 0
```

Delta frame 映射：

```text
EncodedVideoChunk.type == "delta"
  -> priority = video_delta
  -> group_id 不变
  -> object_id += 1
```

所有视频 chunk 都会递增：

```text
sequence += 1
```

`MQC2` 的三段时间戳都使用发布端 wall-clock 时间：

```text
(performance.timeOrigin + performance.now()) * 1000
```

其中 capture 在帧进入编码器前记录，encode 在编码回调中记录，send 在 object 写入 WebTransport 前记录。观看端以 capture 时间估算采集到接收的端到端延迟：

```text
now_ms - capture_timestamp_us / 1000
```

观看端传给 `VideoDecoder` 的 `EncodedVideoChunk.timestamp` 当前使用：

```text
sequence * duration_us
```

这样做是为了让解码时间戳保持单调，同时将 MQC 时间字段专用于链路延迟观测。

## 当前音频包格式

当前 Web Demo 的音频链路：

```text
MediaStreamTrack(AudioData)
  -> WebCodecs AudioEncoder(codec="opus")
  -> EncodedAudioChunk
  -> MCA1 config header + chunk.copyTo(payload)
  -> MQC2 object(payload_kind=encoded_audio_batch, priority=audio)
  -> stream frame(u32 length prefix)
  -> WebTransport unidirectional stream
```

当前具体配置：

| 项 | 值 |
| --- | --- |
| codec | `opus` |
| sampleRate | 48000 |
| channels | 2 |
| bitrate | 64,000 bps |
| track | `microphone/main/audio` |
| payload_kind | `encoded_audio_batch` |

当前音频 MVP 是 one `EncodedAudioChunk` -> one object。实际 `sampleRate` 和 `channels` 会根据发布端第一帧 `AudioData` 动态配置；表格中的 48kHz / 2ch 是信令期望值，不强制要求麦克风必须输出完全相同参数。

音频 payload 内部格式：

| 偏移 | 字段 | 长度 | 类型 | 当前含义 |
| ---: | --- | ---: | --- | --- |
| 0 | `magic` | 4 | bytes | 固定 ASCII `MCA1` |
| 4 | `sample_rate` | 2 | u16 | AudioEncoder/AudioDecoder 使用的采样率 |
| 6 | `channels` | 1 | u8 | 声道数 |
| 7 | `reserved` | 1 | u8 | 保留字段，当前写 0 |
| 8 | `chunk` | N | bytes | Opus `EncodedAudioChunk` 字节 |

字段名仍叫 `encoded_audio_batch`，是为了给后续多个 audio packet 合包保留语义空间。

## 当前接收和解码

观看端接收流程：

```text
WebTransport incomingUnidirectionalStreams
  -> 读取字节流
  -> 按 u32 object_len 切出 object
  -> 校验 MQC1/MQC2 fixed header 和长度
  -> 如果 payload_kind == encoded_video_chunk:
       等待 video_keyframe
       构造 EncodedVideoChunk
       VideoDecoder.decode()
       decoder output VideoFrame
       canvas.drawImage(frame)
  -> 如果 payload_kind == encoded_audio_batch:
       构造 EncodedAudioChunk
       AudioDecoder.decode()
       decoder output AudioData
       AudioBufferSourceNode 排队播放
```

如果观看端先收到 delta frame，会丢弃并继续等待关键帧。Relay 已实现 latest group 缓存，新 subscriber 连接后会先收到订阅 track 的当前 group，避免只重放旧关键帧导致参考帧缺失。

## 当前限制

- 这不是完整 MOQT wire format，只是 MoqCast MVP 私有 object framing。
- object 中没有 namespace，namespace 当前由 Relay 内部固定为 `tenant/demo/room/live_123/publisher/web_publisher`。
- 还没有真正的 publish/subscribe 控制消息。
- track 级订阅过滤当前通过 URL query 的 `track` 参数实现，尚未使用 MOQT subscribe 控制帧。
- Relay 通过媒体 token 校验签名、过期时间、角色与 tenant / room / publisher namespace；未配置共享 secret 时仅接受显式开发 token，不能用于公网。
- Web Demo 优先使用 AudioWorklet jitter buffer：累积约 40ms PCM 后起播，最多保留约 160ms；队列超限时丢最旧 PCM 以保护实时性。Worklet 会将输入 PCM 线性重采样到 AudioContext 采样率；仅在 AudioWorklet 不可用时回退到 AudioBufferSourceNode。
- payload 没有 codec config；codec 来自信令 `selected.video_codec` / `selected.audio_codec`，当前 Web Demo 固定 VP8 + Opus。
- 传输由 WebTransport/QUIC 加密；当前没有应用层 FEC、重传或乱序重组。Web Demo 已有 AudioWorklet jitter buffer 与有限 A/V 偏差校正。

## 后续演进方向

MVP 下一步应优先补：

- Relay token 签名校验、权限校验和 namespace 绑定。
- 低延迟音频 jitter/playout 和 A/V 同步。
- 与真实 MOQT draft 对齐的控制帧和 object 语义。
- 将 receive timestamp、decode timestamp、paint timestamp 纳入周期 QoE 上报；`MQC2` 已定义并携带 capture / encode / send 时间戳。
