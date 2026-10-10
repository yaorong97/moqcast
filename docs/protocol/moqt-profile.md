# MoqCast MOQT Profile 与媒体对象格式

最后更新：2026-10-10。

本文定义 MoqCast 使用的 draft-18 子集、track 映射及应用 payload 布局。

## 目标

- 保持 Web 播放、发布、Relay 转发和首帧缓存的当前行为。
- 把可互操作边界收紧成可测试、可演进的固定契约。
- 让后续拥塞控制和多节点拓扑建立在稳定 wire 语义上。

## 分层

MoqCast 只把 MOQT 用在传输层和对象分发层。应用层语义仍由 `encoded-frame-v3` payload 承载。

```text
WebCodecs encoded chunk
  -> MoqCast encoded-frame-v3 application payload
  -> MOQT subgroup object 或 OBJECT_DATAGRAM
  -> WebTransport / QUIC
```

## 固定版本

- 信令 JSON schema：`1`，请求、响应和 WebSocket envelope 必须匹配。
- 传输草案：`draft-18`
- 应用媒体映射：`moqt`
- 应用 payload 版本：`3`（当前唯一支持版本；不兼容 v1/v2 客户端）

## 版本演进与兼容边界

当前不提供跨 schema、MOQT draft 或 payload 版本的自动协商和滚动升级。删除或重命名
必填 JSON 字段、改变类型或字段语义、改变 WebSocket envelope 时，需要新 schema version
或明确的兼容策略。改变 58 字节 payload 头布局、字段单位、`payload_kind` 或 codec
封装时，需要提升 payload version。切换 MOQT draft，或改变 request stream、Track Alias、
subgroup、FETCH 和 OBJECT_DATAGRAM 的 wire 语义时，需要定义新的 MOQT profile。

只改内部实现、保持序列化字段和 wire 语义不变，不需要提升协议版本。发布前应生成 Schema、
运行 Rust/Web contract 测试，并验证 Web、Linux、Android 需要支持的组合。服务端四个
镜像使用同一 release tag；协议变化时整体升级或回滚，并验证实际 publish/subscribe。
第三方 draft-18 互操作尚未完成，仓库内 profile 一致不表示已通过外部实现验证。

## 必须支持的 wire 语义

- `SETUP` control stream。
- `PUBLISH`、`SUBSCRIBE`、`REQUEST_OK`、`REQUEST_ERROR`、`PUBLISH_DONE`。
- client-even / server-odd request ID 分配。
- draft-18 参数 type-delta 编码。
- Track Properties KVP 解码。
- `FETCH` 的 standalone / relative-joining / absolute-joining 三种形态。
- `FETCH_OK` 与 `FETCH_HEADER`。
- `SUBGROUP_HEADER` one-object-per-subgroup。
- 标准 `OBJECT_DATAGRAM` type `0x00`。

## Track 与媒体对象

Full Track Name 的 namespace 为 `("tenant", tenantId, "room", roomId, "publisher", publisherId)`，
track 是应用层字符串，例如 `camera/main/video` 或 `microphone/main/audio`。Relay 按媒体
token 对 namespace 授权；URL query 不选择 track，Track Alias 只在当前 MOQT session 内有效。

发布端在独立的双向 request stream 上发送 `PUBLISH`；观看端发送 `SUBSCRIBE`，由 Relay
返回 `SUBSCRIBE_OK` 和 Track Alias。可靠媒体对象采用一个 object 一个
`SUBGROUP_HEADER` 单向 stream：

```text
SUBGROUP_HEADER(track_alias, group_id, subgroup_id=0, publisher_priority)
  Object ID Delta
  Object Payload Length
  Opaque Application Payload
```

每条 live subgroup stream 必须仅包含一个完整对象并以正常 FIN 结束。接收端在验证 FIN 后
才交付该对象；第二个 subgroup header、尾随字节、截断 EOF 或 reset 均不能当作合法对象。
单流错误不阻塞其他流，接收端采用有上限的并行 reader。`PUBLISH_DONE.stream_count` 统计
该 track 实际打开的媒体 stream（包括随后 reset 的流），不计 datagram 和 FETCH stream。

这是恢复既有 profile 契约，不改变 schema、draft 或 payload version；此前在长期 stream 上
串联完整 subgroup header 的实现不提供兼容模式。发布端、Relay 和订阅端应同步升级，
不依赖新旧实现混合部署。第三方互通仍须单独验证。

音频优先使用标准 `OBJECT_DATAGRAM`，视频关键帧使用可靠 subgroup stream；视频 delta
默认 stream-first，可切换 datagram-first 对照，datagram 不可用或过大时回退到 stream。
没有自定义 datagram 格式或 object framing。
一个编码视频帧或音频 packet 对应一个媒体 object；视频关键帧开启新 group，后续 delta
属于该 group。

## joining FETCH 的当前边界

relative / absolute joining FETCH 必须引用当前连接实际建立的 SUBSCRIBE request ID，
不假定它为 0。Relay 在订阅建立期间保存 joining location 快照，后续 FETCH 不再随
新到达的 live 对象扩大 joining 终点；没有快照时返回 range error。Web 在分配后续
FETCH ID 时保留原订阅 ID，各请求 ID 不复用。

FETCH 仍是一条包含多个对象的历史 stream，不受 live stream 的单对象约束；原生接收
端跨读取块完整累计，在正常 FIN 后解码，并限制累计大小为 16 MiB。

固定 joining 快照不等于缓存与 live queue 原子衔接：目前缓存更新和 cursor 注册不是
同一事务，注册竞争下仍可能有重复或间隙；快照范围也可能在请求前被缓存淘汰。
现有缓存是有界对象窗口，不保证每个回放范围均保留完整可解码 GOP。严格衔接与完整
GOP 缓存策略属于后续工作，客户端仍需按序号去重并在缺失依赖时请求关键帧。

## 应用 payload v3

MOQT 只提供 delivery metadata。MoqCast 的 opaque payload 使用 `encoded-frame-v3`，
头长 58 字节，所有多字节整数采用大端序；v1/v2 不兼容。

| Offset | 字段 | 长度 | 说明 |
|---:|---|---:|---|
| 0 | `version` | 1 | 固定 `3` |
| 1 | `payload_kind` | 1 | 1=video, 2=audio, 3=metadata |
| 2 | `sequence` | 8 | 应用调试与 QoE 顺序号 |
| 10 | `capture_timestamp_us` | 8 | 发布端 wall-clock capture 时间 |
| 18 | `encode_timestamp_us` | 8 | 编码完成时间 |
| 26 | `send_timestamp_us` | 8 | Publisher 开始发送 object 的时间 |
| 34 | `relay_ingest_timestamp_us` | 8 | Relay 完成接收/解码 object 的时间 |
| 42 | `relay_fanout_timestamp_us` | 8 | Relay 开始向 Subscriber 入队广播的时间 |
| 50 | `duration_us` | 8 | `u64::MAX` 表示未知 |
| 58 | payload | 剩余 | 协商 codec 的编码字节 |

视频 payload 是协商后的编码帧字节，当前 Web 使用 VP8，原生客户端也可使用 H.264；
音频 payload 是 `MCA1` codec config header 加单个 Opus chunk。Relay 不解析或修改 codec
payload。机器可读字段 registry 见 [encoded-frame-v3.schema.json](../../schemas/media/encoded-frame-v3.schema.json)。

## 明确不支持

- discovery。
- namespace subscriptions。
- request update。
- relay-to-relay forwarding。
- object properties。
- authentication token alias。
- 自定义 datagram 格式。
- 自定义 object framing。

## 互操作要求

发布前至少验证：

- 两端各自发送 `SETUP` control stream。
- `PUBLISH` / `SUBSCRIBE` / 成功与拒绝响应都在独立 bidirectional request stream 上。
- `SUBSCRIBE_OK` 里的 alias 不得泄漏到其他 session。
- subgroup 和 datagram 分别符合 draft-18 §11.4.2 与 §11.3.1。
- 运行一次第三方实现的 publish / subscribe / FETCH 冒烟测试。

## 当前实现位置

- MOQT 控制消息与对象 framing：[`crates/moqcast-transport/src/moqt.rs`](../../crates/moqcast-transport/src/moqt.rs)
- 应用 payload v3 编解码：[`media/payload.rs`](../../crates/moqcast-transport/src/media/payload.rs)
- 媒体对象、优先级与 MOQT 映射：[`media/object.rs`](../../crates/moqcast-transport/src/media/object.rs)
- Rust 媒体边界与固定字节回归：[`tests/media_wire.rs`](../../crates/moqcast-transport/tests/media_wire.rs)
- 应用 payload schema：[`schemas/media/encoded-frame-v3.schema.json`](../../schemas/media/encoded-frame-v3.schema.json)
- 信令协商：[`docs/protocol/signaling.md`](signaling.md)

`media` 可以调用 `moqt` 进行对象映射；`moqt` 不依赖媒体 payload 结构。
当前 MOQT 模块仍使用 MoqCast profile 的 Namespace/Track 类型与六字段 namespace 约束。
此次模块拆分不修改 draft、payload version、58 字节头布局或媒体优先级数值。

## 参考

1. [MOQT draft-18 全文](https://www.ietf.org/archive/id/draft-ietf-moq-transport-18.html)
2. [WebTransport 规范](https://www.w3.org/TR/webtransport/)
