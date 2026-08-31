# MoqCast MOQT 子集规范

本文是 MoqCast 当前唯一的 MOQT 协议契约。它定义的是一个稳定、受限的 draft-18 子集，不是对 MOQT 的泛泛介绍。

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

- 传输草案：`draft-18`
- 应用媒体映射：`moqt`
- 应用 payload 版本：`3`（当前唯一支持版本；不兼容 v1/v2 客户端）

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

## 固定命名

- namespace 必须是 `tenant/{id}/room/{id}/publisher/{id}`。
- `track` 仍是应用层字符串，不再从 URL query 选择。
- Relay 必须把 Track Alias 视为 session-local 值。

## 应用 payload v3

固定头长度为 58 字节。本版本不兼容 v1/v2 payload。布局如下：

| Offset | 字段 | 长度 |
|---:|---|---:|
| 0 | `version` | 1 |
| 1 | `payload_kind` | 1 |
| 2 | `sequence` | 8 |
| 10 | `capture_timestamp_us` | 8 |
| 18 | `encode_timestamp_us` | 8 |
| 26 | `send_timestamp_us` | 8 |
| 34 | `relay_ingest_timestamp_us` | 8 |
| 42 | `relay_fanout_timestamp_us` | 8 |
| 50 | `duration_us` | 8 |
| 58 | `payload` | 剩余 |

`duration_us = u64::MAX` 表示未知。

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

- 协议编解码：[`crates/moqcast-transport/src/moqt.rs`](../../crates/moqcast-transport/src/moqt.rs)
- 应用 payload schema：[`docs/protocol/media-object-v3.schema.json`](media-object-v3.schema.json)
- 信令协商：[`docs/protocol/signaling.md`](signaling.md)

## 参考

1. [MOQT draft-18 全文](https://www.ietf.org/archive/id/draft-ietf-moq-transport-18.html)
2. [WebTransport 规范](https://www.w3.org/TR/webtransport/)
