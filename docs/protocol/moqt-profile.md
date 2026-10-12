# IETF MOQT draft-18 线协议

MoqCast 的媒体传输直接使用 IETF MOQT draft-18。Relay、Native client 和 Web SDK 共用同一套控制消息、对象 datagram、subgroup stream 与 FETCH 编解码器。

## 线协议

- WebTransport protocol: `moqt-18`
- SETUP、PUBLISH、SUBSCRIBE、REQUEST_OK、FETCH 和 FETCH_OK 使用 draft-18 控制消息编码。
- namespace、track name、properties 和 payload 都按 MOQT 的 opaque bytes 处理。
- payload 不包含 MoqCast 私有 envelope；发送端写入的字节会原样到达接收端。
- 对象使用标准 subgroup stream 或 object datagram，解析器支持分片输入并限制缓冲区、对象数量和 payload 大小。

## 应用层约定

应用可使用 signaling 的 `object_formats: ["opaque"]` 表示自身负责解释 payload。MOQT codec 不会推断时间戳、帧类型、duration 或 codec 信息；需要这些字段的应用应通过独立的属性或自己的上层协议传递。

## 实现位置

- Rust codec：[`crates/moqcast-transport/src/moqt`](../../crates/moqcast-transport/src/moqt)
- Web codec：[`packages/web-sdk/src/moqt-standard.ts`](../../packages/web-sdk/src/moqt-standard.ts)
- Native client：[`crates/moqcast-client/src/transport`](../../crates/moqcast-client/src/transport)
- Relay：[`crates/moqcast-relay/src/standard.rs`](../../crates/moqcast-relay/src/standard.rs)

仓库不再维护旧的 MoqCast 编码格式，也不在 MOQT 接收路径中识别或转换私有 payload 头。
