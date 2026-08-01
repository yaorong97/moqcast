# 从私有 MQC2 迁移到 MOQT（draft-18）

本文是 MoqCast 的协议迁移契约，不是对 MOQT 的泛泛介绍。目标是在不牺牲当前上海—北京公网约 50ms 观看延迟的前提下，把私有的传输外层 `MQC2` 替换为 [IETF MOQT draft-18](https://www.ietf.org/archive/id/draft-ietf-moq-transport-18.html)。

## 先澄清边界

`MQC2` 原先同时承担了两层职责：

1. 把 track、group、object、优先级和 payload 放进私有二进制头；
2. 将该二进制头以 4 字节长度前缀放入 WebTransport 单向流。

MOQT 替代第 1、2 层的传输语义：`PUBLISH` / `SUBSCRIBE`、Full Track Name、Track Alias、Subgroup stream 和 Object Datagram。MOQT 的 object payload 是不透明的；VP8/Opus 的 WebCodecs 配置、capture timestamp、codec-specific bytes 仍应由 MoqCast 的应用媒体映射承载。这不是“不标准”，而是 MOQT 的预期分层。

迁移完成后，媒体路径为：

```text
WebCodecs encoded chunk
  -> MoqCast encoded-frame application payload（codec/time metadata）
  -> MOQT subgroup object 或 OBJECT_DATAGRAM
  -> WebTransport / QUIC
```

## 已落地的基础

`crates/moqcast-transport/src/moqt.rs` 已实现并有单元测试覆盖：

- QUIC variable-length integer；
- draft-18 格式的 `PUBLISH` 与 `SUBSCRIBE` 请求；
- `REQUEST_OK`（PUBLISH_OK）与 `SUBSCRIBE_OK`；
- 六段结构化 namespace：`tenant/{id}/room/{id}/publisher/{id}`；
- 一个 object 一个 `SUBGROUP_HEADER` stream 的标准 subgroup 编码；
- 从现有对象优先级映射到 MOQT Publisher Priority（数值越小优先级越高）。

内部运行时已切换为 `moqt`，不再保留 MQC2 编解码或 URL `track` 订阅。仍须完成下述互操作项目后，才能宣称完整 draft-18 互操作。

## 实施顺序

1. **控制流**：Web 与 native client 为每条发布 track 打开 bidirectional request stream，发送 `PUBLISH`；Relay 校验 token 的 namespace 后返回 `REQUEST_OK`。观看端用 `SUBSCRIBE`（而不是 URL query `track`）并读取 `SUBSCRIBE_OK` 给出的 Track Alias。
2. **可靠媒体流**：关键帧、音频使用 one-object-per-subgroup stream。每个 data stream 开头是 `SUBGROUP_HEADER`，而不是 4 字节私有长度前缀；Relay 按 alias 识别 track 并原样转发 object payload。
3. **不可靠视频 delta**：改为 draft-18 `OBJECT_DATAGRAM`。仅在完整 datagram 小于该 WebTransport session 的 `maxDatagramSize` 时发送；超限则丢弃或由业务策略退回 subgroup，不能拼包伪装成 datagram。
4. **缓存与首帧**：当前 "latest group replay" 应改为规范的 `FETCH` / joining fetch，或在产品明确只支持 live subscribe 时停止声称该重放属于 SUBSCRIBE。draft-18 的 `SUBSCRIBE` 只请求新 object。
5. **完成互操作**：实现双向 SETUP、标准 `OBJECT_DATAGRAM` 和 `FETCH` 后，使用第三方实现验收。

## 不能省略的互操作验收

仅能和 MoqCast 自己的 Web 页面互通，不等于 MOQT 互通。发布前至少验证：

- 两端各自发送 `SETUP` control stream，且只有 setup 完成后再处理 request/data stream；
- `PUBLISH`、`SUBSCRIBE`、成功与拒绝响应在独立 bidirectional request stream 上；
- `SUBSCRIBE_OK` 中的 alias 是下行 session 局部值，Relay 不把上游 alias 泄漏给下游；
- subgroup 和 datagram 分别符合 draft-18 §11.4.2 与 §11.3.1；
- 使用一个第三方实现进行至少一次 publish/subscribe 冒烟测试；
- 在上海发布、北京 Relay、上海观看的现有场景重测 p50/p95/p99、首帧、卡顿和画面恢复。

## 学习资料（推荐顺序）

1. [MOQT draft-18 全文](https://www.ietf.org/archive/id/draft-ietf-moq-transport-18.html)：重点读 §2.2–2.4（object/group/track）、§3.3–3.4（session/control streams）、§10.7–10.10（subscribe/publish）、§11（data streams/datagrams）。这是实现的唯一规范依据。
2. [IETF MOQT 工作组](https://datatracker.ietf.org/wg/moq/about/)：理解草案状态、会议材料与 issue 讨论；draft 会演进，codepoint 不能永久硬编码而不跟进版本。
3. [MOQ GitHub 组织](https://github.com/moq-wg)：工作组的设计讨论、测试素材及相关实现入口。
4. [Media over QUIC GitHub 讨论](https://github.com/moq-wg/moq-transport)：逐条 issue 比读全文更适合理解某个 wire 选择的来由。
5. [WebTransport 规范](https://www.w3.org/TR/webtransport/)：浏览器侧 stream、datagram、session 生命周期；MOQT 是其上的应用协议，不是 WebTransport API 的替代品。

阅读时先画出三类 stream：双方各一个单向 control stream、每个请求一个双向 request stream、每个 subgroup 一个单向 data stream。把这三类 stream 分开，MOQT 的大多数设计就清晰了。
