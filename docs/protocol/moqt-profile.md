# MoqCast 线协议：MOQT draft-18 + LOC-04 profile

MoqCast 的媒体传输是一个 profile，而不是纯 draft-18 实现：

- 会话、控制消息、对象 datagram、subgroup stream 与 FETCH 完全使用 IETF MOQT draft-18（draft-ietf-moq-transport-18）；
- 媒体对象的采集时间使用 LOC（draft-ietf-moq-loc-04）的 TIMESTAMP 属性 `0x10`，**不**采用 draft-18 临时登记表中的 `0x06`（见下文“媒体时间属性”）；
- 其余媒体元数据使用 draft-18 应用私有区间内的 MoqCast 自定义属性。

Relay 只依赖 draft-18 语义，原样转发全部 Object Properties；只有 MoqCast 的发布端和接收端需要理解 LOC-04 与私有属性。Relay、Native client 和 Web SDK 共用同一套编解码器。

## 线协议

- WebTransport protocol: `moqt-18`
- SETUP、PUBLISH、SUBSCRIBE、REQUEST_OK、FETCH 和 FETCH_OK 使用 draft-18 控制消息编码。
- namespace、track name、properties 和 payload 都按 MOQT 的 opaque bytes 处理。
- payload 不包含 MoqCast 私有 envelope；发送端写入的字节会原样到达接收端。
- 对象使用标准 subgroup stream 或 object datagram，解析器支持分片输入并限制缓冲区、对象数量和 payload 大小。

## 应用层约定

应用可使用 signaling 的 `object_formats: ["opaque"]` 表示自身负责解释 payload。MOQT codec 不会从 payload 推断时间戳、帧类型、duration 或 codec 信息；MoqCast 媒体层通过下文的 Object Properties 传递时间与 duration。

### 对象顺序

MOQT 没有轨道级的序号。Object ID 只在所属 Group 内有效（draft-18 §2.1），发布端在每个关键帧开启新 Group 并从 Object 0 重新编号。接收端一律按 Location `(Group ID, Object ID)` 排序和去重；新 Group 从 Object 0 开始即可继续播放，Group ID 允许跳号（§2.3.1）。

Location 缺口不等于丢包：draft-18 允许 Object ID 跳号，只有 PRIOR_OBJECT_ID_GAP 才声明对象不存在。接收端对未确认的缺口只在有界重排窗口内等待，窗口填满后跳过并记为一次 gap skip，不按缺口宽度计算丢失对象数；中途加入时从收到的首个对象开始，不视为缺口。MoqCast 发布端目前不发送 PRIOR_*_GAP，接收端也暂不解析它们。

### 媒体时间属性

MoqCast 媒体对象把时间信息写在 Object Properties 中（类型为偶数，值为 vi64，按类型升序写入）：

| 类型 | 名称 | 含义 |
|---|---|---|
| `0x10` | LOC TIMESTAMP | 采集时间，Unix 纪元起的墙钟微秒（draft-ietf-moq-loc-04 §2.3.1.1，不发送 TIMESCALE） |
| `0x3800` | MoqCast duration | 对象时长，微秒 |
| `0x3802` | MoqCast encode timestamp | 编码完成时间，墙钟微秒 |
| `0x3804` | MoqCast send timestamp | 进入发送路径的时间，墙钟微秒 |

- `0x3800` 起的类型位于 draft-18 §2.5 保留给应用的区间，Relay 必须原样转发且不解释。没有使用 1 字节区间 `0x38–0x3F`，因为其中的 `0x3C`/`0x3E` 已被 PRIOR_GROUP_ID_GAP / PRIOR_OBJECT_ID_GAP 占用。
- **与 draft-18 的偏差**：draft-18 临时登记表把 LOC TIMESTAMP 列为 `0x06`，但 `0x06` 同时是 SUBGROUP_DELIVERY_TIMEOUT，存在冲突；MoqCast 采用 LOC-04 定义的 `0x10`。纯 draft-18 的第三方接收端不会把 `0x10` 识别为时间戳（会作为未知属性忽略），登记表修订后需要重新评估。
- 时间戳为 0 表示未知，不写入属性；接收端缺少属性时时间戳为 0、duration 为空，并忽略未知类型。
- Relay ingest / fanout 时间不在线上传输，需要时从 Relay stats 获取。
- Android 发布端的音频和视频都传入 `CLOCK_MONOTONIC` 微秒（SDK 的 `MediaClock`：音频取 `AudioRecord.getTimestamp(TIMEBASE_MONOTONIC)`，相机时间戳若为 BOOTTIME 则换算到 MONOTONIC）。native 层用发布端共享的单一锚点（任一轨道的首个对象）换算为墙钟时间，保证音视频位于同一时间线。

## 实现位置

- Rust codec：[`crates/moqcast-transport/src/moqt`](../../crates/moqcast-transport/src/moqt)
- Web codec：[`packages/web-sdk/src/moqt-standard.ts`](../../packages/web-sdk/src/moqt-standard.ts)
- Native client：[`crates/moqcast-client/src/transport`](../../crates/moqcast-client/src/transport)
- Relay：[`crates/moqcast-relay/src/standard.rs`](../../crates/moqcast-relay/src/standard.rs)

仓库不再维护旧的 MoqCast 编码格式，也不在 MOQT 接收路径中识别或转换私有 payload 头。
