# MoqCast 线协议：MOQT draft-23 + LOC 时间戳

[English](../../protocol/moqt-profile.md) · **简体中文** · [文档导航](../README.md)

当前传输目标固定为正式发布的 [draft-ietf-moq-transport-23](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.txt)，不是编辑分支，也不是已发布的 RFC。规范原文见 [Transport draft-23](../../protocol/spec/moqt-draft-23/draft-ietf-moq-transport-23.txt) 和 [LOC-05](../../protocol/spec/moqt-draft-23/draft-ietf-moq-loc-05.txt)。本实现覆盖项目已有的单轨道发布、订阅和缓存读取流程，不声明完整实现草案所有功能。

## 版本与消息

- WebTransport 只声明、接受 `moqt-23`；信令使用 `draft-23`。不兼容 draft-18，不提供回退或旧版消息转换。
- 控制消息为 `Type(vi64) + Length(vi64) + Payload`，默认最大 payload 为 65535 字节。
- 使用 SETUP、PUBLISH、SUBSCRIBE、SUBSCRIBE_OK、REQUEST_OK、REQUEST_ERROR、REQUEST_UPDATE、PUBLISH_DONE；FETCH 成功也使用 REQUEST_OK，旧 `0x18` FETCH_OK 不再使用。
- namespace、track name、properties 和 payload 按不透明字节处理；轨道名不能为空，namespace 最多 32 个非空分量，完整轨道名最多 4096 字节。
- Relay、Native client 和 Web SDK 同时切换版本，部署时需要配套升级。

## 订阅与缓存

Location Filter 采用 draft-23 的直接编码和类型 0～5，范围终点为包含式；绝对范围的 `EndObject=0` 只包含 Object 0。相对 Location Filter 用于独立 FETCH 时返回 INVALID_RANGE。

暂停使用 `PAUSED(0x11)`，0 为正常发送，1 为暂停；不再使用 FORWARD。Relay 对 REQUEST_UPDATE 顺序处理和应答。SETUP 默认 `MAX_REQUEST_UPDATES=0`，表示不限制未应答更新数量。

Native 默认视频订阅和浏览器订阅使用 Next Object 的实时过滤器，并在 SUBSCRIBE 中携带 FILL_PARAMETERS，请求缓存历史直到 SUBSCRIBE_OK 的 Largest Object；fill 显式使用升序。Native 的实时桥接订阅不请求 fill。初始 fill 使用 SUBSCRIBE 的 Request ID，后续 fill 使用携带它的 REQUEST_UPDATE 的 Request ID，不再发送 Joining FETCH。

Relay 仅在当前消息明确携带 FILL_PARAMETERS 且未暂停时尝试 fill；暂停期间携带它、单独恢复、无此参数的更新均不触发补发。空范围不开流；fill 失败重置对应流，订阅继续；取消订阅会重置仍在传输的 fill。PUBLISH_DONE 的 Stream Count 包含 fill 流。

FETCH 支持带 Location Filter 的独立缓存读取，数据流支持 Non-Existent、Unknown、Timed-Out、Gone 范围与 End of Group / End of Track 指示符。Relay 不把缓存缺口或淘汰当作 Gone 或 Non-Existent；仅转发已有对象，缺少的内容标为 Unknown。

实现边界：Relay 当前从本地缓存生成 FETCH/fill，不会主动向上游发 FETCH 来补齐缺口；发现、SUBSCRIBE_TRACKS、原生 QUIC、重定向跟随和完整的传输超时策略仍未实现。范围过滤参数保持 `MAX_FILTER_RANGES=0`，非空范围过滤请求返回 INVALID_FILTER。以上限制不影响项目现有实时发布/订阅路径，但不构成完整草案符合性证明。

## 媒体属性

媒体 payload 不包含私有传输 envelope。Relay 不解释音视频内容，不改写时间戳，原样转发未知属性。应用可通过信令的 `object_formats: ["opaque"]` 自行解释 payload。

| 类型 | 名称 | 含义 |
|---|---|---|
| `0x10` | LOC TIMESTAMP | 采集时间，Unix 墙钟微秒，不发送 TIMESCALE |
| `0x3800` | MoqCast duration | 对象时长，微秒 |
| `0x3802` | MoqCast encode timestamp | 编码完成时间，墙钟微秒 |
| `0x3804` | MoqCast send timestamp | 进入发送路径的时间，墙钟微秒 |

TIMESTAMP `0x10` 同时符合 LOC-05 §2.3.1.1 和 Transport draft-23 登记表；沿用 LOC-04 的时间语义，无需改变既有媒体属性值。draft-18 临时登记表中的 `0x06` 冲突已修正。LOC-05 的 CODEC_STRING 不在本次自动添加，codec/catalog 仍由现有应用信令表达。

`0x3800/0x3802/0x3804` 位于应用保留区间；draft-23 的一字节应用保留区间为 `0x78–0x7F`。时间戳为 0 时不发送；接收端缺少时间戳时使用 0，缺少 duration 时为空。Relay ingest/fanout 时间不在线上传输。

Object ID 仅在 Group 内有序，接收端按 `(Group ID, Object ID)` 排序和去重；每个关键帧开启新 Group。Location 缺口不直接当作丢包：接收端使用有界重排等待，超时或窗口填满后跳过，按一次 gap skip 计数。

## 代码与验证

Rust codec 位于 [`crates/moqcast-transport/src/moqt`](../../../crates/moqcast-transport/src/moqt)，Web codec 位于 [`packages/web-sdk/src/moqt-standard.ts`](../../../packages/web-sdk/src/moqt-standard.ts)。Relay 位于 [`services/relay/src/moqt`](../../../services/relay/src/moqt)。测试使用 [draft-23 固定向量](../../../tests/fixtures/moqt-standard-draft23.json)、逐字节分片、真实回环连接和本地 Relay 探针；详见 [互操作验证](../testing/moqt-interoperability.md)。
