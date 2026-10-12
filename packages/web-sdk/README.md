# MoqCast Web SDK

`packages/web-sdk` 提供浏览器侧的 session、信令、WebTransport 和 MOQT API。它面向仓库内 Web Demo 以及其他需要嵌入 MoqCast 的页面或组件。

SDK 负责：

- 创建、校验和关闭 signaling session；
- 管理版本化 WebSocket signaling envelope；
- 建立 WebTransport 和 MOQT control session；
- 发布、订阅和 joining FETCH；
- 编解码标准 MOQT object，并以 opaque payload 交给应用层解释；
- 提供媒体 payload、延迟、WebTransport stats、与 Native SDK 对齐的媒体速率估算，以及 Relay stats helper。

SDK 不负责设备采集、WebCodecs 生命周期、播放渲染、页面状态、自动重连或完整的拥塞队列策略。这些职责当前由 `apps/web-demo` 承担。

## 当前集成方式

SDK 目前是私有源码包，没有独立的 `dist` 发布产物。根目录 npm workspaces 负责安装和链接，Web Demo 通过包的 `exports` 引用：

```text
@moqcast/web-sdk -> packages/web-sdk/src/index.ts
```

公开入口重新导出：

- `client.ts`（兼容入口，实际实现位于 `session/`、`signaling/`、`transport/`、`publisher/` 和 `subscriber/`）；
- `media-protocol.ts`；
- `media-utils.ts`；
- `moqt.ts`；
- `quic-media-rate-controller.ts`；
- `relay-stats.ts`；
- 生成的协议 validators 和 `Protocol*` 类型。

## 浏览器要求

使用媒体 API 的浏览器必须提供：

- WebTransport；
- Web Streams；
- BigInt；
- 受信任上下文所需的 HTTPS 配置。

WebCodecs、Canvas、WebAudio 和设备权限不由 SDK 直接要求，而由上层媒体实现决定。

## 创建客户端

```ts
import { MoqCastBrowserClient } from "@moqcast/web-sdk";

const client = new MoqCastBrowserClient({
  signalingBaseUrl: "https://signal.example.com",
  signalingWsUrl: "wss://signal.example.com/v1/ws",
});
```

构造函数会校验 URL scheme。HTTP 地址必须使用 `http:`/`https:`，WebSocket 地址必须使用 `ws:`/`wss:`。

## Session capabilities

发布和观看都必须在创建 session 时声明能力：

```ts
import {
  ENCODED_FRAME_OBJECT_FORMAT,
  MOQ_DRAFT_VERSION,
  type CreateSessionRequest,
} from "@moqcast/web-sdk";

const capabilities: CreateSessionRequest["capabilities"] = {
  transports: ["webtransport"],
  moq_draft: MOQ_DRAFT_VERSION,
  object_formats: [ENCODED_FRAME_OBJECT_FORMAT],
  media_protocols: ["moqt"],
  video_codecs: [
    {
      codec: "vp8",
      width: 1280,
      height: 720,
      fps: 30,
      bitrate_bps: 2_000_000,
    },
  ],
  audio_codecs: [
    {
      codec: "opus",
      sample_rate: 48_000,
      channels: 2,
    },
  ],
  tracks: [],
};
```

Publisher 通常把准备发布的 track 放入 `tracks`。Subscriber 可以传空数组，通过 signaling room snapshot 发现 track。

## 最小发布端

```ts
import {
  MoqCastBrowserClient,
  type EncodedObjectHeader,
} from "@moqcast/web-sdk";

const client = new MoqCastBrowserClient({
  signalingBaseUrl: "https://signal.example.com",
  signalingWsUrl: "wss://signal.example.com/v1/ws",
});

const session = await client.openSession({
  role: "publisher",
  tenant_id: "demo",
  room_id: "room-1",
  user_id: "publisher-1",
  capabilities: {
    ...capabilities,
    tracks: ["camera/main/video"],
  },
});

const signaling = await session.connectSignaling();
const publisher = await session.openPublisher({
  videoDeltaTransportMode: "stream_first",
  writeTimeoutMs: 250,
  onSend: (result) => {
    console.debug(result.transport, result.wireBytes);
  },
});

await publisher.publishTrack("camera/main/video");
signaling.send({
  type: "track.published",
  track: {
    namespace: session.session.namespace,
    track: "camera/main/video",
    kind: "video",
    codec: "vp8",
  },
});

const header: EncodedObjectHeader = {
  track: "camera/main/video",
  priority: "video_keyframe",
  payloadKind: "encoded_video_chunk",
  sequence: 0n,
  groupId: 0n,
  objectId: 0n,
  captureTimestampUs: BigInt(Date.now()) * 1000n,
  encodeTimestampUs: BigInt(Date.now()) * 1000n,
  sendTimestampUs: 0n,
};

declare const payload: Uint8Array;
await publisher.send({ header, payload });

await publisher.close();
await session.close();
```

`publisher.send()` 会在需要时自动调用 `publishTrack()`。显式提前 publish 可以让调用方在编码前确认 Relay 已接受该 track。

## 对象发送规则

`BrowserPublisher.send()` 根据 payload 和配置选择传输：

| 对象 | 默认路径 |
| --- | --- |
| 视频关键帧 | subgroup stream |
| `stream_first` 视频 delta | subgroup stream |
| `datagram_first` 视频 delta | datagram |
| 音频批次 | datagram |
| 超过最大 datagram 的对象 | subgroup stream fallback |

返回值为：

```ts
type BrowserSendResult = {
  transport: "datagram" | "stream";
  fallbackToStream: boolean;
  wireBytes: number;
};
```

每个可靠对象独占一个 uni stream，发送完成后关闭 writer 并释放锁，不按 track 或 GOP 复用 stream。
`resetReliableTrackWriter()` 取消该 track 的在途对象（包括仍等待开流的发送）；
`resetRetiringReliableTrackWriters()` 取消正在结束的对象 writer。`finishReliableTrackWriter()`
保留兼容入口，但不再负责 GOP 换流，也不会提前截断在途对象。
`close()` 阻止新发送并清理在途操作；`PUBLISH_DONE.stream_count` 使用实际打开的媒体流数。

SDK 只实现单次发送和 writer 生命周期。pending queue、对象过期、latest-delta-wins、profile 降级和严重拥塞清理属于上层 sender controller。

## 最小观看端

```ts
const session = await client.openSession({
  role: "subscriber",
  tenant_id: "demo",
  room_id: "room-1",
  user_id: "viewer-1",
  target_publisher_id: "publisher-1",
  capabilities,
});

const signaling = await session.connectSignaling();
const stopEvents = signaling.onEvent((event, raw) => {
  console.debug(event.type, raw);
});

const subscriber = await session.openSubscriber({
  onObject: (object) => decodeAndRender(object),
  onError: (error) => report(error),
});

await subscriber.subscribeTrack("camera/main/video");
await subscriber.fetchJoining();

// 停止时释放事件处理器、media connection 和 signaling session。
stopEvents();
subscriber.close();
await session.close();
```

`subscribeTrack()` 返回 Relay 分配的 track alias。`fetchJoining()` 默认使用 subscriber 内部保存的 SUBSCRIBE request ID，通常不应把 alias 作为参数传入。

`BrowserSubscriber` 把 datagram、subgroup stream 和 joining FETCH object 统一交给 `onObject`。`state` 可用于区分 `idle`、`subscribed` 和 `closed`。

## 独立音频订阅

当前 Relay session 绑定单个 track 时，配对音频需要独立媒体连接：

```ts
const audioSubscriber = await session.openIndependentSubscriber({
  onObject: (object) => decodeAudio(object),
  onError: (error) => report(error),
});

await audioSubscriber.subscribeTrack("microphone/main/audio");
```

`MoqCastBrowserSession.close()` 会同时关闭默认媒体连接和所有 independent media connections。

## Signaling API

Wire 上的 signaling message 使用稳定 envelope：

```json
{
  "schema_version": 1,
  "type": "video.keyframe.request",
  "payload": {
    "track": "camera/main/video",
    "reason": "subscriber_join"
  }
}
```

SDK 对调用者暴露扁平事件：

```ts
signaling.send({
  type: "video.keyframe.request",
  track: "camera/main/video",
  reason: "subscriber_join",
});
```

SDK 会自动加入 `schema_version` 并把其余字段放进 `payload`。收到服务端消息时，SDK 使用生成 validator 校验 envelope，再向 `onEvent()` 发送 `{ type, ...payload }`。

`onEvent()`、`onClose()` 和 `onError()` 都返回取消监听函数。`ready` 在 WebSocket open 后完成；连接建立前关闭或失败时会 reject。

## 协议校验与生成类型

以下 validator 从 Rust 协议 Schema 生成并由 SDK 导出：

- `validateCreateSessionRequest`；
- `validateCreateSessionResponse`；
- `validateClientSignalingMessage`；
- `validateServerSignalingMessage`；
- `validateRelayStatsResponse`。

SDK 创建 session 时会自动添加当前 `schema_version`，并校验 response。调用方不需要在 `CreateSessionRequest` 中手工填写版本。

生成的原始 wire 类型使用 `Protocol*` 名称导出：

```ts
import type {
  ProtocolCreateSessionRequest,
  ProtocolCreateSessionResponse,
  ProtocolClientSignalingMessage,
  ProtocolServerSignalingMessage,
  ProtocolRelayStatsResponse,
} from "@moqcast/web-sdk";
```

`CreateSessionRequest`、`SessionResponse`、`SignalingEvent` 等无前缀类型是面向 SDK 调用者的领域 API；`Protocol*` 表示原始 wire contract。

## Congestion policy

当前协议要求 session response 始终返回完整 `congestion_policy`。上层发送策略应使用：

```ts
const policy = session.session.congestion_policy;
```

`DEFAULT_CONGESTION_POLICY` 由 Rust 默认值生成，保留为具名导出，适合测试、离线策略计算或构造初始状态；它不用于兼容缺少该字段的旧服务端。

## 协议类型与边界转换

协议字段以 `generated/` 中的 Rust Schema 生成类型为准；`protocol/types.ts` 派生 SDK 视图，
`types.ts` 和包根入口保留原有类型名称。浏览器配置、回调与媒体运行时对象仍由 SDK 定义。
生成 validator 是类型谓词，验证成功后可直接使用对应 wire 类型。

`parseSessionResponse`、`parseRelayStatsResponse`、`parseServerSignalingMessage` 接受未知 JSON，
先验证版本和字段，再返回 SDK 视图；不合法的输入抛出 `code: "protocol"` 的错误。
会话和信令解析将可空字段转成缺省值；会话缺失的 `allowed_video_profiles` 补为空数组。
信令 envelope 转成 `{ type, ...payload }`，其中 `type` 始终来自 envelope。
协议版本和能力值跟随生成类型，track 的 `kind` 与 wire 一致为字符串。

部分 Relay 统计字段与 adaptation 附加字段继续在 SDK 视图中保持可选，以兼容本地观测和
调用方构造对象；网络响应仍需满足生成 validator。`SignalingEvent` 为兼容既有调用方保留
本地 QoE 事件，服务端入站校验仅接受 server envelope；出站类型可使用 `ClientSignalingEvent`。

## Relay stats

Relay `/stats` 是版本化 JSON 契约。读取外部 JSON 时先校验：

```ts
import {
  relayPressureForTrack,
  parseRelayStatsResponse,
} from "@moqcast/web-sdk";

const raw: unknown = await response.json();
const stats = parseRelayStatsResponse(raw);
const pressure = relayPressureForTrack(
  stats,
  "camera/main/video",
  session.session.namespace,
);
```

`relayPressureForTrack()` 从匹配的 track 和最慢 subscriber 中提取 dropped delta、queued objects/bytes 和 slow strikes。

## Media helpers

工具仍由包根入口导出，`media-utils.ts` 保留兼容导出。
音频封装实现归属 `media/audio-payload.ts`，浏览器网络与 WebTransport 统计归属
`transport/stats.ts`；时间戳、namespace 和调试辅助保留在 `media-utils.ts`。包括：

- `encodeAudioPayload()` / `decodeAudioPayload()`；
- `wallClockTimestampUs()` / `latencySinceCaptureMs()`；
- `namespacePath()`；
- `mediaObjectDebugSummary()`；
- `browserConnectionInfo()`；
- `readWebTransportStats()` / `extractWebTransportStatsReport()`。

`moqt.ts` 公开更底层的 setup、varint、request、subgroup、datagram 和 FETCH 编解码函数。一般嵌入方优先使用 `BrowserPublisher`/`BrowserSubscriber`，只有协议测试或实现特殊媒体管道时才直接调用这些函数。

## 错误处理

SDK 对外抛出 `MoqCastClientError`，稳定错误分类为：

| code | 含义 |
| --- | --- |
| `configuration` | URL 或浏览器能力不满足要求 |
| `network` | fetch、WebSocket、WebTransport 或写入超时 |
| `http` | signaling HTTP 返回非成功状态 |
| `protocol` | 响应校验失败或 MOQT 响应非法 |
| `closed` | 对已关闭对象执行操作 |

调用方应根据 `code` 决定重试、回退或终止，不应解析错误字符串。

## 生命周期约定

- `MoqCastBrowserSession.connectSignaling()` 和 `connectMedia()` 会复用当前活动连接。
- 同一默认 media slot 在 publisher/subscriber role 变化或连接关闭后重建。
- `BrowserPublisher.close()`、`BrowserSubscriber.close()` 和 `MoqCastBrowserSession.close()` 可以重复调用。
- `session.close()` 会关闭媒体连接、WebSocket，并调用 signaling DELETE session；服务端返回 404 视为已经关闭。
- 页面组件卸载时应取消 signaling handlers，并关闭 subscriber/publisher 和 session。

## 协议代码生成

Rust 是 wire contract 的唯一源定义。修改 `moqcast-core` 协议 DTO 后，在仓库根目录执行：

```bash
npm ci
./scripts/generate-web-protocol.sh
```

生成链路为：

```text
moqcast-core
  -> tools/protocol-schema
  -> schemas/protocol/v1
  -> packages/web-sdk/src/generated
```

`schemas/protocol/v1` 和根目录 `package-lock.json` 纳入版本管理；`packages/web-sdk/src/generated` 由构建生成，不提交。

## 开发验证

在仓库根目录运行 `npm ci` 后，`npm run build` 生成协议并检查 SDK、构建两个 Web 应用；
`npm test` 生成协议并执行 SDK 与 Demo 测试。已有生成产物时可单独运行：

```bash
npm run build --workspace @moqcast/web-sdk
npm test --workspace @moqcast/web-sdk
```

SDK 测试位于 `test/`，按 `protocol`、`publisher`、`subscriber`、`rate-control`、`transport-stats` 和
`relay-stats` 拆分，通过公开包入口导入；跨端速率控制向量位于仓库根目录
`tests/fixtures/`。SDK 测试不依赖 Demo 的源码或设备 UI。

`test/protocol-types.ts` 随 `npm run build` 执行编译期协议兼容检查。
