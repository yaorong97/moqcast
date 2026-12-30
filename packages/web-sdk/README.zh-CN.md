# MoqCast Web SDK

[English](README.md) · **简体中文** · [文档导航](../../docs/zh-CN/README.md)

`packages/web-sdk` 提供浏览器侧的 session、信令、WebTransport 和 MOQT API。它面向仓库内 Web Demo 以及其他需要嵌入 MoqCast 的页面或组件。

SDK 负责：

- 创建、校验和关闭 signaling session；
- 管理版本化 WebSocket signaling envelope；
- 建立 WebTransport 和 MOQT control session；
- 发布、订阅、初始 fill 与独立 FETCH；
- 编解码标准 MOQT object，并以 opaque payload 交给应用层解释；
- 提供媒体 payload、延迟、WebTransport stats、与 Native SDK 对齐的媒体速率估算，以及 Relay stats helper。

SDK 不负责设备采集、WebCodecs 生命周期、播放渲染、页面状态、自动重连或完整的拥塞队列策略。这些职责当前由 `apps/web-demo` 承担。

## 在工作区中使用

SDK 是私有 npm workspace 包，直接导出 [TypeScript 源码](src/index.ts)。请使用符合[工作区要求](../../package.json)的 Node.js（例如 20.19+ 的 20.x 版本）和支持 TypeScript 的打包工具。在仓库根目录安装依赖，并根据已提交的 Schema 生成类型和校验器。

```sh
npm ci
npm run generate:protocol --workspace @moqcast/web-sdk
```

启动[本地服务](../../docs/zh-CN/deployment/server.md#本地部署测试)。浏览器需要安全上下文、WebTransport、Web Streams 和 BigInt。参考 [Web Demo](../../apps/web-demo/vite.config.ts)，通过页面同源入口将 `/v1/` 和 `/v1/ws` 的 WebSocket 升级请求代理到 Signaling。媒体地址由 Signaling 返回。采集设备和使用 WebCodecs 由上层应用决定。

## 创建客户端

把下面三个 TypeScript 代码块放在同一个浏览器模块中。发布端和观看端各自创建会话，租户和房间保持一致。请按应用实际能力填写编解码参数。

```ts
import {
  MoqCastBrowserClient, MOQ_DRAFT_VERSION, OPAQUE_OBJECT_FORMAT,
  signalingWebSocketUrl, wallClockTimestampUs,
  type ClientSignalingEvent, type CreateSessionRequest, type DecodedMoqtObject,
} from "@moqcast/web-sdk";

const client = new MoqCastBrowserClient({
  signalingBaseUrl: location.origin,
  signalingWsUrl: signalingWebSocketUrl(location.origin),
});
const room = { tenant_id: "demo", room_id: "live_123" };
const track = "camera/main/video";
const capabilities: CreateSessionRequest["capabilities"] = {
  transports: ["webtransport"],
  moq_draft: MOQ_DRAFT_VERSION,
  object_formats: [OPAQUE_OBJECT_FORMAT],
  media_protocols: ["moqt"],
  video_codecs: [
    { codec: "h264", width: 1280, height: 720, fps: 30, bitrate_bps: 1_000_000 },
  ],
  audio_codecs: [{ codec: "opus", sample_rate: 48_000, channels: 2 }],
  tracks: [],
};
```

## 发布视频轨道

`publishTrack` 等待 Relay 接受轨道。应用还需要发送 `tracks.published`，让房间中的其他客户端发现该轨道。直接调用 `send` 时可以隐式发布轨道，仍需单独通知房间。

```ts
export async function startPublisher() {
  const session = await client.openSession({
    ...room, role: "publisher", user_id: "web_publisher",
    capabilities: { ...capabilities, tracks: [track] },
  });
  try {
    const signaling = await session.connectSignaling();
    const publisher = await session.openPublisher({
      videoDeltaTransportMode: "stream_first", writeTimeoutMs: 250,
    });
    await publisher.publishTrack(track);
    signaling.send({
      type: "tracks.published",
      tracks: [{ namespace: session.session.namespace, track, kind: "video", codec: "h264" }],
    } satisfies ClientSignalingEvent);

    return {
      sendKeyframe(payload: Uint8Array, groupId: bigint, captureTimestampUs: bigint) {
        return publisher.send({
          header: {
            track, groupId, objectId: 0n, priority: "video_keyframe",
            payloadKind: "encoded_video_chunk", captureTimestampUs,
            encodeTimestampUs: BigInt(wallClockTimestampUs()), sendTimestampUs: 0n,
          },
          payload,
        });
      },
      async close() {
        try { await publisher.close(); } finally { await session.close(); }
      },
    };
  } catch (error) {
    await session.close();
    throw error;
  }
}
```

调用 `const source = await startPublisher()`，保持发布会话。每个关键帧调用一次 `await source.sendKeyframe(bytes, groupId, captureTimestampUs)`，传入含 SPS/PPS 的 H.264 Annex B 访问单元、递增的组 ID 和以微秒表示的 Unix 采集时间。每组从对象 `0n` 开始。发送帧间预测帧时沿用组 ID，递增对象 ID，优先级改为 `video_delta`。结束时调用 `await source.close()`。

## 订阅发布端

```ts
export async function startViewer(onObject: (object: DecodedMoqtObject) => void) {
  const session = await client.openSession({
    ...room, role: "subscriber", user_id: "web_viewer",
    target_publisher_id: "web_publisher", capabilities,
  });
  try {
    const signaling = await session.connectSignaling();
    await signaling.snapshotReady;
    const subscriber = await session.openSubscriber({ onObject, onError: console.error });
    await subscriber.subscribeTrack(track);
    signaling.send({
      type: "video.keyframe.request", track, reason: "subscriber_join",
    } satisfies ClientSignalingEvent);
    return async () => {
      subscriber.close();
      await session.close();
    };
  } catch (error) {
    await session.close();
    throw error;
  }
}
```

发布端启动后调用 `const stop = await startViewer(console.log)`，然后让发布端发送关键帧。播放时将 `console.log` 换成解码和渲染函数。持续推流的应用应通过 `signaling.onEvent` 监听关键帧请求，通知编码器生成新的关键帧。离开时调用 `await stop()`。

`subscribeTrack` 返回轨道别名，通过 `FILL_PARAMETERS` 请求初始历史，实时部分从 Next Object 开始。`onObject` 统一接收 datagram、subgroup stream 和 fill/FETCH 媒体对象。可通过 `requestFetch` 主动请求历史，通过 `onOpaqueObject` 接收原始对象。配对音频通常使用 `microphone/main/audio`，通过 `openIndependentPublisher` 和 `openIndependentSubscriber` 建立独立媒体连接。

## 对象发送规则

`BrowserPublisher.send()` 根据 payload 和配置选择传输：

| 对象 | 默认路径 |
| --- | --- |
| 视频关键帧 | subgroup stream |
| `stream_first` 视频 delta | subgroup stream |
| `datagram_first` 视频 delta | datagram |
| 音频批次 | datagram |
| 超过最大 datagram 的对象 | subgroup stream fallback |

`send` 返回以下结果，并把同一结果传给 `onSend`。

```ts
type BrowserSendResult = {
  transport: "datagram" | "stream";
  fallbackToStream: boolean;
  wireBytes: number;
};
```

每个可靠对象独占一个 uni stream，发送完成后关闭 writer 并释放锁，不按 track 或 GOP 复用 stream。
`resetReliableTrackWriter()` 取消该 track 的在途对象（包括仍等待发布确认或开流的发送）。
对象写入完成后自动发送 FIN，无需调用方管理 GOP writer。
`close()` 阻止新发送并清理在途操作；`PUBLISH_DONE.stream_count` 使用实际打开的媒体流数。

SDK 只实现单次发送和 writer 生命周期。pending queue、对象过期、latest-delta-wins、profile 降级和严重拥塞清理属于上层 sender controller。

## 信令 API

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

应用直接发送扁平事件，见[订阅示例](#订阅发布端)中的 `video.keyframe.request`。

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

## 拥塞策略

应用从 `session.session.selected.allowed_video_profiles` 获取允许的视频参数，从 `session.session.congestion_policy` 读取服务端下发的拥塞策略。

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

部分 Relay 统计字段在 SDK 视图中保持可选，供本地观测使用；网络响应仍需满足生成
validator。`SignalingEvent` 只包含服务端入站事件；QoE 上报等出站事件使用
`ClientSignalingEvent`，不会作为服务端事件分发给发布端。

## Relay 统计

Relay `/stats` 返回带版本号的 JSON。使用 `parseRelayStatsResponse` 校验和解析快照，再调用 `relayPressureForTrack(stats, track, namespace)`。管理令牌应保留在服务端，参见[观测接口](../../docs/zh-CN/deployment/server.md#观测接口)。

`relayPressureForTrack()` 从匹配的 track 和最慢 subscriber 中提取 dropped delta、queued objects/bytes 和 slow strikes。

## 媒体辅助函数

工具统一由包根入口导出。
音频封装实现归属 `media/audio-payload.ts`，浏览器网络与 WebTransport 统计归属
`transport/stats.ts`；时间戳、namespace 和调试辅助保留在 `media-utils.ts`。包括：

- `encodeAudioPayload()` / `decodeAudioPayload()`；
- `wallClockTimestampUs()` / `latencySinceCaptureMs()`；
- `namespacePath()`；
- `mediaObjectDebugSummary()`；
- `browserConnectionInfo()`；
- `readWebTransportStats()` / `extractWebTransportStatsReport()`。

包根入口的 `MoqtStandard` 命名空间公开底层 setup、varint、request、subgroup、datagram 和 FETCH 编解码函数。一般嵌入方优先使用 `BrowserPublisher`/`BrowserSubscriber`，只有协议测试或实现特殊媒体管道时才直接调用这些函数。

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

SDK 测试位于 `test/`，按 `protocol`、`moqt-standard`、`standard-endpoints`、`publisher`、
`rate-control`、`transport-stats` 和 `relay-stats` 拆分；其中 `standard-endpoints` 覆盖标准协议的发布、订阅与 FETCH 行为。
测试通过公开包入口导入；跨端速率控制向量位于仓库根目录
`tests/fixtures/`。SDK 测试不依赖 Demo 的源码或设备 UI。

`test/protocol-types.ts` 随 `npm run build` 执行编译期协议兼容检查。
