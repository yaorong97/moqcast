# MoqCast Web SDK

Web SDK 位于 `packages/web-sdk/src`，用于把信令、WebTransport、MOQT 发布和订阅能力嵌入到其他 Web 页面或组件中。Demo 页面继续负责摄像头 / 屏幕采集、WebCodecs 编解码、渲染和 QoE UI；嵌入方不需要复制 MOQT wire 编解码。

## 最小发布端

```ts
import { MoqCastBrowserClient } from "@moqcast/web-sdk";

const client = new MoqCastBrowserClient({
  signalingBaseUrl: "https://signal.example.com",
  signalingWsUrl: "wss://signal.example.com/v1/ws",
});

const session = await client.openSession({
  role: "publisher",
  tenant_id: "demo",
  room_id: "room-1",
  user_id: "publisher-1",
  capabilities,
});

const signaling = await session.connectSignaling();
const publisher = await session.openPublisher({
  videoDeltaTransportMode: "stream_first",
});
await publisher.publishTrack("camera/main/video");
await publisher.send({ header, payload });

// 停止时可重复调用，session 会关闭媒体和信令连接。
await publisher.close();
await session.close();
```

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
const subscriber = await session.openSubscriber({
  onObject: (object) => decodeAndRender(object),
  onError: (error) => report(error),
});
const subscribeRequestId = await subscriber.subscribeTrack("camera/main/video");
await subscriber.fetchJoining(subscribeRequestId);
```

## API 约定

- `MoqCastClientError.code` 是稳定错误分类：`configuration`、`network`、`http`、`protocol`、`closed`。
- `BrowserSignalingConnection.onEvent()` 返回取消订阅函数；事件已解析为 `SignalingEvent`，同时保留原始 JSON。
- `BrowserPublisher.send()` 自动在 datagram 和 subgroup stream 之间选择；音频批次默认优先 datagram，超出大小限制时回退到 stream。
- `BrowserSubscriber` 将 datagram、subgroup 和 joining FETCH 对象统一交给 `onObject`。
- `session.close()` 是幂等的；组件卸载时只需调用一次即可释放所有连接。
