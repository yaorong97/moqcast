# 信令连接与交互时序

最后更新：2026-10-12。

本文描述当前 Web Demo、Web SDK 和 native client 的连接流程。接口字段见
[信令协议](signaling.md)，服务端内部结构见 [Signaling 架构](../architecture/signaling.md)。
以下 Mermaid 时序图可在支持 Mermaid 的 Markdown 阅读器中直接查看。

## 连接总览

一个客户端通常持有一个信令 session、一条 WebSocket，以及一条承载多条 track 的
WebTransport/MOQT 连接。HTTP 和 WebSocket 连接 Signaling，媒体连接直接连接 Relay。
Signaling 的 session UUID 与 Relay 的 MOQT 连接分别管理生命周期。

```mermaid
flowchart LR
    C[客户端] -->|HTTP：目录发现、创建和关闭 session| S[Signaling 控制面]
    C <-->|WebSocket：目录、关键帧请求、遥测和自适应| S
    C <-->|WebTransport / MOQT：音视频 track 和 opaque 对象| R[Relay 数据面]
    S -->|可选 HTTP GET /stats| R
```

| 交互 | 通道 | 凭证或结果 |
|---|---|---|
| `GET /v1/catalog?tenant_id=…&room_id=…` | HTTP → Signaling | 返回 `{revision, tracks}`，没有 WebSocket envelope；不创建 session、不返回 token。当前 handler 不要求 session 凭证。 |
| `POST /v1/session` | HTTP → Signaling | 返回 session UUID、endpoint、namespace、媒体 token、一次性 ticket、能力和拥塞策略；可选可信网关认证。 |
| `GET /v1/ws?session_id=…&ticket=…` | HTTP Upgrade → Signaling | 消费一次性 ticket；升级后发送 `room.snapshot`。 |
| WebTransport CONNECT + MOQT `SETUP` | 客户端 ↔ Relay | CONNECT 携带媒体 token，协商 `moqt-18`；`SETUP` 建立 MOQT 控制会话。 |
| MOQT `PUBLISH` / `SUBSCRIBE` / `FETCH` | 客户端 ↔ Relay | 每个请求使用独立的双向流；成功响应后的流所有权影响请求生命周期。 |
| `DELETE /v1/session/{session_id}` | HTTP → Signaling | `Authorization: Bearer <媒体 token>`；同一有效 token 的重复删除返回 `200 OK`。 |

`tracks.published` 等 JSON 事件属于 MoqCast 应用信令；MOQT `PUBLISH` 等属于媒体传输协议。
目录通告与 Relay 发布是两次不同的操作。音视频共用一条媒体连接时，各 track 仍分别发送
`PUBLISH` 或 `SUBSCRIBE`，并用 track alias 路由对象。

## Web 发布端

```mermaid
sequenceDiagram
    autonumber
    participant P as Web 发布端
    participant S as Signaling
    participant R as Relay
    participant V as 房间内客户端

    P->>S: HTTP POST /v1/session（publisher、能力）
    S-->>P: endpoint、namespace、token、ticket、selected
    par 建立信令连接
        P->>S: WS Upgrade /v1/ws（session_id、ticket）
        S-->>P: 101 Switching Protocols
        S-->>P: WS room.snapshot（revision、tracks）
        Note over P: 应用快照后触发 SignalingChannel.onOpen
    and 建立媒体连接
        P->>R: WebTransport CONNECT（token、moqt-18）
        R-->>P: 接受连接并选择协议
        P->>R: MOQT SETUP
        R-->>P: MOQT SETUP
        P->>R: MOQT PUBLISH（视频 track）
        R-->>P: MOQT REQUEST_OK
        P->>R: MOQT PUBLISH（音频 track）
        R-->>P: MOQT REQUEST_OK
    end
    P->>S: WS tracks.published（已就绪的视频 track）
    S-->>V: WS room.snapshot（批量提交后的目录）
    P->>R: MOQT 视频对象
    opt 音频编码器就绪
        P->>S: WS tracks.published（音频 track）
        S-->>V: WS room.snapshot（更新后的目录）
        P->>R: MOQT 音频对象（同一媒体连接）
    end
    loop 发布期间，Web Demo 每 10 秒
        P->>S: WS publisher.telemetry.report
    end
```

Web Demo 等待 Relay 确认两个 `PUBLISH` 后才标记媒体 track 就绪；目录通告还需信令
WebSocket 可发送。音频编码器另外决定音频 catalog 是否通告，所以初次启动可能先后
发送两个单元素批次，不能假设音视频总在同一条 JSON 消息中出现。

批量 `tracks.published` / `tracks.unpublished` 在服务端同一把目录锁内应用所有变更，
然后只广播一次完整 `room.snapshot`。每条实际变更仍分别递增 revision：两条新 track
可能使 revision 从 0 变为 2，而不是每个批次只加 1。单 track 的旧事件入口仍返回
`track.published` / `track.unpublished` 增量。

## Web 观看端

```mermaid
sequenceDiagram
    autonumber
    participant V as Web 观看端
    participant S as Signaling
    participant R as Relay
    participant P as 目标发布端

    opt 未配置 target_publisher_id
        V->>S: HTTP GET /v1/catalog（tenant_id、room_id）
        S-->>V: revision、tracks
        Note over V: 选择视频 track 和 publisher；空目录则启动失败
    end
    V->>S: HTTP POST /v1/session（subscriber、target_publisher_id）
    S-->>V: 绑定目标 publisher 的 token、ticket、endpoint
    V->>S: WS Upgrade /v1/ws（session_id、ticket）
    S-->>V: 101 Switching Protocols
    S-->>V: WS room.snapshot
    Note over V: 应用目录，onOpen 在首个快照后触发
    V->>S: WS video.keyframe.request（subscriber_join）
    S->>P: WS video.keyframe.request（定向转发）
    V->>R: WebTransport CONNECT（subscriber token、moqt-18）
    R-->>V: 接受连接
    V->>R: MOQT SETUP
    R-->>V: MOQT SETUP
    V->>R: MOQT SUBSCRIBE（视频 track）
    R-->>V: MOQT SUBSCRIBE_OK（视频 alias）
    par 获取起播缓存
        V->>R: MOQT 相对 joining FETCH（关联视频 SUBSCRIBE ID）
        alt 缓存可用
            R-->>V: MOQT FETCH_OK 和 FETCH 对象流
        else 无可用缓存
            R-->>V: MOQT 请求错误
            Note over V: 保留实时 SUBSCRIBE，等待后续对象
        end
    and 配对音频
        opt 目录存在同 namespace 的音频 track
            V->>R: MOQT SUBSCRIBE（音频 track，同一连接）
            R-->>V: MOQT SUBSCRIBE_OK（音频 alias）
        end
    end
    R-->>V: MOQT 实时音视频对象（stream / datagram）
    loop 观看期间，Web Demo 每 2 秒
        V->>S: WS subscriber.qoe.report
        opt 达到拥塞判定和节流条件
            S->>P: WS publisher.adaptation.request
        end
    end
```

图中展示先收到 WebSocket 快照的路径。实际顺序取决于配置：自动发现时 HTTP catalog
已提供目录，媒体连接可以在 WebSocket 快照到达前开始；直接配置 publisher 时，Web Demo
会等待 WebSocket 目录或最多 5 秒，再继续媒体连接。关键帧请求在 WebSocket 首个快照后
发送，目前没有等待 `SUBSCRIBE_OK`，所以也可能在媒体订阅之前到达发布端。

HTTP catalog 是一次读取，不能保证创建 session 时目录仍然相同；WebSocket 快照和后续
事件用于持续同步。配置 publisher 时不需要额外发现请求，subscriber token 始终绑定
选定的 publisher，不能用同一 token 切换到另一个 publisher。

## Native 与 Web SDK 的差异

| 行为 | 当前实现 |
|---|---|
| Native publisher 启动 | `POST /v1/session` 后并行连接 WebTransport/MOQT 和 WebSocket；连接完成后批量通告所有配置的 tracks。MOQT `PUBLISH` 在该 track 首次发送对象时执行，目录通告可能先于 `PUBLISH` 确认。 |
| Native subscriber 启动 | 配置中明确给出 publisher；创建 session 后并行建立视频订阅与 WebSocket，再在同一媒体连接添加可选音频订阅。视频 joining FETCH 在后台执行。 |
| Native WebSocket 就绪 | `connect_signaling()` 在 Upgrade 成功后返回；初始快照由后续 `next_text()` / 事件读取 API 消费，启动函数没有等待快照。 |
| Web SDK WebSocket 就绪 | `ready` 表示 socket 打开，`snapshotReady` 表示首次有效目录快照到达；`connectSignaling()` 只等待 `ready`，Web Demo 的 `SignalingChannel.onOpen` 等待两者。 |
| Web SDK 多轨订阅 | 同一个 `BrowserSubscriber` 可多次 `subscribeTrack()`；它拥有该媒体连接的接收读取器，按 alias 接收多条 track。`openIndependentSubscriber()` 仍显式建立独立连接。 |
| 首次关键帧请求 | Web Demo 在首个快照后自动发出；native session 提供显式请求 API，由平台调用方决定时机。 |

## 停止、断线与恢复

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant S as Signaling
    participant V as 房间内客户端
    participant R as Relay

    alt 客户端主动停止
        opt 发布端且 WebSocket 可发送
            C->>S: WS tracks.unpublished
            S-->>V: WS room.snapshot（批量撤销后的目录）
        end
        C->>S: WebSocket Close
        S->>S: 删除当前连接拥有的 session
        opt 发布端仍有未撤销的 tracks
            S-->>V: WS track.unpublished（剩余 track 增量）
        end
        opt 发布端 session 首次被清理
            S-->>V: WS session.closed
        end
        C->>R: 关闭媒体连接 / 结束媒体请求
        C->>S: HTTP DELETE /v1/session/{session_id}（Bearer token）
        S-->>C: 200 OK（可重复删除）
    else WebSocket 异常断开
        S->>S: 按 connection_id 清理 session
        opt 发布端
            S-->>V: WS track.unpublished 和 session.closed
        end
        Note over C,R: 信令清理不会主动关闭 Relay 的媒体连接
    end
```

不同客户端的关闭顺序略有差异，WebSocket 清理与 HTTP DELETE 也可能竞争；只有首次
删除 session 的路径执行清理。旧连接只能清理自己的 session tracks，不能删除新 session
重新发布的 tracks。Web SDK 同一个 session handle 的并发 `close()` 共用一次 DELETE。
Native publisher 会先结束媒体发布，再撤销目录并关闭 WebSocket；native subscriber 的
`finish()` 关闭信令，媒体所有权随 session 释放。

恢复分为两种情况：

- **媒体连接中断，信令 session 仍有效**：Web Demo 观看端会按配置延迟重连 Relay，重新
  `SETUP`、视频 `SUBSCRIBE` 和 joining `FETCH`；音频也需要在新连接重新订阅，旧连接
  的 alias 不能沿用。无视频进展时先请求关键帧，再升级到媒体重连。该路径无需重新创建
  signaling session。
- **WebSocket 或 signaling session 已结束**：原 ticket 已被消费，不能直接复用；完整恢复
  需重新 `POST /v1/session`，取得新 token 和 ticket，再建立信令与媒体连接。当前没有
  ticket 刷新或 session 续期接口，Web Demo 也没有自动重建 signaling session 的流程。

## 已实现的优化与后续边界

已实现目录预取后只创建一次 subscriber session、同一媒体连接承载音视频、批量目录
提交后只广播一次快照、native 连接并行建立、Web Demo 首快照就绪回调和重复关闭合并。
日志只记录信令事件类型或字节数，QoE/telemetry 仍保留完整协议字段，并使用现有发送周期。

仍可继续优化的环节包括：把关键帧请求安排在媒体订阅确认之后、统一 native/Web 的
目录就绪和发布确认顺序、增加 session 创建幂等键与续期/新 ticket 获取，以及遥测字段
精简或变化上报。上述能力没有在当前实现中提供；时序图不把它们视为已完成步骤。

## 源码入口

- Web Demo：[会话信令](../../apps/web-demo/src/session/session-signaling-controller.ts)、
  [媒体启动](../../apps/web-demo/src/media/media-pipeline-controller.ts)、
  [媒体连接](../../apps/web-demo/src/media/media-transport-controller.ts)。
- Web SDK：[信令连接](../../packages/web-sdk/src/signaling/connection.ts)、
  [会话生命周期](../../packages/web-sdk/src/session/session.ts)。
- Native：[发布会话](../../crates/moqcast-client/src/session/publisher.rs)、
  [订阅会话](../../crates/moqcast-client/src/session/subscriber.rs)。
- 服务端：[目录接口](../../crates/moqcast-signaling/src/catalog/catalog_api.rs)、
  [目录提交](../../crates/moqcast-signaling/src/catalog/catalog_service.rs)、
  [WebSocket](../../crates/moqcast-signaling/src/signaling/ws_connection.rs)、
  [session 清理](../../crates/moqcast-signaling/src/session/session_cleanup.rs)。
