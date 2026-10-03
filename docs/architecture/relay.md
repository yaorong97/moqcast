# Relay 架构

最后更新：2026-09-27。

本文描述当前单节点 `moqcast-relay-node` 的实现。Relay 是媒体数据平面：它通过
WebTransport/QUIC 接收 Publisher 的 MOQT 对象，按 namespace 和 track 转发给
Subscriber，并提供有限的回放缓存与 HTTP 统计接口。Session 创建、用户身份和房间
目录属于 Signaling 控制面，不在 Relay 中实现。

## 边界与入口

二进制入口是 [`main.rs`](../../crates/moqcast-relay/src/main.rs)。启动时它会：

1. 初始化共享结构化日志；
2. 解析配置并加载或生成 TLS identity；
3. 创建 WebTransport/QUIC endpoint；
4. 初始化全局 `RelayState`，绑定 stats HTTP listener，成功后启动 stats 任务；
5. 持续接收连接、校验媒体 token、建立 MOQT control stream，并按 token role 分派给
   Publisher 或 Subscriber。

Relay 默认监听 `127.0.0.1:4443/udp`，stats 默认监听 `127.0.0.1:4444/tcp`。
容器部署会显式覆盖监听地址。stats 含有会话和队列状态，应只暴露给受信任网络。

```mermaid
flowchart LR
    Signaling[Signaling 控制面] -->|session response / media token| Client
    Pub[Publisher] -->|WebTransport + MOQT<br/>PUBLISH / object stream / datagram| Main
    Sub[Subscriber] -->|WebTransport + MOQT<br/>SUBSCRIBE / FETCH| Main
    Stats -->|HTTP GET /healthz<br/>GET /stats| Observer[Signaling / Admin / trusted observer]

    subgraph Relay[moqcast-relay-node]
        Main[main<br/>endpoint and connection dispatch]
        Session[connection<br/>token validation and MOQT setup]
        Publisher[publisher<br/>publish control and lifecycle]
        PublisherIngest[publisher_ingest<br/>stream and datagram decode]
        Fanout[fanout<br/>per-track distribution]
        Queue[media_queue<br/>shared MediaQueue + cursor]
        Subscriber[subscriber<br/>live subscription delivery]
        Fetch[fetch<br/>authorized replay response]
        Registry[subscriber_registry<br/>identity and track index]
        ReplayCache[replay_cache<br/>bounded replay storage]
        State[state<br/>shared state]
        Stats[stats<br/>HTTP projection]

        Main --> Session
        Session --> Publisher
        Session --> Subscriber
        Publisher --> PublisherIngest
        PublisherIngest --> Fanout
        Fanout --> ReplayCache
        Fanout --> Queue
        Queue --> Subscriber
        Subscriber --> Fetch
        Fetch --> ReplayCache
        State --- Registry
        Registry --- Queue
        State --- ReplayCache
        State --- Queue
        State --> Stats
    end
```

## 模块职责

`src/` 是 Relay 的服务端实现目录；模块仅对这个二进制可见，并不作为 workspace
公共库 API 暴露。

| 文件 | 责任 | 关键内容 |
|---|---|---|
| [`main.rs`](../../crates/moqcast-relay/src/main.rs) | 进程组装与连接分派 | 创建 QUIC endpoint、启动 stats 任务、接受连接、根据 token role 调用 publisher/subscriber handler。 |
| [`config.rs`](../../crates/moqcast-relay/src/config.rs) | 启动配置与 TLS identity | 定义 CLI/environment 参数；加载证书/私钥；本机开发缺少文件时生成仅包含 localhost SAN 的自签名 identity。 |
| [`connection.rs`](../../crates/moqcast-relay/src/connection.rs) | 连接认证与 MOQT 会话基础设施 | 解析 URL token 和可选 `role`；验证 `mct1` token；建立双向 control stream；编码/解码 request 与 control message。 |
| [`publisher.rs`](../../crates/moqcast-relay/src/publisher.rs) | 发布控制与生命周期 | 获取 namespace 发布权；校验 `PUBLISH`、request ID 与 alias；管理 control/stream/datagram 子任务；退出后统一释放发布状态。 |
| [`publisher_ingest.rs`](../../crates/moqcast-relay/src/publisher_ingest.rs) | 发布数据解码 | 接收对象 stream 和 datagram；按 alias 解析 track；转换为 `MediaObject` 后交给 fanout。 |
| [`subscriber.rs`](../../crates/moqcast-relay/src/subscriber.rs) | 实时订阅与发送 | 校验 `SUBSCRIBE`；登记 cursor；驱动 live queue；用本连接的 track alias 编码发送；退出时统一移除订阅。 |
| [`fetch.rs`](../../crates/moqcast-relay/src/fetch.rs) | 授权回放读取 | 校验 `FETCH` 类型、范围和订阅边界；查询 replay cache；编码 `FETCH_OK`、错误和回放对象流。 |
| [`fanout.rs`](../../crates/moqcast-relay/src/fanout.rs) | ingest 提交点与实时分发 | 写入 Relay 时间戳；提交 replay cache；写入同 namespace + track 的共享 `MediaQueue`；将分发结果交给统一统计入口。 |
| [`media_queue.rs`](../../crates/moqcast-relay/src/media_queue.rs) | 共享媒体队列与慢消费者控制 | 每个 namespace/track 一个有界 `MediaQueue`；每个 Subscriber 以独立 cursor 消费；队列满时淘汰 delta 或推进慢 cursor。 |
| [`replay_cache.rs`](../../crates/moqcast-relay/src/replay_cache.rs) | 有界回放缓存 | 缓存每个 namespace/track 最近对象；保存最新关键帧所在 group；按 MOQT Location 范围服务 `FETCH`；输出 replay group 统计。 |
| [`subscriber_registry.rs`](../../crates/moqcast-relay/src/subscriber_registry.rs) | Subscriber 身份与 track 索引 | 维护 subscriber id 主表和 `(namespace, track)` 二级索引；定位共享队列和慢 cursor 对应的连接。 |
| [`state.rs`](../../crates/moqcast-relay/src/state.rs) | 共享状态与生命周期原子操作 | 汇总 replay cache、队列、发布准入、Subscriber registry 和统计；集中执行 Publisher/Subscriber 注册与清理。 |
| [`stats/mod.rs`](../../crates/moqcast-relay/src/stats/mod.rs) | 指标权威写入与快照组装 | 更新全局和逐 track 指标，读取 Subscriber/replay 快照并组装 `RelayStatsResponse`；不依赖 HTTP 层。 |
| [`stats/http.rs`](../../crates/moqcast-relay/src/stats/http.rs) | 统计 HTTP 接口 | 负责 listener、路由、CORS、访问 token 校验和 JSON 响应。 |

## 连接认证与角色分派

Relay 不创建 session。客户端先从 Signaling 获得 Relay endpoint、namespace 和媒体 token，
随后携带 token 连接 `/moq`。

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Relay main
    participant M as connection
    participant H as Publisher or Subscriber handler

    C->>R: WebTransport request: /moq?token=...
    R->>M: AuthenticatedSession::parse(path, token secret)
    M->>M: 验证 token 签名、过期时间和 role
    alt Publisher token
        R->>M: 建立 MOQT control stream
        M-->>R: MoqtControlStreams
        R->>H: handle_publisher(connection, namespace)
    else Subscriber token
        R->>M: 建立 MOQT control stream
        M-->>R: MoqtControlStreams
        R->>H: handle_subscriber(connection, namespace)
    else 无效 token 或 role 不匹配
        R-->>C: 拒绝会话
    end
```

设置 `MOQCAST_MEDIA_TOKEN_SECRET` 后，Relay 仅接受由相同 secret 签发且未过期的
签名 token；未设置时保留开发 token 路径。Publisher 请求若显式带 `role`，必须与 token
声明一致；未指定时默认按 Publisher 处理。

Publisher 的首个 `PUBLISH` request stream 是该发布会话的生命周期所有者。Relay 接受后
创建 additional-PUBLISH control、对象 stream ingest 和 datagram ingest 三类子任务；首个
request stream 结束时先停止并等待这些子任务，再清理 replay cache、track 准入、逐 track 指标
和 namespace 发布权。因此旧连接的后台任务不会在 namespace 交给新 Publisher 后继续写入。

Subscriber 的 registry 记录、共享队列 cursor 和 active 计数由 `RelayState` 在同一注册或
移除操作中更新。fanout 触发慢消费者断开与连接自身退出使用同一个幂等移除入口，避免
订阅已经进入索引但 active 计数尚未增加，或连接已经移除但计数残留。

## 媒体数据流

### Publisher ingest 与 live fanout

Publisher 建立 `PUBLISH` 后，Relay 将对象 stream 与 datagram 统一转换为
`MediaObject`，再交给 `fanout::ingest_object()`。它先记录 ingest 时间戳，然后：

1. 增加全局和 track 的 ingest 计数；
2. 写入 `ReplayCache`，供后续 `FETCH` 使用；
3. 查找同一 `(namespace, track)` 的 Subscriber；
4. 将原始对象一次写入该 track 的共享 `MediaQueue`；
5. 唤醒各 Subscriber；每个发送循环按自己的 cursor、track alias 与发送状态读取、编码并发送。

```mermaid
flowchart TD
    P[Publisher object stream or datagram] --> Decode[publisher_ingest: decode MediaObject]
    Decode --> Ingest[fanout: add relay_ingest timestamp]
    Ingest --> Counters[RelayStats + per-track counters]
    Ingest --> Cache[ReplayCache]
    Ingest --> Index[SubscriberRegistry<br/>lookup namespace + track]
    Index --> Q[Shared MediaQueue<br/>per namespace + track]
    Q --> Send1[Subscriber A cursor + send loop]
    Q --> Send2[Subscriber B cursor + send loop]
    Q --> SendN[Subscriber N cursor + send loop]
```

Subscriber registry 同时维护按 id 与按 `(namespace, track)` 的索引。fanout 因而不需要
扫描全部观看者。共享队列仅保存一份原始媒体对象；每个 Subscriber cursor 独立推进。
队列容量压力会优先淘汰 delta，或推进并最终断开落后的 cursor，而不是停止整个 track 的 ingest。

### 共享队列与 Subscriber cursor

`MediaQueue` 不是每个连接一份的发送缓冲，而是一个 `(namespace, track)` 对应一份的
有界媒体日志。入队对象只保存一次；每个订阅者拥有一个 `SubscriberCursor`，其中的
`next_sequence` 表示该订阅者下一次应读取的对象序号。

```text
MediaQueue:       [seq 101] [seq 102] [seq 103] [seq 104]
Subscriber A:                          ^ next_sequence = 103
Subscriber B:                ^ next_sequence = 101
```

`MediaQueueInner.cursors` 保存的是 `Weak<SubscriberCursor>` 注册表，而不是另一份
Subscriber 管理索引。它服务于队列内部的三项决策：

1. 找到所有未关闭 cursor 中最小的 `next_sequence`，仅在所有活跃订阅者都越过对象后释放该对象；
2. 容量压力下识别仍停留在被淘汰对象之前的 cursor，为它记录丢帧与慢消费者 strike，并在阈值后关闭它；
3. 清理已经断开且不再被连接持有的 cursor。使用 `Weak` 可避免队列延长已断开连接的生命周期。

`RelayState.subscribers` 仍是面向 Relay 的权威订阅表，负责按 track 查找、连接统计和
连接移除；`MediaQueueInner.cursors` 只负责媒体队列的回收与背压。`SubscriberCursor`
本身还保存该连接专属的丢弃数、慢消费者次数和关闭状态，因此 `/stats` 可以报告每位
Subscriber 的队列视图，而无需复制媒体 payload。

最后一个 Subscriber 离开时，`RelayState::unregister_subscriber()` 会先从订阅索引移除它，
再按同一把状态锁安全移除对应的 `media_queues` 条目；`MediaQueue::unsubscribe()` 随即
移除 cursor 并回收不再需要的帧。这个顺序避免了并发重新订阅时为同一 track 产生两个
共享队列，也防止无订阅 track 长期保留媒体内存。

### 回放与 FETCH

`replay_cache.rs` 维护两类缓存：

- 最近对象缓存：用于按半开区间 Location `[start, end)` 执行 `FETCH`；
- 最新 GOP：从最近 `VideoKeyframe` 开始，保留同一 group 的对象，供统计与快速起播。

缓存受每 track 的对象数量和 payload 字节上限约束。大于单 track replay 字节上限的单个
对象只计入 ingest 总数，不写入最近对象或最新 GOP，避免一个对象直接突破内存边界。
Publisher 断开时，Relay 清除该 namespace 的缓存，因此缓存不跨 Publisher 连接恢复。

## 背压和慢订阅者处理

`media_queue.rs` 是 Relay 管理慢消费者的关键。每个 `(namespace, track)` 共享一个
队列，每个 Subscriber 保存独立 cursor。队列按对象数量、总字节数、video delta 数量与
delta 年龄施加限制。压力出现时优先：

1. 单个对象已经大于 live queue 字节上限时拒绝入队，并为活跃 cursor 记录丢弃；
2. 淘汰过期或较旧的 video delta；
3. 新关键帧到达时淘汰前一 GOP 的 delta；
4. 记录 slow strike、丢弃计数和队列快照；
5. 推进落后的 cursor、记录 slow strike；到达阈值时断开该慢连接。

这使关键帧、音频和其他 Subscriber 可以继续推进；统计会把 queued、dropped、slow 与
disconnect 信息暴露到 `/stats`。

## 共享状态与并发

`RelayState` 的主要成员如下：

| 状态 | 用途 |
|---|---|
| `replay_cache` | replay / fetch 缓存与 replay group 统计。 |
| `subscribers` | 观看者记录及 namespace/track 二级索引；记录连接专属 cursor。 |
| `media_queues` | 每个 namespace/track 的共享媒体队列。 |
| `next_subscriber_id` | 为新 Subscriber 分配内部 id。 |
| `published_tracks` | 每个 namespace 已准入的 distinct track 集合。 |
| `active_publisher_namespaces` | 防止相同 namespace 被并发 Publisher 占用。 |
| `stats` | 全局与每 track 的累计 Relay 指标。 |

共享集合与统计用 `tokio::sync::Mutex` 保护，Subscriber id 使用原子计数器分配。网络读写
和单 Subscriber 的发送在锁外进行；锁主要用于短暂的索引、缓存和计数更新。Relay 当前
没有跨进程状态同步或连接恢复能力。

一个 track 的媒体对象同时存在于 live `MediaQueue` 和 `ReplayCache` 时，两者以
`Arc<MediaObject>` 共享同一 payload；Catalog 内部的“最近对象”和“最新 GOP”也只是保存
同一 `Arc` 的不同索引视图。live 与 replay 的容量和淘汰策略仍独立，但不会因此复制媒体
payload；仅在 `FETCH` 需要写入该次发送的 fanout 时间戳时复制对象。

## 统计与运维接口

`stats/http.rs` 先绑定 TCP listener，再启动独立 HTTP task。绑定失败会让 Relay 启动失败，避免
媒体 endpoint 已提供服务但健康检查和可观测性静默缺失。

| 路径 | 含义 |
|---|---|
| `GET /healthz` | 进程内 stats server 存活探针，成功时返回 `ok`。 |
| `GET /stats` | 返回 `RelayStatsResponse`：全局计数、track 统计、Subscriber 队列快照和 replay group。 |

`/stats` 的 wire DTO 定义在 `moqcast-core::protocol`，并由 JSON Schema 生成 Web SDK
类型。Relay 内部 `RelayStats` 与对外 DTO 分离；全局和逐 track 计数通过 `RelayStats` 方法
成对更新，调用方不直接复制两套加法。字段新增时应同时更新 protocol、投影、schema 以及
Web 生成物。

`MOQCAST_WEB_ORIGIN` 控制 stats endpoint 的 CORS origin。对于公网部署，通常由
Signaling 在受信任容器网络内轮询 stats，再为 Admin 提供聚合读模型；不建议让公网浏览器
直接读取 Relay stats。设置 `MOQCAST_RELAY_STATS_TOKEN` 后，`/stats` 还要求请求携带
`x-moqcast-stats-token`；Signaling 使用相同配置自动添加该 header。`/healthz` 保持为
无鉴权的进程存活探针。

## 资源边界

Relay 对单节点进程施加以下准入上限，均可通过配置调整：总 Subscriber 数（默认 4096）、
每个 namespace 的 distinct PUBLISH track 数（默认 32），以及每条订阅连接的 distinct
FETCH request ID 数（默认 64）。Publisher 的 request ID 和 alias 集合也受同一 PUBLISH
track 上限约束，防止重复 track 或无效请求让控制面集合持续增长。live queue 与 replay
cache 另外具有固定对象数和字节上限，超大单对象不会突破这些边界。Publisher 断开时会
清理该 namespace 的 replay cache、track 准入记录和逐 track 统计。

## 当前限制

- 单进程、单节点，没有 Relay 间转发、状态复制或故障切换；
- Relay 不负责 session 创建、房间鉴权策略或持久化；
- 自动生成的 TLS identity 仅用于 localhost 开发，LAN/公网访问必须提供匹配域名或 IP SAN
  的证书；
- 当前主循环没有独立的优雅关闭编排，重启会中断现有 WebTransport 连接。

## 相关文档

- [Docker 部署配置](../deployment/server.md#运行时配置)
- [部署与运维](../deployment/server.md#运维手册)
- [Signaling 架构](signaling.md)
- [MOQT profile](../protocol/moqt-profile.md)
- [拥塞控制与队列策略](congestion-control.md)
