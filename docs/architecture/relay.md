# Relay 架构

最后更新：2026-10-15。

本文描述当前单节点 `moqcast-relay-node` 的实现。Relay 是媒体数据平面：它通过
WebTransport/QUIC 接收 Publisher 的 MOQT 对象，按 namespace 和 track 转发给
Subscriber，并提供有限的回放缓存与 HTTP 统计接口。Session 创建、用户身份和房间
目录属于 Signaling 控制面，不在 Relay 中实现。

## 边界与入口

二进制入口是 [`main.rs`](../../crates/moqcast-relay/src/main.rs)。启动时它会：

1. 初始化共享结构化日志；
2. 解析配置并加载或生成 TLS identity；
3. 创建 WebTransport/QUIC endpoint；
4. 初始化全局 `StandardRelayState`，绑定 stats HTTP listener，成功后启动 stats 任务；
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
        Main[main / lib<br/>endpoint and connection dispatch]
        Session[connection<br/>token validation]
        Standard[standard<br/>MOQT session and request dispatch]
        Storage[standard/storage<br/>track cache + listener queues]
        Stats[stats<br/>HTTP projection]

        Main --> Session
        Session --> Standard
        Standard --> Storage
        Storage --> Standard
        Standard --> Stats
    end
```

## 模块职责

`src/` 是 Relay 的服务端实现目录；模块仅对这个二进制可见，并不作为 workspace
公共库 API 暴露。

| 文件 | 责任 | 关键内容 |
|---|---|---|
| [`main.rs`](../../crates/moqcast-relay/src/main.rs) | 进程组装与连接分派 | 创建 QUIC endpoint、启动 stats 任务、接受连接、根据 token role 调用标准连接处理器。 |
| [`config.rs`](../../crates/moqcast-relay/src/config.rs) | 启动配置与 TLS identity | 定义 CLI/environment 参数；加载证书/私钥；本机开发缺少文件时生成仅包含 localhost SAN 的自签名 identity。 |
| [`connection.rs`](../../crates/moqcast-relay/src/connection.rs) | 连接认证与 MOQT 会话基础设施 | 解析 URL token 和可选 `role`；验证 `mct1` token；建立双向 control stream；编码/解码 request 与 control message。 |
| [`lib.rs`](../../crates/moqcast-relay/src/lib.rs) | 共享 Relay 库入口 | 导出标准 draft-18 连接处理器、运行状态和准入限制；bench feature 下导出队列压测适配器。 |
| [`standard.rs`](../../crates/moqcast-relay/src/standard.rs) | 标准 MOQT 会话与请求分派 | 建立 control stream；处理 `PUBLISH`、`SUBSCRIBE`、`FETCH`、对象 stream 和 datagram；管理连接生命周期。 |
| [`standard/storage.rs`](../../crates/moqcast-relay/src/standard/storage.rs) | track 存储、回放和实时队列 | 维护发布 track、对象缓存、每个订阅者的有界事件队列、`FETCH` 快照和队列统计。 |
| [`standard/storage/bench.rs`](../../crates/moqcast-relay/src/standard/storage/bench.rs) | 生产队列压测适配器 | 复用 `Registry`、`ingest` 和订阅队列，为 `relay-queue-bench` 提供合成发布与消费入口。 |
| [`stats.rs`](../../crates/moqcast-relay/src/stats.rs) | 指标权威写入与快照组装 | 更新全局和逐 track 指标，读取 Subscriber/replay 快照并组装 `RelayStatsResponse`；不依赖 HTTP 层。 |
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
        M-->>R: standard MOQT control stream
        R->>H: handle_standard_connection(connection, namespace, Publisher)
    else Subscriber token
        R->>M: 建立 MOQT control stream
        M-->>R: standard MOQT control stream
        R->>H: handle_standard_connection(connection, namespace, Subscriber)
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

Subscriber 的 registry 记录、listener 队列和 active 计数由 `StandardRelayState` 在同一注册或
移除操作中更新。队列触发慢消费者断开与连接自身退出使用同一个幂等移除入口，避免订阅
已经进入索引但 active 计数尚未增加，或连接已经移除但计数残留。

## 媒体数据流

### Publisher ingest 与 live fanout

Publisher 建立 `PUBLISH` 后，Relay 将对象 stream 与 datagram 统一转换为内部对象，
再交给 `standard/storage::Registry::ingest()`。它先记录 ingest 时间戳，然后：

1. 增加全局和 track 的 ingest 计数；
2. 写入 `standard/storage.rs` 的有界对象缓存，供后续 `FETCH` 使用；
3. 查找同一 `(namespace, track)` 的订阅 listener；
4. 将对象以 `Arc` 送入每个 listener 的有界 `mpsc` 队列；
5. 各 Subscriber 发送循环从自己的队列读取、编码并发送。

```mermaid
flowchart TD
    P[Publisher object stream or datagram] --> Decode[standard: decode object]
    Decode --> Ingest[storage::Registry::ingest]
    Ingest --> Counters[RelayStats + per-track counters]
    Ingest --> Cache[bounded track object cache]
    Ingest --> Index[Track listener lookup<br/>namespace + track]
    Index --> Q[Per-listener bounded mpsc queues]
    Q --> Send1[Subscriber A send loop]
    Q --> Send2[Subscriber B send loop]
    Q --> SendN[Subscriber N send loop]
```

`Registry` 按 `(namespace, track)` 保存发布状态和 listener，不需要扫描全部观看者。
对象缓存保存一份 `Arc<Stored>`；每个 Subscriber 有自己的有界事件队列。队列容量压力会
断开落后的 listener并回收其排队对象，而不会停止整个 track 的 ingest。

### 共享队列与 Subscriber 消费

当前 live 队列位于 `standard/storage.rs` 的 track listener 内。它不是跨连接共享的发送
缓冲，而是每个订阅者一份有界 `mpsc` 队列；媒体 payload 通过 `Arc<Stored>` 在缓存和各
队列之间共享。

```text
Track listener queues:
Subscriber A: [event 101] [event 102] [event 103]
Subscriber B: [event 101]
Subscriber C: [event 101] [event 102]
```

`Registry::ingest()` 在锁内完成缓存维护和 fanout。每个 listener 的队列同时受对象数
（默认 256）和估算字节数（默认 1 MiB）限制。对象入队失败或 listener 已关闭时，Relay
记录丢弃与慢订阅者计数，并移除该 listener；其他订阅者继续接收后续对象。`Queued` 的
`Drop` 会回收队列深度计数，因此 `/stats` 看到的是实际尚未消费的对象。

订阅结束时，`Subscription` 的清理路径会从 `Registry` 移除对应 listener。没有 listener
的 track 仍可保留其有限对象缓存，供后续 `FETCH` 使用；发布结束或容量淘汰时再统一回收。

### 回放与 FETCH

`standard/storage.rs` 维护每个 track 的有界对象缓存和最新位置。`FETCH` 根据半开区间
Location `[start, end)` 从缓存生成快照，并过滤已经过期的对象。缓存上限包括进程级约
64 MiB、单 track 约 8 MiB/4096 个对象；超大单对象不会突破这些边界。Publisher 断开时，
Relay 清除该 namespace 的 track 状态，因此缓存不跨 Publisher 连接恢复。

## 背压和慢订阅者处理

`standard/storage.rs` 是 Relay 管理慢消费者的关键。每个 Subscriber 的 listener 队列
按对象数量和总字节数施加限制。压力出现时：

1. 单个对象超过 listener 队列字节上限时拒绝入队；
2. 队列达到对象数上限时，`try_send` 失败并记录丢弃；
3. listener 被标记为关闭并从 track 移除，释放发送端和已排队对象；
4. 记录 queued、dropped、slow 与 disconnect 统计。

这使其他 Subscriber 和 Publisher ingest 继续推进；统计会把队列和慢消费者信息暴露到
`/stats`。

## 共享状态与并发

`StandardRelayState` 的主要成员如下：

| 状态 | 用途 |
|---|---|
| `inner` / `Registry` | 发布 track、对象缓存、listener 队列和订阅计数。 |
| `limits` | Subscriber、namespace track 和 FETCH request 的准入限制。 |
| `changed` | track 状态变化通知，唤醒等待中的请求。 |
| `fetch_slots` | 限制并发 `FETCH` 读取。 |
| `stats` | 全局与逐 track 的累计 Relay 指标。 |

共享集合与统计用 `std::sync::Mutex` 保护，Subscriber id 和队列深度使用原子计数器。
网络读写和单 Subscriber 的发送在锁外进行；锁主要用于短暂的索引、缓存和计数更新。Relay
当前没有跨进程状态同步或连接恢复能力。

一个 track 的对象缓存和 live listener 队列都引用同一 `Arc<Stored>`，不会为每个订阅者复制
payload。缓存和队列的容量、淘汰策略仍独立；只有具体发送或 `FETCH` 编码时才生成发送所需
的临时数据。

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
FETCH request ID 数（默认 64）。Publisher 的 request ID 和 alias 集合也受请求预算约束，
防止重复 track 或无效请求让控制面集合持续增长。live listener 队列和 track 对象缓存另有
固定对象数与字节上限，超大单对象不会突破这些边界。Publisher 断开时会清理该 namespace
的 track 状态。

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
- [Relay 队列压测](../testing/relay-queue-bench.md)
