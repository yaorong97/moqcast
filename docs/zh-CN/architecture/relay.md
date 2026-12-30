# Relay 架构

最后更新：2026-12-30。

本文描述当前单节点 `moqcast-relay-node` 的实现。Relay 是媒体数据平面：它通过
WebTransport/QUIC 接收 Publisher 的 MOQT 对象，按 namespace 和 track 转发给
Subscriber，并提供有限的回放缓存与 HTTP 统计接口。Session 创建、用户身份和房间
目录属于 Signaling 控制面，不在 Relay 中实现。

## 边界与入口

二进制入口是 [`main.rs`](../../../services/relay/src/main.rs)。启动时它会：

1. 初始化共享结构化日志；
2. 解析配置并加载或生成 TLS identity；
3. 创建 WebTransport/QUIC endpoint；
4. 初始化全局 `MoqtRelayState`，绑定 stats HTTP listener，成功后启动 stats 任务；
5. 持续接收连接、校验媒体 token、建立 MOQT control stream，并按 token role 分派给
   Publisher 或 Subscriber。

Relay 通过 `listen.media_port`（默认 4443/udp）和 `listen.stats_port`（默认 4444/tcp）配置端口，固定监听 `0.0.0.0`。
stats 含有会话和队列状态，应只暴露给受信任网络。

```mermaid
flowchart LR
    Signaling[Signaling 控制面] -->|session response / media token| Client
    Pub[Publisher] -->|WebTransport + MOQT<br/>PUBLISH / object stream / datagram| Main
    Sub[Subscriber] -->|WebTransport + MOQT<br/>SUBSCRIBE / FETCH| Main
    Stats -->|HTTP GET /healthz<br/>GET /stats| Observer[Signaling / Admin / trusted observer]

    subgraph Relay[moqcast-relay-node]
        Main[main / lib<br/>endpoint and connection dispatch]
        Session[connection<br/>token validation]
        Moqt[moqt<br/>MOQT session and request dispatch]
        Storage[moqt/storage<br/>track cache + listener queues]
        Stats[stats<br/>HTTP projection]

        Main --> Session
        Session --> Moqt
        Moqt --> Storage
        Storage --> Moqt
        Moqt --> Stats
    end
```

## 模块职责

`src/` 同时包含 Relay 二进制和共享库。库通过 `lib.rs` 导出连接处理器、共享状态和
准入限制，MOQT 子模块保持私有。

| 文件 | 责任 | 关键内容 |
|---|---|---|
| [`main.rs`](../../../services/relay/src/main.rs) | 进程组装与连接分派 | 创建 QUIC endpoint、启动 stats 任务、接受连接、根据 token role 调用标准连接处理器。 |
| [`config.rs`](../../../services/relay/src/config.rs) | 启动配置与 TLS identity | 定义 YAML 配置；加载证书/私钥；本机开发缺少文件时生成仅包含 localhost SAN 的自签名 identity。 |
| [`connection.rs`](../../../services/relay/src/connection.rs) | 连接认证 | 解析 URL token 和可选 `role`，验证 `mct1` token。 |
| [`lib.rs`](../../../services/relay/src/lib.rs) | 共享 Relay 库入口 | 导出标准 draft-23 连接处理器、运行状态和准入限制；bench feature 下导出队列压测适配器。 |
| [`moqt.rs`](../../../services/relay/src/moqt.rs) | MOQT 会话与请求分派 | 管理共享状态和连接生命周期，将请求及对象流分派给子模块。 |
| [`moqt/control.rs`](../../../services/relay/src/moqt/control.rs) | 控制流 I/O | 建立 SETUP，读取控制帧并发送错误响应。 |
| [`moqt/publish.rs`](../../../services/relay/src/moqt/publish.rs)、[`moqt/subscribe.rs`](../../../services/relay/src/moqt/subscribe.rs) | 发布与订阅 | 接收对象并校验发布代次；等待发布者，管理订阅过滤和更新。 |
| [`moqt/live_output.rs`](../../../services/relay/src/moqt/live_output.rs)、[`moqt/fetch.rs`](../../../services/relay/src/moqt/fetch.rs) | 实时发送与回放 | 管理实时出流和关闭；处理 FETCH 的准入、发送和取消。 |
| [`moqt/storage.rs`](../../../services/relay/src/moqt/storage.rs) | track 存储与实时队列 | 维护 track 注册表、对象缓存和有界事件队列。 |
| [`moqt/storage/replay.rs`](../../../services/relay/src/moqt/storage/replay.rs)、[`moqt/storage/stats.rs`](../../../services/relay/src/moqt/storage/stats.rs) | 回放规划与统计 | 生成 FETCH 快照和回放记录，汇总 track、队列和缓存统计。 |
| [`moqt/storage/bench.rs`](../../../services/relay/src/moqt/storage/bench.rs) | 生产队列压测适配器 | 复用 `Registry`、`ingest` 和订阅队列，为 `relay-queue-bench` 提供合成发布与消费入口。 |
| [`stats.rs`](../../../services/relay/src/stats.rs) | 指标权威写入与快照组装 | 更新全局和逐 track 指标，读取 Subscriber/replay 快照并组装 `RelayStatsResponse`；不依赖 HTTP 层。 |
| [`stats/http.rs`](../../../services/relay/src/stats/http.rs) | 统计 HTTP 接口 | 负责 listener、路由、访问 token 校验和 JSON 响应。 |

## 连接认证与角色分派

Relay 不创建 session。客户端先从 Signaling 获得 Relay endpoint、namespace 和媒体 token，
随后携带 token 连接 `/moq`。

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Relay main
    participant M as connection
    participant H as MOQT connection handler

    C->>R: WebTransport request: /moq?token=...
    R->>M: AuthenticatedSession::parse(path, token secret)
    M->>M: 验证 token 签名、过期时间和 role
    alt token 有效
        R->>H: handle_moqt_connection(connection, state, namespace, role)
        H->>C: 建立 MOQT control stream 并交换 SETUP
    else 无效 token 或 role 不匹配
        R-->>C: 拒绝会话
    end
```

设置 `auth.media_token_secret` 后，Relay 仅接受由相同 secret 签发且未过期的
签名 token；未设置时保留开发 token 路径。Publisher 请求若显式带 `role`，必须与 token
声明一致；未指定时默认按 Publisher 处理。

每个 `PUBLISH` request stream 持有该 track 的发布权。请求结束时，Relay 回收该会话的
track alias，解除发布占用并通知订阅者。连接关闭时会取消并等待请求及对象流任务。
入库时校验发布代次，防止旧对象流写入重新发布的 track。

Subscriber 的 registry 记录、listener 队列和 active 计数由 `MoqtRelayState` 在同一注册或
移除操作中更新。队列触发慢消费者断开与连接自身退出使用同一个幂等移除入口，避免订阅
已经进入索引但 active 计数尚未增加，或连接已经移除但计数残留。

## 媒体数据流

### Publisher ingest 与 live fanout

Publisher 建立 `PUBLISH` 后，Relay 将对象 stream 与 datagram 统一转换为内部对象，
再交给 `moqt::storage::Registry::ingest()`。它先记录 ingest 时间戳，然后：

1. 增加全局和 track 的 ingest 计数；
2. 写入 `moqt/storage.rs` 的有界对象缓存，供后续 `FETCH` 使用；
3. 查找同一 `(namespace, track)` 的订阅 listener；
4. 将对象以 `Arc` 送入每个 listener 的有界 `mpsc` 队列；
5. 各 Subscriber 发送循环从自己的队列读取、编码并发送。

```mermaid
flowchart TD
    P[Publisher object stream or datagram] --> Decode[moqt/publish: decode object]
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

当前 live 队列位于 `moqt/storage.rs` 的 track listener 内。它不是跨连接共享的发送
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
记录丢弃与慢订阅者计数，并移除该 listener；其他订阅者继续接收后续对象。
`TrackedObject` 的 `Drop` 会回收队列深度计数，因此 `/stats` 看到的是实际尚未消费的对象。

订阅结束时，`Subscription` 的清理路径会从 `Registry` 移除对应 listener。没有 listener
的 track 仍可保留其有限对象缓存，供后续 `FETCH` 使用。

### 回放与 FETCH

`moqt/storage.rs` 维护每个 track 的有界对象缓存和最新位置。`FETCH` 从请求范围内生成
缓存快照，并过滤已经过期的对象。缓存上限包括进程级约 64 MiB、单 track 约 8 MiB 或
4096 个对象。Publisher 断开后，尚未过期且未被淘汰的对象仍可供 `FETCH` 使用；
同一 track 重新发布时会清空上一发布代次的缓存。

## 背压和慢订阅者处理

`moqt/storage.rs` 是 Relay 管理慢消费者的关键。每个 Subscriber 的 listener 队列
按对象数量和总字节数施加限制。压力出现时：

1. 单个对象超过 listener 队列字节上限时拒绝入队；
2. 队列达到对象数上限时，`try_send` 失败并记录丢弃；
3. listener 被标记为关闭并从 track 移除，释放发送端和已排队对象；
4. 记录 queued、dropped、slow 与 disconnect 统计。

这使其他 Subscriber 和 Publisher ingest 继续推进；统计会把队列和慢消费者信息暴露到
`/stats`。

## 共享状态与并发

`MoqtRelayState` 的主要成员如下：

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
| `GET /v1/media/certificate-hash` | 返回当前 WebTransport 叶证书的 SHA-256 指纹，格式为包含 32 个字节的 JSON 数组。 |

`/stats` 的 wire DTO 定义在 `moqcast-core::protocol`，并由 JSON Schema 生成 Web SDK
类型。Relay 内部 `RelayStats` 与对外 DTO 分离；全局和逐 track 计数通过 `RelayStats` 方法
成对更新，调用方不直接复制两套加法。字段新增时应同时更新 protocol、投影、schema 以及
Web 生成物。

Relay stats 和转发管理 HTTP 接口供服务端及运维工具访问，不提供浏览器跨域访问的 CORS 响应头。
Signaling 在受信任的容器网络内轮询 stats，并可从同一管理地址获取指纹。`auth.stats_token` 为必填项，`/stats`、指纹接口和转发管理接口均要求请求携带
`x-moqcast-stats-token`；Signaling 使用相同配置自动添加该 header。`/healthz` 保持为
无鉴权的进程存活探针。

## 资源边界

Relay 对单节点进程施加以下准入上限，均可通过配置调整：总 Subscriber 数（默认 4096）、
每个 namespace 的 distinct PUBLISH track 数（默认 32），以及每条订阅连接的 distinct
FETCH request ID 数（默认 64）。Publisher 的 request ID 和 alias 集合也受请求预算约束，
防止重复 track 或无效请求让控制面集合持续增长。live listener 队列和 track 对象缓存另有
固定对象数与字节上限，超大单对象不会突破这些边界。进程达到 track 上限时可淘汰
没有发布者且没有监听者的 track。

## Relay 间动态桥接（实验能力）

Relay 通过 stats HTTP 端口提供运行时转发规则接口，由调用方指定具体流和方向。每条规则只作用于一个 `(tenant, room, publisher, track)`，不会把节点上的所有流发送到对端。

```http
PUT /v1/forwarding/{rule_id}
x-moqcast-stats-token: <stats_token>
Content-Type: application/json

{
  "direction": "pull",
  "endpoint": "https://relay-a:4443/moq",
  "namespace": {"tenant_id":"demo","room_id":"live_1","publisher_id":"publisher_1"},
  "track": "camera/main/video"
}
```

`direction=pull` 表示本 Relay 从 `endpoint` 订阅并写入本地；`direction=push` 表示本 Relay 订阅本地 track 并发布到 `endpoint`。`GET /v1/forwarding` 列出规则，`GET /v1/forwarding/{rule_id}` 查询状态，`DELETE /v1/forwarding/{rule_id}` 停止并清理规则。重复提交相同规则幂等，规则 ID 配置冲突返回 `409`。任务断开后自动退避重连，状态会显示 `connecting`、`forwarding` 或 `retrying`。

接口复用 `listen.stats_port`（默认 4444，监听 `0.0.0.0`）。以下示例使用本地开发配置，在 B 上创建一条从 A 拉取视频的规则。其他环境请使用 B 的 `auth.stats_token`。

```bash
stats_header='x-moqcast-stats-token: local-dev-stats-token'
curl -H "$stats_header" -X PUT http://127.0.0.1:4444/v1/forwarding/video-from-a \
  -H 'Content-Type: application/json' \
  -d '{"direction":"pull","endpoint":"https://relay-a:4443/moq","namespace":{"tenant_id":"demo","room_id":"live_1","publisher_id":"publisher_1"},"track":"camera/main/video"}'
curl -H "$stats_header" http://127.0.0.1:4444/v1/forwarding/video-from-a
curl -H "$stats_header" -X DELETE http://127.0.0.1:4444/v1/forwarding/video-from-a
```

- 新建返回 `201`，相同 ID/内容再次 PUT 返回 `200`；不同内容返回 `409`，修改须先 DELETE 再 PUT。
- 重复创建同一目标 track 的不同规则返回 `409`；Pull 同一 track 不能配置多个上游，Push 同一 track 可以发往不同对端。
- GET 不存在的规则返回 `404`；DELETE 总是返回 `204`，包括重复删除。响应前等待本地桥接任务退出并发起连接关闭，对端回收状态异步完成。
- 状态响应包含 `id`、规则内容、`state`、`attempts`、`forwarded_objects`、`last_error`。`forwarding` 表示上游订阅和下游 track 发布均已建立，不代表持续有媒体流量；规则连接超时或发送失败后进入 `retrying`，250 ms 至 10 s 退避重试。
- 单进程最多 256 条规则，达到上限返回 `503`；请求 JSON 最大 16 KiB。规则 ID 允许 1–128 个 ASCII 字母、数字、下划线和连字符。endpoint 必须是无 query/fragment/用户密码的 HTTPS URL，track 长度为 1–256 字节。
- 规则只存在内存中，重启后需要调用方重新下发；Relay 启动时没有转发任务。静态 CLI 参数和环境变量已移除。

桥接使用实时订阅，只转发每次建链后到达的对象，不自动 FETCH 历史缓存；普通客户端订阅通过 fill 获取起播缓存。缓存快照不携带原 subgroup 的 FIN/RESET，不能直接当作实时流重新发布。重连会恢复后续实时数据，不保证补齐中断期间的对象。

数据面保留订阅响应中的 Track Properties，并在发送对象前向下游发布这些属性。实时 subgroup 的 FIN/RESET 通过 Native Subscriber 事件接口传递到 Publisher，结束后释放对应发送流；RESET 不转换成正常 FIN。Subscriber 持续读取订阅响应中的 `PUBLISH_DONE`，按 `stream_count` 等待媒体流结束（最长 10 s），再结束下游发布。规则继续保留并退避重试，以便同名 track 重新发布后恢复转发。下游连接关闭也会触发重连，即使上游暂时没有新对象。

测试覆盖 pull/push 各 80 个 group、160 个正常结束的 subgroup、多对象、RESET、属性透传、发布结束时的大对象尾部，以及下游重启和上游重新发布后的恢复；SDK 另有控制消息先到、分片读取取消和截断 FIN 的测试。这些是功能回归验证，不等同于长时间压力测试。

转发管理请求缺少 `x-moqcast-stats-token` 或令牌不匹配时返回 `401`。Relay 间的媒体连接使用开发 token 或相同的媒体 secret，目前跳过对端证书校验，仅适用于受控测试环境。此阶段未增加信令集成、拓扑发现和环路检测。桥接仍复用 Native Subscriber/Publisher，通过本机 WebTransport 连接进入本地 Relay。

## 当前限制

- 单进程、单节点，没有状态复制或故障切换；Relay 间动态 Pull/Push 仅用于实验和数据路径验证；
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
