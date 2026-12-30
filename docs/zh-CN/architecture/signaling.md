# Signaling 架构

最后更新：2026-12-23。

本文描述 `services/signaling` 中 `moqcast-signaling-server` 的当前实现。它是
MoqCast 的**控制面**：创建和关闭媒体会话、签发媒体 token、维护房间 track 目录，并在
WebSocket 上转发房间事件与自适应控制消息。媒体对象不经过该服务；Publisher 和
Subscriber 使用会话响应中的 endpoint 与 token，直接通过 WebTransport/MOQT 连接
Relay。

客户端连接与关闭的时序图见 [信令连接与交互时序](../protocol/signaling-interactions.md)。

## 源码目录

`src/main.rs` 负责组装依赖、调度后台任务和响应停机信号，`src/router.rs` 注册路由，
`src/state.rs` 保存共享依赖并为各接口组装所需状态。

- `session/`：创建、鉴权、注册与清理；
- `room.rs`：跨 session、catalog、signaling 和 adaptation 共享的房间标识；
- `events.rs`：跨 catalog、adaptation 和 WebSocket 传输共享的类型化房间事件；
- `catalog/`：track 目录、room revision 与持久化；
- `signaling/`：WebSocket 连接和消息编解码、事件分发、房间广播与客户端遥测日志；
- `adaptation/`：QoE、Relay 压力策略与自适应请求；
- `admin/`：管理概览 API、健康探针和 Prometheus 指标；
- `config.rs`：启动配置的定义、默认值和校验；
- `relay/`：Relay 管理接口客户端，负责获取证书指纹和采集统计数据；
- `tests/`：跨模块路由和客户端互操作测试。

这些模块仅在服务二进制内部可见，不增加公共 crate API。

`relay/stats.rs` 的统计服务由 `main.rs` 创建并启动轮询，经 `AppState` 共享。它只提供原始 Relay
快照。`RelayPressureAdapter` 订阅统计更新，通过 `AdaptationService` 更新每条 track 的压力窗口。
`admin` 读取缓存和压力快照，与压力控制共用 `RelayStatsIndex` 的订阅者匹配逻辑。
管理 API 是否启用由 `auth.admin_secret` 单独控制。

## 总体架构

```mermaid
flowchart LR
    Gateway[受信任业务网关<br/>可选：注入用户身份] -->|POST /v1/session| Router
    Pub[Publisher] -->|HTTP 创建/关闭会话<br/>WebSocket 房间事件和遥测| Router
    Sub[Subscriber] -->|HTTP 创建/关闭会话<br/>WebSocket 目录、QoE、关键帧请求| Router
    Admin[管理端] -->|GET /v1/admin/overview<br/>Bearer admin secret| Router
    Probe[探针与监控] -->|/healthz /readyz /metrics| Router

    subgraph Signaling[moqcast-signaling-server：控制面]
        Router[Axum Router + Trace]
        SessionAPI[session/api + auth<br/>请求校验、身份绑定、删除鉴权]
        Certificate[relay/certificate_hash<br/>Relay 证书指纹缓存]
        Manager[SessionManager<br/>会话准入、注册、连接归属与移除]
        Factory[SessionFactory<br/>能力协商、namespace、媒体 token]
        Sessions[(SessionRegistry<br/>内存会话与连接归属)]
        WS[ws_connection<br/>认证、快照、收发循环]
        Dispatch[event_dispatch<br/>事件授权、语义校验、路由]
        Catalog[CatalogService<br/>目录事务边界]
        Hub[RoomEventHub<br/>按房间 broadcast]
        Rooms[(RoomRegistry<br/>房间 Track Catalog)]
        QoE[AdaptationService<br/>QoeController + RelayPressureWindow]
        Signals[qoe_signal<br/>压力分类]
        Adaptation[adaptation<br/>自适应事件构造与定向发布]
        Janitor[main<br/>定时清理]
        Cleanup[SessionCleanup<br/>撤销轨道、广播会话关闭]
        Persist[catalog/persistence<br/>可选 revision 游标快照]
        RelayStats[RelayStatsService<br/>轮询与缓存]
        Pressure[RelayPressureAdapter<br/>轨道匹配与压力判定]

        Router --> SessionAPI --> Manager
        Certificate --> SessionAPI
        Manager --> Factory
        Manager --> Sessions
        Manager --> Cleanup
        Router --> WS
        WS --> Manager
        WS --> Dispatch
        Dispatch -->|检查发布连接归属| Manager
        Dispatch --> Catalog
        Dispatch --> QoE
        WS --> Hub
        Catalog --> Rooms
        Catalog --> Hub
        Catalog --> Persist
        Janitor --> Manager
        Janitor --> QoE
        Cleanup --> Catalog
        Cleanup --> Hub
        QoE --> Signals
        RelayStats --> Pressure --> Catalog
        Pressure --> QoE
        QoE --> Adaptation --> Hub
    end

    SessionAPI -->|session response：endpoint、namespace、token| Pub
    SessionAPI -->|session response：endpoint、namespace、token| Sub
    Hub -->|room.snapshot、track.*、<br/>keyframe/adaptation 事件| Pub
    Hub -->|room.snapshot、track.*| Sub
    RelayStats <-->|每 2 秒 GET /stats<br/>可选 x-moqcast-stats-token| Relay
    Certificate <-->|按需启用 GET /v1/media/certificate-hash| Relay
    Pub -->|WebTransport + MOQT 媒体对象| Relay[moqcast-relay：数据面]
    Relay -->|WebTransport + MOQT 媒体对象| Sub
    Persist -->|可选恢复/写入 revision| Disk[(registry JSON v2)]
```

## 请求、状态与后台任务

服务入口在 `main.rs`。启动时加载 `-c` 指定的 YAML 配置，初始化 Relay 指纹来源，恢复可选的
房间 revision 游标，并组装共享 `AppState`。`router.rs` 中的 `build_router()` 暴露以下接口：

| 路径 | 职责 |
|---|---|
| `GET /v1/catalog?tenant_id=…&room_id=…` | 返回指定房间的 `{revision, tracks}`；在创建 subscriber session 前发现 publisher，不创建临时 session。 |
| `POST /v1/session` | 校验客户端能力与可选可信网关注入的身份；创建内存会话并返回 Relay endpoint、namespace、token 和协商结果。 |
| `DELETE /v1/session/:session_id` | 用媒体 token 或已配置的管理密钥鉴权后删除会话。关闭 Publisher 会话时撤销其 track 并广播关闭事件。 |
| `GET /v1/ws?session_id=…&ticket=…` | 用 session 响应中一次性 `signaling_ticket` 建立信令 WebSocket；ticket 被消费后不可复用，连接后先发送带 revision 的 `room.snapshot`。 |
| `GET /v1/admin/overview` | 可选的管理读模型，需独立 admin secret。 |
| `GET /healthz`、`/readyz`、`/metrics` | 存活、就绪和 Prometheus 文本指标。 |

进程启动每 30 秒运行的状态清理器、每 2 秒运行的 Relay stats 轮询器，以及订阅统计更新的
Relay 压力控制器。自动发现模式额外每 2 秒向 Relay 获取指纹。未取得指纹或上次成功获取已超过
6 秒时，`/readyz` 和创建会话返回 `503`。关闭信号会终止这些任务，
关闭 WebSocket，并在启用持久化时把最后的 room revision 游标同步写盘。

### 会话生命周期

`SessionManager` 独占会话表，准入检查、响应生成和注册在同一次写锁内完成。WebSocket 用一次性
ticket 认领连接，获得由服务端记录生成的 `AuthenticatedConnection`。Publisher 消息分发时，
管理器在读锁内再次检查连接归属，并持锁到同步目录操作完成。删除、断开或定时清理先在写锁内
移除会话，再释放锁并让 `SessionCleanup` 撤销轨道和广播关闭事件。会话锁不会跨越 WebSocket
异步读写。

### 事件处理边界

`event_dispatch.rs` 是客户端 WebSocket 消息的策略中心。它会先以 `AuthenticatedConnection`
（来自服务端 session，而非客户端 payload）限定 tenant、room、role 和 publisher：

- 只有 Publisher 可以发布或撤销 track；匹配 namespace 后交给 `CatalogService` 提交。
- 只有 Subscriber 可以提出关键帧请求；服务端使用认证后的连接身份重建事件，再定向发送给 session 绑定的 Publisher，不转发客户端原始 JSON。
- Subscriber QoE 报告和 Publisher telemetry 都会校验 track 与 Publisher 归属，随后记录结构化日志；QoE 报告还可能触发定向的 `publisher.adaptation.request`。
- Relay 拥塞压力由服务端根据 Relay stats 计算，与 Subscriber QoE 报告共用 `AdaptationService` 生成定向自适应请求。

`CatalogService` 是目录的唯一提交边界。它在同一把 registry 锁内完成 track 变更、revision
分配、canonical 事件广播和持久化入队；单条变更广播 `track.*` 增量，批量变更广播一次
完整 `room.snapshot`。每条实际变更仍递增 revision，因此并发提交的事件顺序与 snapshot
revision 一致。每条 track 都记录发布它的 `owner_session_id`；旧 WebSocket/session 的延迟
清理不能删除同一 Publisher 新 session 重新发布的 track。最后一条 track 移除后，房间只保留
revision 游标。活跃房间和空房间合计达到 8192 个时，新房间优先回收最早清空的房间游标。
已回收游标的最大值作为未知房间的 revision 下限，仍有记录的房间继续使用各自的游标。

`room.snapshot` 和服务端 `track.published`/`track.unpublished` 都携带 revision。客户端以首个
snapshot 建立基线，并忽略不大于当前 revision 的增量，这样订阅 broadcast 后再取 snapshot
产生的重复事件不会重复应用；broadcast receiver 滞后时服务端会立即补发最新 snapshot，
客户端也会忽略队列中 revision 较旧的增量。

所有会话、连接、活跃目录和 QoE 窗口均为单进程内存状态。可选的 v2 registry 文件只保存
保留的房间游标及 revision 下限，不保存活跃 track，因为进程重启后原 session 和 WebSocket 已经
失效。Publisher 重连后必须重新发布 track。加载 v1 文件时会丢弃旧 track，并把含 track 的
房间 revision 前移一次，显式表示目录已转为空。当前实现没有多实例共享状态、跨进程广播或
故障转移能力。

### 状态所有权

| 状态 | 权威组件 | 生命周期/持久化 |
|---|---|---|
| Session、一次性 ticket、连接归属 | `SessionManager` 持有的 `SessionRegistry` | 超时、删除或连接结束时清理。 |
| Track、owner session、room revision | `CatalogService` + `RoomRegistry` | 活跃 track 仅在内存；可选文件只保存 revision。 |
| 房间事件订阅 | `RoomEventHub` | 进程内；最后一个 receiver 离开后回收 channel。 |
| QoE 压力窗口与节流 | `AdaptationService` 持有的 `QoeController` | 进程内，按样本 TTL 清理。 |
| Relay stats 读模型 | `RelayStatsService` | 进程内缓存；轮询新原始快照覆盖。 |
| Relay 压力窗口 | `AdaptationService` 持有的 `RelayPressureWindow` | 进程内按 track 保存累计计数基线和最新差值，供 adaptation 与管理读模型共享。 |

## 文件职责

以下表格覆盖 `services/signaling` 的应用代码、测试、构建文件；workspace 的通用
协议类型定义在 `moqcast-core`，不在本目录内重复列出。

| 文件 | 作用 |
|---|---|
| [`Cargo.toml`](../../../services/signaling/Cargo.toml) | 定义 `moqcast-signaling` crate、二进制入口和依赖；生产侧使用 Axum/Tokio/Reqwest，测试侧补充 WebSocket 与 Router 测试工具。 |
| [共享 Dockerfile](../../../services/Dockerfile) | 与 Relay 共用编译阶段，`signaling` 目标只打包信令服务。 |
| [`src/main.rs`](../../../services/signaling/src/main.rs) | 初始化日志、加载配置和目录、构建 `AppState`，调用 [`src/router.rs`](../../../services/signaling/src/router.rs) 注册路由，启动后台任务并处理优雅关闭。 |
| [`src/config.rs`](../../../services/signaling/src/config.rs) | 从 `-c / --config` 指定的 YAML 文件加载启动配置：监听地址、Relay endpoint/证书/token、可信网关和管理密钥、stats/压力控制、视频上限、目录持久化。 |
| [`src/room.rs`](../../../services/signaling/src/room.rs) | 定义跨模块共享的 `RoomKey`，标识 tenant 与 room；不包含 catalog 状态。 |
| [`src/state.rs`](../../../services/signaling/src/state.rs) | `AppState` 持有共享服务、鉴权配置和停机信号，按需组装 `SessionApi`、`AdminApi`、`WsState` 和 `Observability`。 |
| [`src/relay/certificate_hash.rs`](../../../services/signaling/src/relay/certificate_hash.rs) | 解析显式配置的指纹，或轮询 Relay 管理接口并维护指纹缓存，供创建 session 时下发。 |
| [`src/session/api.rs`](../../../services/signaling/src/session/api.rs) | 处理 HTTP 参数、身份认证、请求校验和错误映射，读取 Relay 证书指纹并调用会话管理器。 |
| [`src/session/manager.rs`](../../../services/signaling/src/session/manager.rs) | 管理会话表和锁，协调准入、注册、连接认领、活跃时间、删除及过期清理。 |
| [`src/session/identity.rs`](../../../services/signaling/src/session/identity.rs) | 定义 WebSocket 与事件分发共享的认证连接身份。 |
| [`src/session/factory.rs`](../../../services/signaling/src/session/factory.rs) | 创建 session 响应：分配 UUID、构造 Relay namespace、签发生产 HMAC 或显式开发 token，并从客户端能力及服务端视频策略中选出可用媒体配置；生产签名失败会向上返回错误。 |
| [`src/session/registry.rs`](../../../services/signaling/src/session/registry.rs) | 进程内 session 权威表；管理过期时间、WebSocket 活跃连接所有权和安全的“仅当前连接可删除”语义。 |
| [`src/session/auth.rs`](../../../services/signaling/src/session/auth.rs) | 认证工具：解析 Bearer token，验证媒体 token 与 server-side session claims；启用时校验可信网关密钥并覆盖 session 请求中的身份。 |
| [`src/signaling/ws_protocol.rs`](../../../services/signaling/src/signaling/ws_protocol.rs) | 使用 `moqcast-core::protocol` 的类型编解码 WebSocket JSON 消息，并校验客户端消息的协议版本。 |
| [`src/signaling/ws_connection.rs`](../../../services/signaling/src/signaling/ws_connection.rs) | 解析 WebSocket 查询参数，用一次性 ticket 认领 session，建立认证连接上下文，发送带 revision 的目录快照并处理收发、心跳、停机与订阅滞后。 |
| [`src/signaling/event_dispatch.rs`](../../../services/signaling/src/signaling/event_dispatch.rs) | 校验授权和连接归属，调用 `CatalogService` 和 `AdaptationService`，并为关键帧请求生成经服务端身份归一化的定向事件。 |
| [`src/events.rs`](../../../services/signaling/src/events.rs) | 管理按 room 划分的广播 channel 和类型化事件，支持定向发送给指定 Publisher。 |
| [`src/catalog/service.rs`](../../../services/signaling/src/catalog/service.rs) | 按序提交目录变更、广播事件并将 revision 入队。管理接口和 Relay 压力控制通过只读 [`CatalogSnapshot`](../../../services/signaling/src/catalog/registry.rs) 遍历目录，无需持有读锁。 |
| [`src/catalog/api.rs`](../../../services/signaling/src/catalog/api.rs) | `GET /v1/catalog`：只注入 `CatalogService`，验证 tenant/room 标识并返回目录快照，让观看端在创建 session 前发现目标 publisher。 |
| [`src/catalog/registry.rs`](../../../services/signaling/src/catalog/registry.rs) | 记录轨道归属，按 owner 清理轨道，分开维护活跃房间和按清空顺序回收的历史游标。增量维护轨道数和估算字节数。 |
| [`src/catalog/persistence.rs`](../../../services/signaling/src/catalog/persistence.rs) | 后台合并变更通知，从同一份目录快照读取游标和 revision 下限，原子写入 v2 JSON 文件。支持 v1 迁移、重试和停机写盘，不恢复活跃 track。 |
| [`src/adaptation/qoe_signal.rs`](../../../services/signaling/src/adaptation/qoe_signal.rs) | 把 Subscriber QoE 或 Relay 压力指标分类为统一的 typed pressure signal，并生成原因和评分。 |
| [`src/adaptation/qoe_controller.rs`](../../../services/signaling/src/adaptation/qoe_controller.rs) | 由 [`AdaptationService`](../../../services/signaling/src/adaptation/service.rs) 管理，按 `(room, publisher, track)` 聚合压力信号，处理样本过期、连续异常判断、节流和自适应建议。 |
| [`src/adaptation/adaptation_request.rs`](../../../services/signaling/src/adaptation/adaptation_request.rs) | 把 typed QoE suggestion 映射成统一的 `publisher.adaptation.request`，并定向发布给目标 Publisher。 |
| [`src/relay/stats.rs`](../../../services/signaling/src/relay/stats.rs) | 轮询 Relay `/stats`，维护原始快照的时效缓存，并通过 watch 发送更新。 |
| [`src/adaptation/relay_pressure_policy.rs`](../../../services/signaling/src/adaptation/relay_pressure_policy.rs) | 将 Relay namespace、队列和 datagram/stream 指标分类为 transport/QoE pressure；由压力控制与管理读模型共享。 |
| [`src/adaptation/relay_pressure_adapter.rs`](../../../services/signaling/src/adaptation/relay_pressure_adapter.rs) | 订阅 Relay stats，通过目录快照和 [`RelayStatsIndex`](../../../services/signaling/src/relay/stats_index.rs) 匹配已发布轨道与订阅者，在 QoE 锁外计算压力，再根据 `AdaptationService` 的建议向 Publisher 定向发送请求。 |
| [`src/adaptation/relay_pressure_window.rs`](../../../services/signaling/src/adaptation/relay_pressure_window.rs) | 将 Relay track 累计计数转换为窗口差值，保存最新压力窗口供 adaptation 和管理读模型使用。 |
| [`src/session/cleanup.rs`](../../../services/signaling/src/session/cleanup.rs) | 接收管理器已移除的会话，调用 `CatalogService` 清理 Publisher 拥有的轨道，再通过 `RoomEventHub` 广播 `session.closed`。 |
| [`src/admin/api.rs`](../../../services/signaling/src/admin/api.rs) | 验证独立 Bearer secret，通过只读目录快照、Relay 统计索引和压力快照生成房间、流及传输压力概览。 |
| [`src/admin/observability.rs`](../../../services/signaling/src/admin/observability.rs) | 提供 `/healthz`、`/readyz` 和 Prometheus 文本 `/metrics`，通过 `SessionManager`、`CatalogService` 和 `AdaptationService` 的只读接口获取计数。 |
| [`src/signaling/telemetry.rs`](../../../services/signaling/src/signaling/telemetry.rs) | 将已被事件分派器验证的 Subscriber QoE 和 Publisher telemetry 输出为结构化 `tracing` 日志字段。 |
| [`src/tests.rs`](../../../services/signaling/src/tests.rs) | 跨模块测试公共夹具：构造 AppState、测试 Router、token、session、track、QoE 及 Relay stats 样本。 |
| [`src/tests/integration/routes.rs`](../../../services/signaling/src/tests/integration/routes.rs) | HTTP/WebSocket 路由集成测试，覆盖创建/删除 session、WebSocket 鉴权、带 revision 的 track 发布、断开清理，以及原生客户端与服务端的统一协议契约。 |
| [`src/tests/unit/qoe_and_relay_pressure.rs`](../../../services/signaling/src/tests/unit/qoe_and_relay_pressure.rs) | 回归测试 Relay 压力的连续坏窗口门槛，以及健康窗口如何重置压力计数。 |

## 与 Relay 的契约

Signaling 持续轮询 Relay `/stats`，并在自动发现模式下获取 Relay 已对外提供的证书指纹。
创建 session 时，Signaling 返回媒体 endpoint、namespace、token 和可用的证书指纹。二者必须配置相同的
`auth.media_token_secret`，才能让 Relay 接受 Signaling 签发的生产 token。媒体流、
MOQT 的 `PUBLISH`/`SUBSCRIBE`/`FETCH` 以及慢消费者队列都属于 Relay 数据面；其内部
实现见 [Relay 架构](relay.md)。信令 wire 格式和事件字段见
[信令协议](../protocol/signaling.md)。

## 运行时注意事项

- `auth.session_creation_secret` 启用后，只有受信任网关可创建 session；浏览器不应持有此 secret。未启用时是本地开发兼容模式，应置于可信 HTTPS 边界后。
- `auth.admin_secret` 与媒体/session token 分离；管理 API 应只对管理网络或网关开放。
- `registry_path` 保存 room revision 游标，避免同一部署重启后目录序号回退；它不恢复活跃 track、客户端连接或 session。Publisher 必须在重连后重新发布 track。
- Relay 队列压力感知与通知默认持续运行，通过 `relay.stats_url` 获取数据，与管理 API 共用统计缓存；是否根据建议调整编码器由推流客户端的速率控制模式决定。
- 当前实现刻意保持单实例。未来多副本时，session、room revision、QoE 节流和房间事件必须迁移至共享状态/跨实例 pub-sub，并为每个 room 或 Relay 压力回路指定唯一决策者；不能仅通过增加 Signaling 副本扩容。

浏览器通过页面同源的 `/v1/` 代理访问 Signaling：公网由入口 Nginx 转发，本地容器由前端 Nginx 转发，开发模式由 Vite 转发 HTTP 和 WebSocket。Signaling 不配置前端地址，也不提供 CORS 许可响应头；接口鉴权仍由 session token、可信网关密钥和管理密钥执行。
