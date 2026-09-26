# Signaling 架构

最后更新：2026-09-26。

本文描述 `crates/moqcast-signaling` 中 `moqcast-signaling-server` 的当前实现。它是
MoqCast 的**控制面**：创建和关闭媒体会话、签发媒体 token、维护房间 track 目录，并在
WebSocket 上转发房间事件与自适应控制消息。媒体对象不经过该服务；Publisher 和
Subscriber 使用会话响应中的 endpoint 与 token，直接通过 WebTransport/MOQT 连接
Relay。

## 总体架构

```mermaid
flowchart LR
    Gateway[受信任业务网关<br/>可选：注入用户身份] -->|POST /v1/session| Router
    Pub[Publisher] -->|HTTP 创建/关闭会话<br/>WebSocket 房间事件和遥测| Router
    Sub[Subscriber] -->|HTTP 创建/关闭会话<br/>WebSocket 目录、QoE、关键帧请求| Router
    Admin[管理端] -->|GET /v1/admin/overview<br/>Bearer admin secret| Router
    Probe[探针与监控] -->|/healthz /readyz /metrics| Router

    subgraph Signaling[moqcast-signaling-server：控制面]
        Router[Axum Router + CORS + Trace]
        SessionAPI[session_api + auth<br/>请求校验、身份绑定、删除鉴权]
        Certificate[media_certificate<br/>证书哈希加载]
        SessionSvc[session_service<br/>能力协商、namespace、媒体 token]
        Sessions[(SessionRegistry<br/>内存会话与连接归属)]
        WS[ws_connection<br/>认证、快照、收发循环]
        Dispatch[event_dispatch<br/>事件授权、目录更新、路由]
        Hub[RoomEventHub<br/>按房间 broadcast]
        Rooms[(RoomRegistry<br/>房间 Track Catalog)]
        QoE[QoeController<br/>QoE/Relay 压力聚合]
        Lifecycle[lifecycle + session_lifecycle<br/>超时清理、关闭与发布撤销]
        Persist[registry_persistence<br/>可选 JSON 快照]
        RelayStats[RelayStatsService<br/>轮询与缓存]
        Pressure[relay_pressure + policy<br/>压力分类与自适应请求]

        Router --> SessionAPI --> SessionSvc --> Sessions
        Certificate --> SessionSvc
        Router --> WS
        WS --> Sessions
        WS --> Dispatch
        Dispatch --> Rooms
        Dispatch --> Hub
        Dispatch --> QoE
        WS --> Hub
        Rooms --> Persist
        Lifecycle --> Sessions
        Lifecycle --> Rooms
        Lifecycle --> QoE
        RelayStats --> Pressure --> QoE
        Pressure --> Hub
    end

    SessionSvc -->|session response：endpoint、namespace、token| Pub
    SessionSvc -->|session response：endpoint、namespace、token| Sub
    Hub -->|room.snapshot、track.*、<br/>keyframe/adaptation 事件| Pub
    Hub -->|room.snapshot、track.*| Sub
    RelayStats <-->|每 2 秒 GET /stats<br/>可选 x-moqcast-stats-token| Relay
    Pub -->|WebTransport + MOQT 媒体对象| Relay[moqcast-relay：数据面]
    Relay -->|WebTransport + MOQT 媒体对象| Sub
    Persist -->|可选恢复/写入| Disk[(registry JSON)]
```

## 请求、状态与后台任务

服务入口在 `main.rs`。启动时解析环境变量/CLI 参数，读取 Relay 证书哈希，恢复可选的
房间目录快照，并组装共享 `AppState`。`build_router()` 暴露以下接口：

| 路径 | 职责 |
|---|---|
| `POST /v1/session` | 校验客户端能力与可选可信网关注入的身份；创建内存会话并返回 Relay endpoint、namespace、token 和协商结果。 |
| `DELETE /v1/session/:session_id` | 用媒体 token 鉴权后删除会话；Publisher 被删除时，同时撤销其 track 并向房间广播关闭事件。 |
| `GET /v1/ws?session_id=…&ticket=…` | 用 session 响应中一次性 `signaling_ticket` 建立信令 WebSocket；ticket 被消费后不可复用，连接后先发送带 revision 的 `room.snapshot`。 |
| `GET /v1/admin/overview` | 可选的管理读模型，需独立 admin secret。 |
| `GET /healthz`、`/readyz`、`/metrics` | 存活、就绪和 Prometheus 文本指标。 |

进程还会并发运行三个可停止任务：状态清理器（每 30 秒）、Relay stats 轮询器（启用管理
API 或压力控制时，每 2 秒）和 Relay 压力控制器（显式配置时）。关闭信号会终止这些任务，
关闭 WebSocket，并在启用持久化时把最后的 room registry 快照同步写盘。

### 事件处理边界

`event_dispatch.rs` 是客户端 WebSocket 消息的策略中心。它会先以 `ConnectionInfo`
（来自服务端 session，而非客户端 payload）限定 tenant、room、role 和 publisher：

- 只有 Publisher 可以发布或撤销 track；匹配 namespace 后更新 `RoomRegistry`，再向全房间广播。
- 只有 Subscriber 可以提出关键帧请求；请求仅会定向发送给它在 session 中绑定的 Publisher。
- Subscriber QoE 报告和 Publisher telemetry 都会校验 track 与 Publisher 归属，随后记录结构化日志；QoE 报告还可能触发定向的 `publisher.adaptation.request`。
- Relay stats 派生的拥塞压力不信任客户端输入，通过同一 QoE 控制器生成定向自适应请求。

所有会话、连接、目录和 QoE 窗口均为单进程内存状态。`RoomRegistry` 为每个房间维护单调
递增的 catalog revision；`room.snapshot` 携带该 revision，后续 `track.*` 事件构成增量更新。
`RoomRegistry` 是唯一可选持久化
对象；它只保存房间 track catalog，不保存已失效的 session 或 WebSocket 连接。因此当前
实现没有多实例共享状态、跨进程广播或故障转移能力。

## 文件职责

以下表格覆盖 `crates/moqcast-signaling` 的应用代码、测试、构建文件；workspace 的通用
协议类型定义在 `moqcast-core`，不在本目录内重复列出。

| 文件 | 作用 |
|---|---|
| [`Cargo.toml`](../../crates/moqcast-signaling/Cargo.toml) | 定义 `moqcast-signaling` crate、二进制入口和依赖；生产侧使用 Axum/Tokio/Reqwest，测试侧补充 WebSocket 与 Router 测试工具。 |
| [`Dockerfile`](../../crates/moqcast-signaling/Dockerfile) | 多阶段容器构建：编译 release 二进制，在精简 Debian 镜像中以 `0.0.0.0:8080` 启动。 |
| [`src/server/main.rs`](../../crates/moqcast-signaling/src/server/main.rs) | 二进制入口和依赖组装：初始化日志、加载配置/目录、构建 `AppState` 与 Axum routes、启动后台任务和优雅关闭。 |
| [`src/server/config.rs`](../../crates/moqcast-signaling/src/server/config.rs) | 用 Clap 定义 CLI 与环境变量：监听地址、Relay endpoint/证书/token、可信网关和管理密钥、stats/压力控制、视频上限、目录持久化及 CORS origin。 |
| [`src/server/state.rs`](../../crates/moqcast-signaling/src/server/state.rs) | `AppState` 共享依赖容器，持有 session、事件 hub、room catalog、QoE、Relay stats、鉴权配置和 shutdown watch sender。 |
| [`src/server/media_certificate.rs`](../../crates/moqcast-signaling/src/server/media_certificate.rs) | 统一加载配置的或 PEM 派生的 Relay 证书 SHA-256 哈希；启动时计算一次后注入 session service。 |
| [`src/server/session_api.rs`](../../crates/moqcast-signaling/src/server/session_api.rs) | HTTP session handlers：校验 schema、namespace 与能力边界，创建 session 或鉴权删除 session。 |
| [`src/server/session_service.rs`](../../crates/moqcast-signaling/src/server/session_service.rs) | 创建 session 响应：分配 UUID、构造 Relay namespace、签发生产 HMAC 或开发 token，并从客户端能力及服务端视频策略中选出可用媒体配置。 |
| [`src/server/session_registry.rs`](../../crates/moqcast-signaling/src/server/session_registry.rs) | 进程内 session 权威表；管理过期时间、WebSocket 活跃连接所有权和安全的“仅当前连接可删除”语义。 |
| [`src/server/auth.rs`](../../crates/moqcast-signaling/src/server/auth.rs) | 认证工具：解析 Bearer token，验证媒体 token 与 server-side session claims；启用时校验可信网关密钥并覆盖 session 请求中的身份。 |
| [`src/server/ws_events.rs`](../../crates/moqcast-signaling/src/server/ws_events.rs) | 复用 `moqcast-core` 的信令 wire 类型，并集中 JSON 编解码、WebSocket query、服务端连接上下文和带可选 Publisher 定向的内部事件信封。 |
| [`src/server/ws_connection.rs`](../../crates/moqcast-signaling/src/server/ws_connection.rs) | WebSocket transport：用一次性 ticket 认证并认领 session、首发带 revision 的目录快照、socket 收发、ping/shutdown/接收滞后处理；认证后的业务事件交给 `event_dispatch`。 |
| [`src/server/event_dispatch.rs`](../../crates/moqcast-signaling/src/server/event_dispatch.rs) | 信令事件应用层：授权和归属校验、目录更新、QoE 决策，并统一执行日志、持久化和房间/Publisher 定向广播副作用。 |
| [`src/server/event_hub.rs`](../../crates/moqcast-signaling/src/server/event_hub.rs) | 以 room 为 key 的 Tokio broadcast channel 池；按需订阅、发送并在最后一个接收者离开后回收 channel。 |
| [`src/server/room_registry.rs`](../../crates/moqcast-signaling/src/server/room_registry.rs) | 纯内存房间/track catalog：快照、发布/撤销和按 Publisher 清理；不依赖 `AppState` 或文件系统。 |
| [`src/server/registry_persistence.rs`](../../crates/moqcast-signaling/src/server/registry_persistence.rs) | `RoomRegistry` 的可选 JSON 存储适配器：版本化快照、原子替换、异步合并写入、重试及停机 flush。 |
| [`src/server/qoe_controller.rs`](../../crates/moqcast-signaling/src/server/qoe_controller.rs) | 按 `(room, publisher, track)` 聚合统一 pressure signal；共享样本 TTL、连续坏样本/严重样本判断和最小自适应间隔，并保留 QoE 与 Relay 各自的触发规则。 |
| [`src/server/relay_stats_client.rs`](../../crates/moqcast-signaling/src/server/relay_stats_client.rs) | Relay `/stats` 的 HTTP 轮询、时效缓存和 watch 更新流；将累计 counters 转为窗口差值，不包含拥塞阈值策略。 |
| [`src/server/relay_pressure_policy.rs`](../../crates/moqcast-signaling/src/server/relay_pressure_policy.rs) | 将 Relay namespace、队列和 datagram/stream 指标分类为 transport/QoE pressure；由压力控制与管理读模型共享。 |
| [`src/server/relay_pressure.rs`](../../crates/moqcast-signaling/src/server/relay_pressure.rs) | 消费新的 Relay stats，关联已发布 track 与订阅者队列状态，交给 QoE 控制器判定后，将自适应请求定向广播给 Publisher。 |
| [`src/server/lifecycle.rs`](../../crates/moqcast-signaling/src/server/lifecycle.rs) | 响应 Ctrl-C/SIGTERM，并定期回收过期 session 与 QoE 样本。 |
| [`src/server/session_lifecycle.rs`](../../crates/moqcast-signaling/src/server/session_lifecycle.rs) | 统一 session/WebSocket 结束后的业务清理：删除当前连接、撤销 Publisher track、持久化目录并广播 `track.unpublished`/`session.closed`。 |
| [`src/server/admin_api.rs`](../../crates/moqcast-signaling/src/server/admin_api.rs) | 可选、只读的管理 overview；验证独立 Bearer secret，并把 room catalog 与缓存的 Relay 指标关联为房间/流/传输压力视图。 |
| [`src/server/observability.rs`](../../crates/moqcast-signaling/src/server/observability.rs) | `/healthz`、`/readyz` 与 Prometheus 文本 `/metrics`；就绪检查会验证关闭状态和关键互斥锁。 |
| [`src/server/telemetry.rs`](../../crates/moqcast-signaling/src/server/telemetry.rs) | 将已被事件分派器验证的 Subscriber QoE 和 Publisher telemetry 输出为结构化 `tracing` 日志字段。 |
| [`src/server/tests/mod.rs`](../../crates/moqcast-signaling/src/server/tests/mod.rs) | 集成测试公共夹具：构造 AppState、测试 Router、token、session、track、QoE 及 Relay stats 样本。 |
| [`src/server/tests/routes.rs`](../../crates/moqcast-signaling/src/server/tests/routes.rs) | 端到端 route 测试，覆盖创建/删除 session、WebSocket 鉴权、track 发布和断开后的目录清理。 |
| [`src/server/tests/qoe_and_relay_pressure.rs`](../../crates/moqcast-signaling/src/server/tests/qoe_and_relay_pressure.rs) | 回归测试 Relay 压力的连续坏窗口门槛，以及健康窗口如何重置压力计数。 |

## 与 Relay 的契约

Signaling 与 Relay 的连接仅限于两类控制面数据：创建 session 时返回的媒体 endpoint、
namespace、token 和证书哈希，以及可选的 Relay `/stats` 轮询。二者必须配置相同的
`MOQCAST_MEDIA_TOKEN_SECRET`，才能让 Relay 接受 Signaling 签发的生产 token。媒体流、
MOQT 的 `PUBLISH`/`SUBSCRIBE`/`FETCH` 以及慢消费者队列都属于 Relay 数据面；其内部
实现见 [Relay 架构](../relay/architecture.md)。信令 wire 格式和事件字段见
[信令协议](../protocol/signaling.md)。

## 运行时注意事项

- `MOQCAST_SESSION_CREATION_SECRET` 启用后，只有受信任网关可创建 session；浏览器不应持有此 secret。未启用时是本地开发兼容模式，应置于可信 HTTPS 边界后。
- `MOQCAST_ADMIN_SECRET` 与媒体/session token 分离；管理 API 应只对管理网络或网关开放。
- `MOQCAST_REGISTRY_PATH` 仅改善重启后的目录可见性，不能恢复客户端连接或正在使用的 session。
- 仅在配置 `MOQCAST_RELAY_PRESSURE_URL` 时启用基于 Relay 队列压力的控制回路；仅启用管理 API 时也会轮询 stats，但不会发送自适应请求。
- 当前实现刻意保持单实例。未来多副本时，session、room revision、QoE 节流和房间事件必须迁移至共享状态/跨实例 pub-sub，并为每个 room 或 Relay 压力回路指定唯一决策者；不能仅通过增加 Signaling 副本扩容。
