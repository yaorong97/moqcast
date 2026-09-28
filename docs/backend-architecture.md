# MoqCast 后端架构

最后更新：2026-09-28。

本文描述当前单节点后端实现。协议对象以 `moqcast-core` 为唯一来源，信令服务负责控制面，Relay 负责媒体面；多节点调度、录制和跨 Relay 转发仍属于后续阶段。

## 组件边界

```text
Client
  |-- HTTPS / WebSocket --> Signaling
  |                         |-- session、鉴权、房间和 track catalog
  |                         |-- QoE 聚合和 adaptation request
  |                         `-- Relay stats 缓存和管理 API
  |
  `-- WebTransport/MOQT --> Relay
                            |-- publisher ingest
                            |-- subscriber fanout queue
                            |-- latest-group replay
                            `-- /stats
```

`moqcast-core::protocol` 定义以下共享 wire DTO，并通过 JSON Schema 生成 Web 类型和 validator：

- session request/response；
- client/server signaling envelope；
- `SubscriberQoeReport` 及其 context、video、audio、relay 分组；
- `PublisherTelemetryReport` 及其 identity、congestion、profile、send、transport、relay、QoE 分组；
- Relay 聚合、track、subscriber 和 replay-group stats。

Rust 内部通过组合结构表达职责，现有 JSON 字段保持扁平，以兼容已经发布的 wire contract。

## Signaling

入口文件 [main.rs](../crates/moqcast-signaling/src/server/main.rs) 只负责配置、依赖组装、路由、后台任务和优雅关闭。业务模块位于 `crates/moqcast-signaling/src/server/`：

| 模块 | 职责 |
|---|---|
| `session_api.rs` | 创建/删除 session 的 HTTP 处理与请求校验 |
| `auth.rs` | Bearer token、媒体 claims、trusted gateway 身份 |
| `session_registry.rs` | 活跃 session、连接所有权和过期回收 |
| `room_registry.rs` | 内存 room/track catalog 与 revision 游标 |
| `ws_connection.rs` | WebSocket 升级、收发循环和断连清理 |
| `ws_protocol.rs` | WebSocket wire 类型、编解码与连接上下文 |
| `event_dispatch.rs` | client event 鉴权、规范化和转发决策 |
| `event_hub.rs` | 按房间隔离的广播通道 |
| `qoe_controller.rs` | QoE 窗口、压力评分、节流和 adaptation 建议 |
| `relay_stats_service.rs` | Relay `/stats` 轮询、缓存、计数器差值窗口和新鲜度 |
| `relay_pressure_controller.rs` | 消费 Relay 快照并生成控制面压力建议 |
| `room_revision_persistence.rs` | room revision 快照加载、合并写入与停机刷新 |
| `admin_api.rs` | 鉴权后的管理投影和 Relay stats 索引连接 |
| `observability.rs` | health、readiness 和 Prometheus 文本指标 |
| `session_cleanup.rs` / `process_lifecycle.rs` | session 清理、janitor 和进程优雅关闭 |
| `telemetry.rs` | 结构化 QoE/Publisher telemetry 日志 |
| `config.rs` / `state.rs` | 启动配置和共享应用状态 |

HTTP 路由由唯一的 `build_router()` 构造，生产服务和集成测试使用同一路由。WebSocket 同一 session 的新连接会取得所有权；旧连接不能清理新连接持有的 session。

### Relay stats 数据流

`RelayStatsService` 是 Relay 统计的唯一抓取方：

```text
Relay GET /stats
  -> RelayStatsService（每 2s）
  -> raw snapshot + counter delta window
  |-- watch channel -> Relay pressure controller -> QoeController
  `-- fresh cache   -> GET /v1/admin/overview
```

- 管理请求不执行 Relay 网络 I/O，只读取缓存。
- 管理页和压力控制消费同一个 `RelayStatsReading`，避免口径和采样窗口不同。
- 累计计数器先转换为相邻快照差值，再计算 datagram failure、stream fallback 和 slow subscriber 压力。
- 首个快照只建立基线，不把历史累计值当成当前压力。
- Relay 计数器重置按新计数重新建立窗口。
- 连续 6 秒没有成功快照时，管理 API 返回 `relay_available = false`；下一次成功轮询会自动恢复。
- `MOQCAST_RELAY_PRESSURE_URL` 启用压力控制，并覆盖共享统计源 URL；只启用管理后台时使用 `MOQCAST_RELAY_STATS_URL`。

### 生命周期

收到 `SIGINT` 或 `SIGTERM` 后，Signaling 会：

1. 广播 shutdown，WebSocket、Relay stats、压力控制和 janitor 开始停止；
2. Axum 停止接收新连接并完成 HTTP 优雅关闭；
3. 等待后台任务退出；
4. 刷新最新 room/track catalog 快照。

session 不会跨进程恢复，因为对应 WebSocket 和媒体连接已经失效。

## Relay

入口文件 [main.rs](../crates/moqcast-relay/src/node/main.rs) 负责 WebTransport endpoint、连接接收和顶层分派。业务模块位于 `crates/moqcast-relay/src/node/`：

| 模块 | 职责 |
|---|---|
| `config.rs` | CLI 和 TLS identity |
| `connection.rs` | MOQT setup、control stream 和 session 参数 |
| `publisher.rs` | PUBLISH control、namespace 发布权和子任务生命周期 |
| `publisher_ingest.rs` | 对象 stream/datagram 接收、alias 解析和 `MediaObject` 解码 |
| `subscriber.rs` | SUBSCRIBE control、live queue 消费和连接清理 |
| `fetch.rs` | FETCH 授权、replay cache 查询和回放响应编码 |
| `media_queue.rs` | 共享有界队列、独立 cursor、delta 淘汰和 slow strike |
| `subscriber_registry.rs` | subscriber id 主表和 namespace/track 二级索引 |
| `fanout.rs` | ingest 提交、replay cache 写入和 track 定向 fanout |
| `replay_cache.rs` | 有界 replay cache 和 FETCH 范围查询 |
| `state.rs` | Publisher/Subscriber 生命周期、准入状态和共享 registry |
| `stats.rs` | 全局与逐 track 指标更新、`/healthz`、`/stats` 和协议 DTO 投影 |

Relay 内部累计状态 `RelayStats` 与对外 `RelayStatsResponse` 分离，投影集中在 `stats.rs`；新增 wire 字段时应同时更新 `moqcast-core::protocol`、投影和 Schema，而不是在多个 handler 手工拼接。

## 并发与锁

- Signaling 的 session、room catalog 和 QoE 窗口使用短临界区同步锁；异步网络请求不会持锁执行。
- Relay 的 replay cache、subscriber registry 和统计使用异步锁；同一 track 的 subscriber 共享一份媒体队列并持有独立 cursor，慢观看者不会阻塞 ingest 或其他观看者。
- Relay subscriber registry 同时维护 `by_id` 和 `(namespace, track)` 索引，fanout 不扫描全部 subscriber。
- 管理 API 为 Relay track/subscriber stats 构造一次请求内索引，避免按 catalog stream 重复全表扫描。

## 测试边界

后端自动化覆盖：

- session/token/身份和 capability 校验；
- room 隔离、事件权限、QoE/adaptation 阈值和节流；
- registry 持久化、过期清理和优雅停止；
- Relay 队列、namespace 隔离、token、fanout 和 stats 投影；
- 真实 Axum HTTP 路由的 session 创建/删除；
- 本地 TCP WebSocket 升级、track publish 和断连清理；
- Relay stats 首次无数据、过期、失败恢复、计数器重置和共享缓存。

自动化通过不等于公网链路已验收。浏览器摄像头/屏幕采集、真实弱网、移动设备和第三方 MOQT 互操作仍按 [Roadmap](roadmap.md) 执行。

## 维护规则

- wire DTO 只在 `moqcast-core` 定义，Web 类型由 Schema 生成。
- 入口文件只做组装；新业务进入对应模块。
- 内部状态与 API DTO 使用显式转换函数。
- 累计计数与窗口差值不得混用。
- 后台任务必须监听统一 shutdown 信号。
- 新 HTTP/WebSocket 行为至少补一条使用生产路由的集成测试。
