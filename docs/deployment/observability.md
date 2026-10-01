# 服务端观测接口

最后更新：2026-09-18。

本文说明当前单节点服务的 health、metrics、Relay stats 和 Admin overview。Relay stats
的机器契约由 `schemas/protocol/v1/relay-stats-response.schema.json` 定义。

## 端点

| 服务 | 端点 | 鉴权 | 用途 |
|---|---|---|---|
| Signaling | `GET /healthz` | 无 | 进程存活 |
| Signaling | `GET /readyz` | 无 | shutdown 与核心 registry lock 检查 |
| Signaling | `GET /metrics` | 无 | Prometheus 文本指标 |
| Signaling | `GET /v1/admin/overview` | Admin Bearer token | room/stream/Relay 聚合视图 |
| Relay stats server | `GET /healthz` | 无 | stats HTTP 进程存活 |
| Relay stats server | `GET /stats` | 配置 token 时要求 `x-moqcast-stats-token`；非 loopback 监听必须配置 token | 版本化 Relay JSON stats |

这些端点的“无鉴权”不表示应公开到互联网。生产环境只应公开必要的 Signaling API，
`/metrics`、Relay stats 和 readiness 应通过内网、反向代理 ACL、VPN 或监控网络访问。

## Signaling health 与 readiness

`/healthz` 返回文本 `ok`，只证明事件循环仍能处理 HTTP。

`/readyz` 在以下条件全部满足时返回 `200 ok`：

- 服务尚未进入 shutdown；
- session registry lock 可用；
- room registry lock 可用；
- QoE controller lock 可用。

它不检查 Relay、公网 UDP、证书、数据库或浏览器媒体链路。失败时返回 503。

## Signaling metrics

`/metrics` 当前暴露四个 gauge：

| 指标 | 含义 |
|---|---|
| `moqcast_signaling_active_sessions` | 内存中的活跃 signaling session 数 |
| `moqcast_signaling_rooms` | room catalog 数 |
| `moqcast_signaling_tracks` | track catalog entry 数 |
| `moqcast_signaling_qoe_track_windows` | 活跃 QoE 聚合窗口数 |

当前没有请求时延、错误率或 Relay 网络指标。采集端不得把缺失指标解释为零错误。

## Relay stats

`/stats` 返回 `RelayStatsResponse`，必须先校验 `schema_version`。Web SDK 提供
`validateRelayStatsResponse()`。

### 累计计数

下列字段从 Relay 进程启动起累计，重启后归零：

- `publisher_connections`、`subscriber_connections`、`dropped_subscribers`；
- `ingested_objects/bytes`、`fanout_objects/bytes`、`replay_objects/bytes`；
- `queued_fanout_objects`、`subscriber_queue_dropped_*`、`slow_subscribers`、
  `slow_subscriber_disconnects`；
- `ingested_datagram_*`、`fanout_datagram_objects`、
  `fanout_datagram_send_failures`、`fanout_stream_objects`；
- `track_stats` 中对应的 ingest/fanout/queue/drop/slow/transport 字段。

累计值不能直接作为当前压力。Signaling 会计算相邻成功快照的差值；首个快照只建立
基线，计数器变小则视为 Relay 重启或重置并重新建立窗口。

### 当前状态

- `active_publishers`、`active_subscribers` 是当前活跃数量；
- `replay_groups` 是当前缓存 group 列表及对象/字节数；
- `subscriber_stats` 是当前 subscriber 列表；其中 `queued_objects`、`queued_bytes`、
  `slow_strikes` 和 `closed` 是当前状态，其余为该 subscriber 生命周期累计值。

`namespace` 使用 `tenant/{tenant}/room/{room}/publisher/{publisher}`，`track` 是应用
track 名。Track Alias 是 session-local wire 值，不出现在该接口中。

## Admin overview

只有设置 `MOQCAST_ADMIN_SECRET` 才启用 `/v1/admin/overview`：

- 未启用时返回 404；
- Bearer token 缺失或不匹配时返回 401；
- room registry 不可用时返回 503；
- 成功时返回当前 catalog 与最近 Relay cache 的投影。

顶层包含 Relay 可用状态、活跃 publisher/subscriber、ingest/fanout、慢观看者、四种
transport state 计数和 `rooms`。每个 stream 包含 publisher、track、codec、观看人数、
当前队列、累计传输计数及 `normal|guarded|congested|severe`。

Admin 请求不访问 Relay。Signaling 每 2 秒轮询一次共享 stats 来源；连续 6 秒没有
成功快照时 `relay_available=false`，Relay 派生字段回退为零，但 room/track catalog
仍可返回。下次成功轮询会自动恢复。

## 采集和告警建议

- 分别告警 Signaling readiness、Relay health 和 Admin `relay_available`；
- 对累计计数先做 rate/delta，再设置 drop、slow 或 datagram failure 告警；
- 监控 active publisher/subscriber 与 catalog stream 是否长期不一致；
- 把镜像 tag、commit 和 Relay 启动时间作为外部标签，避免跨重启错误拼接 counter；
- 媒体质量结论应结合客户端 QoE，不能只依赖服务端 stats。
