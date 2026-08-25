# MoqCast 公网拥塞控制方案与状态

本文记录 MoqCast MVP 的公网低延迟拥塞控制方案、当前代码已经实现的能力、尚未实现的能力和后续迭代顺序。

最后更新：2026-08-25。

## 当前结论

当前 MVP 仍使用 WebTransport 可靠 unidirectional stream 传输媒体 object。QUIC 自身会做连接级拥塞控制，但它不知道音频、视频关键帧、视频 delta 的业务优先级，也不知道过期视频帧可以丢弃。

因此 MoqCast 当前采用应用层媒体感知策略：

- 音频优先。
- 视频关键帧优先。
- 视频 delta 可丢弃。
- 发布端防止发送队列堆积。
- Relay 侧隔离慢观看者。
- 当前优先低延迟，不追求每个视频 delta object 必达。

## 公共策略契约

媒体拥塞阈值和由阈值导出的媒体动作定义在
`moqcast-core::MediaCongestionPolicy`，而不是分别硬编码在 Web、Linux 或
未来移动端。Signaling 在 `POST /v1/session` 响应中下发
`congestion_policy`；Native SDK 使用这个协商策略创建 sender controller，
Web 客户端也优先使用它。旧版 Signaling 响应没有该字段时，客户端才使用与
`moqcast-core` 默认值相同的兼容默认值。

策略统一定义：

- write p95、pending object 和 oldest object age 对应的四态边界；
- 状态升级和恢复的滞回时间；
- 每个状态的 video delta deadline 与 pending limit；
- video profile 升降级的最小间隔和保持时间；
- 相对 nominal profile 的下调级数；
- RTT、丢包千分比和 PTO 的传输层压力边界。
- 估计发送速率用于 profile 选择时的安全裕量。

客户端仍然负责采样本平台可见的信号、执行编码器重配和渲染 UI；不得另行定义
与公共策略冲突的拥塞阈值。QUIC 拥塞窗口、pacing、丢包恢复仍由底层 QUIC
实现负责，公共策略只决定媒体对象是否仍值得发送以及何时请求降低媒体负载。

公共决策会分别计算队列压力和传输压力，取两者中更严重的状态。因此 RTT 或
丢包先恶化、但发送队列尚未堆积时，客户端也会提前进入 Guarded/Congested；
这类提前信号只改变媒体负载，不会绕过 QUIC 自身的拥塞控制器。

`moqcast-core::MediaCongestionTracker` 进一步统一状态迁移语义：状态升级使用
`promote_hold_ms`，恢复使用 `recovery_hold_ms`，并返回当前有效的媒体决策和
迁移信息。Native SDK 以 `NativeCongestionTracker` 暴露该公共类型；Web 端因运行
时语言不同，仍需把同一协商策略映射到本地状态机，但不得自行修改这些阈值。

当前已经做到了“可演示、可观察、可保护”的 MVP 级拥塞控制：发布端可以根据 WebTransport 写入压力降码率/降帧率并丢弃过期视频 delta，Native Publisher 还会读取 Quinn path 的 RTT/丢包统计并复用同一 tracker；Relay 可以隔离慢观看者并暴露聚合和明细 stats，观看端可以通过信令上报 QoE 和 Relay 队列压力摘要，Signaling 服务端会按 room/publisher/track 聚合最近样本并触发发布端保守降级。当前又往前补了：session 鉴权 token、持久 room registry 的 JSON 快照、服务端 profile 协商、Relay 直接向控制面上报压力摘要，以及 WebTransport datagram 传输能力。完整自适应传输和恢复/repair 机制仍待继续完善。

Web 发布端的本地闭环已经补齐：传输丢包按采样窗口增量计算，估计发送速率按公共安全裕量参与 profile 目标选择，恢复判断同时检查队列、RTT、丢包和 PTO，并通过 publisher telemetry 把结果反馈给控制面。

Linux Native 发布端同样复用公共 tracker。它采集 Quinn RTT、窗口丢包、实际写入 p95 和 object age；公共决策的码率比例会动态应用到 `vp8enc` 或 `x264enc`，服务端 adaptation request 会在公共恢复窗口内作为保守上限保留。

## 当前实现状态总表

| 模块 | 能力 | 状态 | 当前说明 |
|---|---|---|---|
| Web Publisher | `writer.write()` p50/p95 | 已完成 | 64 samples 滑动窗口 |
| Web Publisher | pending object / bytes | 已完成 | UI 展示当前值和历史峰值 |
| Web Publisher | object age | 已完成 | 用于判断视频 delta 是否过期 |
| Web Publisher | 拥塞状态机 | 已完成 | Normal / Guarded / Congested / Severe |
| Web Publisher | delta 丢弃 | 已完成 | 只主动丢普通视频 delta，保留音频和关键帧 |
| Web Publisher | 动态 fps/bitrate profile | 已完成 | 720p 下按状态切换 30fps/24fps/15fps 和 1.2Mbps/1.0Mbps/700kbps/400kbps |
| Web Publisher | profile 切换后关键帧 | 已完成 | 切换编码参数后强制下一帧关键帧 |
| Web Publisher | 动态分辨率 | 本阶段不做 | 继续保持 720p，先不引入 canvas/constraints 缩放 |
| Web Publisher | audio only profile | 本阶段不做 | 暂不做自动切音频模式 |
| Relay | per-subscriber live queue | 已完成 | 每个观看者独立队列，慢观看者不阻塞其他人 |
| Relay | 队列超限丢旧 delta | 已完成 | 优先删除最旧视频 delta |
| Relay | slow subscriber 自动断开 | 已完成 | 10s 内 12 次 slow strike 后断开 |
| Relay | 聚合 stats | 已完成 | 暴露 ingest/fanout/replay/drop/slow/datagram 等聚合指标 |
| Relay | per-track stats | 已完成 | 暴露每个 track 的 ingest/fanout/drop/slow/datagram 明细 |
| Relay | per-subscriber stats | 已完成 | 暴露每个 subscriber 的队列、丢弃和 slow strike 明细 |
| Subscriber | QoE 面板 | 已完成 | Web Demo 本地展示接收、解码、绘制等指标 |
| Subscriber | QoE 周期上报 | 已完成 | 观看端通过信令周期上报 receive/decode/paint/latency/error 和 Relay 队列压力摘要 |
| Subscriber | 请求关键帧 | 已完成 | 新观看者、等待关键帧、解码失败时通过信令请求发布端立即出关键帧 |
| Transport | WebTransport reliable stream | 已完成 | 音频、关键帧和回退 object 走可靠单向 stream |
| Transport | WebTransport datagram | 进行中 | Web Demo 默认 `stream-first`，可配置开启视频 delta `datagram-first` 实验；native client 当前视频 delta 走 datagram-first；Relay 和 Web Demo 已展示 datagram 入站、下发、失败计数和 fallback 统计 |
| Control | adaptation request | 已完成 | Signaling 服务端按 room/publisher/track 聚合 subscriber QoE、Relay 队列压力和 datagram 传输压力，并节流触发带 source/reason 的保守降级建议 |
| Control | Relay direct adaptation signal | 已完成 | Relay 压力通过控制面轮询聚合为标准化 adaptation request |
| Control | profile 协商 | 已完成 | 信令返回允许的 profile，发布端在建连前应用或校验 |
| Control | session auth / registry persistence | 已完成 | token 鉴权已接入；`MOQCAST_REGISTRY_PATH` 原子持久化并恢复 room/track catalog，不恢复失效 session |

## 代码落点

| 文件 | 已落地内容 |
|---|---|
| [apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts) | 发布端拥塞指标、状态机、delta 丢弃、动态视频 profile、Relay stats 明细展示、关键帧请求 |
| [crates/moqcast-client/src/lib.rs](../crates/moqcast-client/src/lib.rs) | native SDK sender controller，统一 stream-first / datagram-first 发送决策和 datagram 过大回退语义 |
| [crates/moqcast-relay/src/bin/node.rs](../crates/moqcast-relay/src/bin/node.rs) | per-subscriber live queue、队列丢弃、slow subscriber 断开、聚合和明细 stats API、datagram/stream fanout 统计 |
| [crates/moqcast-signaling/src/bin/server.rs](../crates/moqcast-signaling/src/bin/server.rs) | 房间级 WebSocket 广播，原子持久 room/track catalog，定向转发关键帧请求，按 room/publisher/track 聚合 Subscriber QoE 并定向生成 adaptation request |
| [crates/moqcast-relay/src/lib.rs](../crates/moqcast-relay/src/lib.rs) | latest group replay cache，用于新观看者从最近关键帧起播 |
| [crates/moqcast-transport/src/lib.rs](../crates/moqcast-transport/src/lib.rs) | MOQT PUBLISH/SUBSCRIBE、subgroup 与 opaque application payload 映射 |

## 已完成

### 1. 发布端 Backpressure 指标

位置：[apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts)

已实现：

- 统计 `writer.write()` 最近一次耗时。
- 统计 `writer.write()` p50 / p95 滑动窗口。
- 统计待发送 object 数。
- 统计待发送 bytes。
- 统计最高待发送 object 数。
- 统计 object age 和 max object age。
- UI 展示以上指标。

当前窗口和阈值：

| 项 | 值 |
|---|---:|
| 写入耗时滑动窗口 | 64 samples |
| Guarded write p95 | 60ms |
| Congested write p95 | 120ms |
| Severe write p95 | 250ms |
| Guarded pending object | 10 |
| Congested pending object | 20 |
| Severe pending object | 40 |

### 2. 发布端拥塞状态机

已实现状态：

| 状态 | 进入条件 |
|---|---|
| Normal | 未达到拥塞阈值 |
| Guarded | write p95 >= 60ms，或 pending >= 10，或 object age >= 300ms |
| Congested | write p95 >= 120ms，或 pending >= 20，或 object age >= 600ms |
| Severe | write p95 >= 250ms，或 pending >= 40，或 object age >= 1000ms |

UI 已展示：

- 当前拥塞状态。
- 状态持续时间。
- 丢弃对象数。
- 丢弃 delta 数。
- 丢弃原因。

### 3. 发布端 Delta 丢弃策略

已实现：

- 音频 object 不参与 delta 丢弃。
- 视频关键帧不参与 delta 丢弃。
- 视频 delta 根据拥塞状态可丢弃。
- 丢弃原因拆分为：
  - `writer_missing`
  - `pending_limit`
  - `object_age`
  - `writer_slow`

当前 delta age 丢弃阈值：

| 状态 | delta 最大 age |
|---|---:|
| Normal | 不按 age 丢弃 |
| Guarded | 500ms |
| Congested | 300ms |
| Severe | 150ms |

### 4. 动态视频 Profile

位置：[apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts)

已实现：

- 固定视频 profile。
- 根据拥塞状态自动降级/升级。
- 每次只升/降一级。
- 降级快，升级慢。
- 切换 profile 后强制下一帧关键帧。
- UI 展示当前 profile 和持续时间。

当前 profile：

| Profile | 分辨率 | FPS | 码率 | 对应状态 |
|---|---:|---:|---:|---|
| `p720_high` | 1280x720 | 30 | 1.2Mbps | Normal |
| `p720_mid` | 1280x720 | 30 | 1.0Mbps | Guarded / 默认 |
| `p720_low` | 1280x720 | 24 | 700kbps | Congested |
| `p720_floor` | 1280x720 | 15 | 400kbps | Severe |

切换规则：

| 动作 | 条件 |
|---|---|
| 降级 | 拥塞状态持续 2s，且距离上次 profile 切换 >= 5s |
| 升级 | 稳定状态持续 45s，且距离上次 profile 切换 >= 5s |

当前只动态调整 fps/bitrate，尚未做分辨率缩放。

### 5. Relay Per-Subscriber 队列隔离

位置：[crates/moqcast-relay/src/bin/node.rs](../crates/moqcast-relay/src/bin/node.rs)

已实现：

- 每个 subscriber 有独立 live fanout 队列。
- 慢 subscriber 不阻塞 ingest。
- 慢 subscriber 不阻塞其他 subscriber fanout。
- 队列超限时优先删除最旧的视频 delta object。
- 音频和视频关键帧优先保留。
- 如果队列仍超限，才丢当前非 delta object 并标记 slow。

当前队列参数：

| 参数 | 值 |
|---|---:|
| 每 subscriber 最大 live object | 64 |
| 每 subscriber 最大 live queue bytes | 1MB |
| 超限优先丢弃 | 最旧视频 delta |

### 6. 慢观看者自动断开

位置：[crates/moqcast-relay/src/bin/node.rs](../crates/moqcast-relay/src/bin/node.rs)

已实现：

- subscriber 队列持续超限时记录 slow strike。
- 10s 窗口内累计 12 次 slow strike 后自动断开该 subscriber。
- 断开前仍会尽量通过丢旧 delta 保护低延迟。

当前参数：

| 参数 | 值 |
|---|---:|
| slow strike 窗口 | 10s |
| slow strike 断开阈值 | 12 次 |

### 7. Relay Stats 暴露

位置：

- [crates/moqcast-relay/src/bin/node.rs](../crates/moqcast-relay/src/bin/node.rs)
- [apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts)

已增加字段：

| 字段 | 含义 |
|---|---|
| `queued_fanout_objects` | 成功进入 subscriber live 队列的 object 数 |
| `subscriber_queue_dropped_delta` | Relay 队列丢弃的视频 delta object 数 |
| `subscriber_queue_dropped_non_delta` | Relay 队列丢弃的非 delta object 数 |
| `slow_subscribers` | slow strike 次数 |
| `slow_subscriber_disconnects` | 因持续 slow 被断开的 subscriber 数 |

Web Demo 已在 Relay stats 面板展示这些指标。
当前还展示 datagram 上行对象/字节、datagram 下发对象、datagram 下发失败和 reliable stream 下发对象，便于观察 partial reliability 的实际收益。

### 8. Per-Track / Per-Subscriber 明细 Stats

位置：

- [crates/moqcast-relay/src/bin/node.rs](../crates/moqcast-relay/src/bin/node.rs)
- [apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts)

已实现：

- Relay stats 增加 `track_stats`。
- Relay stats 增加 `subscriber_stats`。
- 每个 track 展示 ingest objects/bytes、fanout objects/bytes、队列丢弃和 slow 次数。
- 每个 subscriber 展示订阅 track、连接时长、当前队列 object/bytes、累计入队、delta 丢弃、非 delta 丢弃、slow strike 和 slow events。
- Web Demo 在 Relay Stats 面板展示 track 和 subscriber 明细。

### 9. 请求关键帧

位置：

- [crates/moqcast-signaling/src/bin/server.rs](../crates/moqcast-signaling/src/bin/server.rs)
- [apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts)

已实现：

- 信令 WebSocket 从单连接 echo 升级为 MVP 广播。
- WebSocket 连接按 `tenant_id + room_id` 做房间隔离，并记录 `role`、`publisher_id`、`session_id`。
- Publisher WebSocket 连接后广播 `track.published`，Signaling 服务端会写入内存 track catalog，Subscriber 可以通过 `room.snapshot` 或后续事件更新 track catalog。
- Publisher 主动停止时广播 `track.unpublished`；如果 Publisher WebSocket 直接断开，Signaling 服务端会自动清理该 publisher 的所有 track 并广播 `track.unpublished` 和 `session.closed`。
- Subscriber 在加入、等待关键帧、VideoDecoder 错误、视频 object 解码异常时发送带 `publisher_id` 的 `video.keyframe.request`。
- 请求最小间隔 1.5s，避免连续错误刷屏。
- Signaling 服务端将 `video.keyframe.request` 定向给目标 Publisher，Publisher 收到后设置 `forceNextKeyframe`，下一帧强制关键帧。
- UI 展示已发送关键帧请求数和发布端收到请求数。

### 10. Subscriber QoE 上报和 Adaptation Request

位置：

- [apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts)
- [crates/moqcast-signaling/src/bin/server.rs](../crates/moqcast-signaling/src/bin/server.rs)

已实现：

- Subscriber 每 2s 通过信令发送带 `publisher_id` 的 `subscriber.qoe.report`。
- QoE 字段包含 receive bitrate、decode FPS、paint FPS、latency、decode errors、waiting for keyframe。
- QoE 字段额外包含当前 track 的 Relay delta 丢弃、slow subscriber，以及当前 subscriber 队列 objects/bytes/slow strikes 摘要。
- Signaling 服务端按 room/publisher/track 保留最近 8s QoE 样本。
- 硬故障 severe（如连续解码错误、Relay 队列 severe）会立即触发 `publisher.adaptation.request`；普通 severe 需要两条以上样本或多数确认，普通拥塞需要达到当前活跃观看者的一半且至少两条样本。
- 每条 QoE/Relay pressure 样本会生成 pressure score：healthy 为 0，congested 大致 40-69，severe 大致 70-100；`publisher.adaptation.request` 会携带 `max_score` 和 `avg_score`，用于日志分析和后续调参。
- 触发条件包含高延迟、低绘制 FPS、低解码 FPS、接收码率过低、持续等待关键帧、解码错误或 Relay 队列压力。
- 每个 room/publisher/track 的 QoE 建议最小触发间隔 6s，避免连续降级。
- Signaling 服务端将 `publisher.adaptation.request` 定向给目标 Publisher。
- Publisher 对 QoE 建议只做保守降级，每次最多降一级，避免来回抖动。
- Publisher 本地仍保留 5s 最小执行间隔，避免广播重复或多端抖动导致频繁重配编码器。
- UI 展示 QoE 上报、QoE 接收、QoE 建议和远端压力状态。

### 11. 2026-08-16 公网样本

来源：`/Users/yaorong/signaling.log`，从日志时间戳看约 37 分钟。

这次样本里，控制面闭环已经跑通：

- `publisher.telemetry.report` 持续进入，最后一条 telemetry 里发布端仍处于 `normal`，`video_profile=p720_low`，`write_p95_ms=0.4`。
- `publisher.adaptation.request` 共 81 次，全部来自 `subscriber_qoe`。
- `video.keyframe.request` 共 2 次，至少一次来自 `subscriber_join`。
- Relay 侧 `relay_track_*` / `relay_subscriber_*` 基本保持 0，说明这轮瓶颈不在 Relay fanout。

样本暴露出的主要问题是：

- 观看端 QoE 波动明显，既有 `waiting_for_keyframe`，也有 `paint_fps_low`、`media_latency_*` 和少量 `receive_bitrate_low`。
- 发布端曾出现明显发送压力，最终 telemetry 里 `max_write_ms=553.5`、`max_pending_objects=48`、`dropped_video_delta_objects=70`。
- 丢弃原因主要是 `pending_limit=59`，其次是 `writer_slow=11`，说明发送队列保护已经在起作用，但还需要更早、更稳地降载。

结论：

- 当前控制链路是通的。
- 主要瓶颈更像是发布端写入/排队压力和观看端 QoE 波动，而不是 Relay fanout 压力。
- 这类样本适合继续拿来调阈值，但还不能算稳定收敛。

## 未完成

### 1. 真实 WebTransport Datagram / Partial Reliability

进行中：

- Web Demo 默认视频 delta 走可靠 stream-first，可通过配置开启 datagram-first 实验。
- native SDK 当前默认与 Web Demo 对齐为 stream-first；Linux publisher 可通过 `[transport] video_delta_mode = "datagram_first"` 开启对照实验。
- 视频关键帧继续走可靠 stream；音频 batch 优先走 datagram，native 端由 `moqcast-client` 的 `NativeSenderController` 统一决策。
- datagram 不可用或过大时会回退到可靠 stream。
- 观看端已接入 datagram 接收循环。
- Signaling 已把 Relay datagram 下发失败率和 stream 回退比纳入 Relay pressure 判断：失败率 >= 10% 触发 Congested，>= 25% 触发 Severe；datagram 上行存在但下发 stream 占比 >= 50% 时触发 Congested。

还要继续补：

- 端到端压测 datagram 丢失时的首帧和连续播放表现。
- 继续根据公网样本校准 datagram 与 reliable stream 的压力阈值。

### 2. 分辨率动态缩放

本阶段不做：

- 当前 profile 都保持 1280x720。
- 只动态调整 fps 和 bitrate。
- 还没有 540p / 360p 缩放。

后续如需继续降低弱网码率，再评估：

- 使用中间 canvas 或采集 constraints 做缩放。
- 增加 `p540_mid`、`p360_low`。
- 严重拥塞时支持 `audio_only`。

### 3. 更完整的 Subscriber QoE 反馈闭环

进行中：

- 当前 QoE 已由 Signaling 服务端按 room/publisher/track 做 MVP 内存聚合，`publisher.adaptation.request` 已定向给目标 Publisher。
- 当前 Relay 队列压力已经可以通过控制面轮询聚合成标准化 adaptation request。
- Signaling 已接入 session 鉴权 token，并支持通过 `MOQCAST_REGISTRY_PATH` 原子持久并恢复 room registry 的 JSON 快照（仅 room/track catalog）。
- 发布端只做保守降级，QoE 恢复后的升级依赖本地 healthy recovery score：要求 normal、write p95/queue/object age 健康，且 profile 窗口内没有新增 drop、连续播放 gap 或远端 adaptation。

SDK 分层评估：

- 已收到 SDK 层：object 语义驱动的发送决策，例如音频 datagram 优先、视频关键帧可靠 stream、视频 delta stream-first/datagram-first、datagram 过大回退。
- 已收到 SDK 层：Publisher 控制事件解析。`moqcast-client` 会把 signaling JSON 解析成 typed `video.keyframe.request` 和 `publisher.adaptation.request`，native shell 不再需要重复解析控制面字符串。
- 暂不适合直接收到 SDK 层：动态编码器 profile 切换、关键帧强制、平台采集/编码器重配。这些依赖 WebCodecs 或 GStreamer 等平台能力，SDK 只暴露控制事件和 controller 决策，再由平台 shell 映射到具体 encoder。

还要继续补：

- 继续验证控制面直接信号的阈值、节流和房间隔离。
- QoE 已补 receive/decode/paint 阶段延迟，以及 AudioWorklet jitter buffer 的队列、underflow、丢帧指标；仍需补渲染掉帧明细与更完整的音视频同步观测。

### 4. 服务端允许 Profile 协商

已完成：

- 信令会在 `selected.allowed_video_profiles` 里返回服务端允许的 profile 子集。
- Web Demo 在发起媒体会话前会应用该白名单，并在本地配置越界时回退到可用的内置 profile。
- Signaling 可用环境变量限制最大宽度、最大高度、最大 FPS 和最大码率。

后续目标：

- 继续验证公网场景下的 profile 选择是否足够稳。
- 如需更细控制，再考虑增加 `max_profile` 或 `latency_target_ms`。

### 5. 更完整的拥塞控制算法

未完成：

- 当前不是 GCC、SCReAM、BBR-like 或完整带宽估计算法。
- 公共策略已接收 RTT、丢包千分比和采样窗口内 PTO；浏览器是否暴露这些 WebTransport stats 取决于运行时。
- 仍没有统一的 cwnd、pacing 和完整带宽估计接口。
- 没有 FEC/NACK/repair。

后续目标：

- 在浏览器指标限制下，用应用层 QoE 做近似控制。
- Native Publisher 已接入 Quinn path 的 RTT、发送包数和丢包数；当前 wtransport/quinn API 不提供 PTO 累计值，Native 的 PTO 信号保持为 0。
- 后续可在依赖升级后补充 PTO 和带宽估计，并继续把写入耗时/pending queue 纳入 Native 的队列信号。
- 需要 repair 时再评估 FEC/NACK。

### 6. 还能继续优化什么

可以继续，但优先级应放在语义和观测，不是马上上完整新算法：

- 把 `guarded` / `congested` / `severe` 的进入和恢复阈值固定下来，保持 enter fast / exit slow。
- 给每次状态迁移记录 dwell time、transition count 和最近一次迁移来源，避免只看当前值。
- 服务端 adaptation 已收紧为硬故障立即触发，普通 severe/congested 需要确认，减少单个坏样本带来的抖动。
- 服务端已补 pressure score，日志里可以同时看 reason、max score、avg score，后续可逐步从硬阈值过渡到评分触发。
- 发布端已补 healthy recovery score，升级必须满足连续健康窗口，避免刚恢复就升档再掉回去。
- 把 `stream-first` / `datagram-first` 持续做成对照实验，统一看首帧、连续播放 gap、fallback 比例和恢复时间。
- 继续以 `signaling.log` 为主分析源，必要时补 `relay.log`；分析脚本要直接输出可贴进压测记录的结论。
- 只有在公网样本证明 datagram 明显优于 stream 后，再考虑 FEC / NACK / repair 这类更重的恢复机制。

现在这条线还能继续优化，而且最值得做的不是马上换算法，而是继续收紧控制语义、增加恢复观测和跑对照实验。只要这些指标能从 `signaling.log` 里稳定读出来，后面的调参就会快很多。

## 建议下一步

优先顺序：

1. **收紧控制面语义**
   把 `severe`、`congested`、`guarded` 的触发条件和冷却时间定死，减少单个坏样本带来的抖动。

2. **把 datagram 实验跑成可比对样本**
   继续做 `stream-first` / `datagram-first` 对照，重点看首帧、连续播放、fallback 比例、候选态停留时间和 QoE 恢复速度。

3. **把日志闭环标准化**
   统一 `signaling.log` / `relay.log` 的落盘方式，继续让 `scripts/analyze_cc_logs.py` 输出可直接贴到压测记录里的结果。

4. **再决定要不要上 repair**
   只有在公网样本里确认 datagram 带来明确收益后，再评估 FEC / NACK / repair，不提前加复杂恢复机制。

## MVP 边界

当前拥塞控制适合 MVP 和公网 Demo 验证：

- 单节点内每 namespace 单发布者、多观看者；多个 tenant / room / publisher namespace 可并发，尚未实现跨节点 Relay mesh。
- 低延迟优先，允许牺牲部分视频 delta。
- 弱网时目标是防止延迟无限堆积，而不是保证画面完整性。
- 依赖浏览器可观察指标；当前使用可见的 RTT/loss/PTO，暂不直接读取 QUIC cwnd、pacing 或实现完整带宽估计。

如果要进入更接近生产的公网环境，至少需要补齐：

- Relay/控制面直接输出 adaptation signal 的公网阈值和失败路径验证。
- 视频 delta datagram / partial reliability 通道的公网弱网验证。
- 详见 [公网压测记录模板](public-test-record.md)。

## 验证状态

最近一次本地验证：

- `cargo fmt --check`：通过。
- `cargo check`：通过。
- `npm run build`：通过。
