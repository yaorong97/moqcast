# MoqCast 公网拥塞控制方案与状态

本文记录 MoqCast MVP 的公网低延迟拥塞控制方案、当前代码已经实现的能力、尚未实现的能力和后续迭代顺序。

最后更新：2026-09-18。

## 当前结论

当前 MVP 使用 WebTransport reliable stream 与 datagram 的混合传输；视频 delta 默认仍是 stream-first，可切换到 datagram-first 做对照。QUIC 自身会做连接级拥塞控制，但它不知道音频、视频关键帧、视频 delta 的业务优先级，也不知道过期视频帧可以丢弃。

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
Web 客户端也使用它。该字段属于当前版本的必填协议，Web SDK 会在 JSON 边界校验；
`DEFAULT_CONGESTION_POLICY` 只作为具名默认值和测试输入，不用于接受缺字段响应。

策略统一定义：

- write p95、pending object 和 oldest object age 对应的四态边界；
- 状态升级和恢复的滞回时间；
- 每个状态的 video delta deadline 与 pending limit；
- video profile 升降级的最小间隔和保持时间；
- 相对 nominal profile 的下调级数；
- RTT、min-RTT 排队延迟、丢包千分比和 PTO 的传输层压力边界。
- 拥塞状态下的视频 FPS 和 bitrate 缩放比例。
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

当前已经做到了“可演示、可观察、可保护”的 MVP 级拥塞控制：发布端可以根据 WebTransport 写入压力降码率/降帧率并丢弃过期视频 delta，Native Publisher 还会读取 Quinn path 的 RTT/丢包统计并复用同一 tracker；Relay 可以隔离慢观看者并暴露聚合和明细 stats，观看端可以通过信令上报 QoE。Signaling 会统一轮询和缓存 Relay stats，把累计计数转换为窗口差值，再与 subscriber 当前队列压力一起输入 room/publisher/track 级 QoE 控制器。完整自适应传输和恢复/repair 机制仍待继续完善。

Web 发布端的本地闭环已经补齐：传输丢包按采样窗口增量计算，估计发送速率按公共安全裕量参与 profile 目标选择，恢复判断同时检查队列、RTT、丢包和 PTO，并通过 publisher telemetry 把结果反馈给控制面。

Web 和 Native SDK 共用同一套实验性媒体速率估算语义。核心状态机位于
`moqcast-core::MediaRateController`；Web 的 TypeScript 实现保留浏览器统计适配，
Linux/Android 等 Native shell 通过 `moqcast-client` 直接消费估算结果。它从可用的
WebTransport 或 QUIC 累计统计中计算
ACK goodput、实际发送速率、窗口丢包和 `smoothedRtt - minRtt` 排队延迟；只有
`atSendCapacity=true` 时才把 `estimatedSendRate` 当作容量上限。默认模式是
`shadow`，只记录建议码率、信号来源、置信度和原因；选择 `enforced` 后才会把建议
码率映射到现有视频 profile 或 Native encoder。容量估计的调参仍是 SDK 本地配置；
压力阈值以及 FPS/bitrate 动作已经进入公共 `congestion_policy`，由 Web 和 Native
共同消费，避免同一 session 使用两套判定标准。

浏览器不一定暴露实验性的 `WebTransport.getStats()`。Web UI 和 E2E 报告会明确记录
`available` 或 `unavailable`；不可用时不会伪造 RTT、丢包或链路容量，控制器仅以
`current_bitrate/low` 置信度结合真实的写入耗时、pending object 和 object age 做
保守回退。如果配置了浏览器可访问的 Relay stats，Web 发布端还会按 publisher
namespace 比较本地已发送 bytes 与 Relay 已 ingest bytes：只有发送量与接收量持续
出现显著缺口时，才把 Relay ingress goodput 作为中等置信度容量反馈。原生 QUIC
stats 可用时仍优先使用其高置信度数据。容量反馈 10 秒未再次确认后会过期，随后按
慢速探测恢复，避免弱网解除后永久停留在旧容量上限。探测目标会保持到编码 profile
实际追上；Subscriber QoE、播放 gap 或新增丢弃仍可否决升级。

Linux Native 发布端同样复用公共 tracker 和 rate controller。它采集 Quinn RTT、min-RTT 排队延迟、窗口丢包、cwnd、congestion events、实际写入 p95、pending objects/bytes 和 object age；Quinn 当前没有暴露 ACK goodput、pacing 或 PTO，SDK 会明确标记为 unavailable。公共决策的码率比例会动态应用到 `vp8enc` 或 `x264enc`，FPS 比例通过 `videorate` 应用，`enforced` 还会取 SDK 建议码率与公共/远端保守上限中的较小值。profile 热重协商暂不宣称支持。

Rate controller 使用固定约 1 秒的采样 cadence。Native 仍可按每个 object 执行拥塞
状态和过期 delta 保护，但不会按每个 object 推进容量估计、EWMA 或健康探测；Web 的
transport/Relay stats 回调也会先经过同样的 1 秒节流。这样
`healthy_samples_before_increase` 和容量有效期在两个平台上具有相同的时间含义。

跨语言行为 fixture 位于 `tests/fixtures/media-rate-controller.json`，Rust core
测试和 Web media 测试共同读取它，覆盖 application-limited goodput、压力下的 ACK
goodput 以及可信容量下降场景。

## 实现范围

当前实现覆盖 Publisher 队列保护和动态 profile、Relay 慢观看隔离、Subscriber QoE、
Relay pressure、关键帧请求以及 stream/datagram 混合发送。动态分辨率、audio-only、
完整带宽估计和 FEC/NACK/repair 不属于当前实现。下面按机制说明已落地行为，不再在
本文重复维护项目级完成状态；交付状态以 [Roadmap](roadmap.md) 为准。

## 代码落点

| 文件 | 已落地内容 |
|---|---|
| [apps/web-demo/src/publisher-send-controller.ts](../apps/web-demo/src/publisher-send-controller.ts) | 发布队列、写入指标、delta 丢弃和动态视频 profile |
| [crates/moqcast-core/src/lib.rs](../crates/moqcast-core/src/lib.rs) | 跨平台 `MediaRateController`、容量估算、快速下降和慢速恢复 |
| [packages/web-sdk/src/quic-media-rate-controller.ts](../packages/web-sdk/src/quic-media-rate-controller.ts) | WebTransport/Relay ingress 统计适配和同一速率控制语义 |
| [apps/web-demo/src/qoe-telemetry.ts](../apps/web-demo/src/qoe-telemetry.ts) | Subscriber QoE、Publisher telemetry 和远端 adaptation |
| [crates/moqcast-client/src/lib.rs](../crates/moqcast-client/src/lib.rs) | native SDK sender controller，统一 stream-first / datagram-first 发送决策和 datagram 过大回退语义 |
| [subscriber_queue.rs](../crates/moqcast-relay/src/bin/node/subscriber_queue.rs) | per-subscriber live queue、delta 淘汰和 slow subscriber 断开 |
| [stats.rs](../crates/moqcast-relay/src/bin/node/stats.rs) | 内部累计状态到聚合/track/subscriber stats DTO 的集中投影 |
| [qoe_controller.rs](../crates/moqcast-signaling/src/bin/server/qoe_controller.rs) | room/publisher/track QoE 窗口、评分、确认和节流 |
| [relay_stats_client.rs](../crates/moqcast-signaling/src/bin/server/relay_stats_client.rs) | Relay 轮询、共享缓存、过期判定和累计计数差值窗口 |
| [relay_pressure.rs](../crates/moqcast-signaling/src/bin/server/relay_pressure.rs) | Relay 快照到 QoE pressure/adaptation request |
| [crates/moqcast-relay/src/lib.rs](../crates/moqcast-relay/src/lib.rs) | latest group replay cache，用于新观看者从最近关键帧起播 |
| [crates/moqcast-transport/src/lib.rs](../crates/moqcast-transport/src/lib.rs) | MOQT PUBLISH/SUBSCRIBE、subgroup 与 opaque application payload 映射 |

## 当前机制

### 1. 发布端 Backpressure 指标

位置：[publisher-send-controller.ts](../apps/web-demo/src/publisher-send-controller.ts)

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
| Guarded pending object | 4 |
| Congested pending object | 6 |
| Severe pending object | 8 |

### 2. 发布端拥塞状态机

已实现状态：

| 状态 | 进入条件 |
|---|---|
| Normal | 未达到拥塞阈值 |
| Guarded | write p95 >= 60ms，或 pending >= 4，或 object age >= 300ms |
| Congested | write p95 >= 120ms，或 pending >= 6，或 object age >= 600ms |
| Severe | write p95 >= 250ms，或 pending >= 8，或 object age >= 1000ms |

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
| Normal | 250ms |
| Guarded | 180ms |
| Congested | 120ms |
| Severe | 80ms |

### 4. 动态视频 Profile

位置：[publisher-send-controller.ts](../apps/web-demo/src/publisher-send-controller.ts)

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
| 降级 | 拥塞状态持续 >= 500ms，且距离上次 profile 切换 >= 1s |
| 升级 | 拥塞状态持续 >= 45s、healthy recovery score >= 45，且距离上次 profile 切换 >= 1s |

当前只动态调整 fps/bitrate，尚未做分辨率缩放。

### 5. Relay Per-Subscriber 队列隔离

位置：[subscriber_queue.rs](../crates/moqcast-relay/src/bin/node/subscriber_queue.rs)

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
| 每 subscriber 最大 live object | 16 |
| 每 subscriber 最大 live queue bytes | 1MB |
| 每 subscriber 最大视频 delta | 6 |
| 视频 delta 最大排队时间 | 250ms |
| 超限优先丢弃 | 最旧视频 delta |

### 6. 慢观看者自动断开

位置：[subscriber_queue.rs](../crates/moqcast-relay/src/bin/node/subscriber_queue.rs)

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

- [stats.rs](../crates/moqcast-relay/src/bin/node/stats.rs)
- [ui-renderer.ts](../apps/web-demo/src/ui-renderer.ts)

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

- [stats.rs](../crates/moqcast-relay/src/bin/node/stats.rs)
- [ui-renderer.ts](../apps/web-demo/src/ui-renderer.ts)

已实现：

- Relay stats 增加 `track_stats`。
- Relay stats 增加 `subscriber_stats`。
- 每个 track 展示 ingest objects/bytes、fanout objects/bytes、队列丢弃和 slow 次数。
- 每个 subscriber 展示订阅 track、连接时长、当前队列 object/bytes、累计入队、delta 丢弃、非 delta 丢弃、slow strike 和 slow events。
- Web Demo 在 Relay Stats 面板展示 track 和 subscriber 明细。

### 9. 请求关键帧

位置：

- [ws_connection.rs](../crates/moqcast-signaling/src/bin/server/ws_connection.rs)
- [event_dispatch.rs](../crates/moqcast-signaling/src/bin/server/event_dispatch.rs)
- [session-signaling-controller.ts](../apps/web-demo/src/session-signaling-controller.ts)
- [media-codecs.ts](../apps/web-demo/src/media-codecs.ts)

已实现：

- 信令 WebSocket 从单连接 echo 升级为 MVP 广播。
- WebSocket 连接按 `tenant_id + room_id` 做房间隔离，并记录 `role`、`publisher_id`、`session_id`。
- Publisher WebSocket 连接后广播 `track.published`，Signaling 服务端会写入内存 track catalog，Subscriber 可以通过 `room.snapshot` 或后续事件更新 track catalog。
- Publisher 主动停止时广播 `track.unpublished`；如果 Publisher WebSocket 直接断开，Signaling 服务端会自动清理该 publisher 的所有 track 并广播 `track.unpublished` 和 `session.closed`。
- Subscriber 在加入、等待关键帧、VideoDecoder 错误、视频 object 解码异常时发送带 `publisher_id` 的 `video.keyframe.request`。
- Subscriber 请求最小间隔 800ms，Publisher 对收到的请求使用 1s hold，避免连续错误刷屏和过密关键帧。
- Signaling 服务端将 `video.keyframe.request` 定向给目标 Publisher，Publisher 收到后设置 `forceNextKeyframe`，下一帧强制关键帧。
- UI 展示已发送关键帧请求数和发布端收到请求数。

### 10. Subscriber QoE 上报和 Adaptation Request

位置：

- [qoe-telemetry.ts](../apps/web-demo/src/qoe-telemetry.ts)
- [session-signaling-controller.ts](../apps/web-demo/src/session-signaling-controller.ts)
- [qoe_controller.rs](../crates/moqcast-signaling/src/bin/server/qoe_controller.rs)
- [relay_stats_client.rs](../crates/moqcast-signaling/src/bin/server/relay_stats_client.rs)
- [relay_pressure.rs](../crates/moqcast-signaling/src/bin/server/relay_pressure.rs)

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

历史公网样本不再嵌入方案文档。2026-08-16 的留存结论见
[测试结果](testing/results/2026-08-16-public.md)。

## 待验证与扩展边界

### 1. WebTransport Datagram 公网验证

- Web Demo 默认视频 delta 走可靠 stream-first，可通过配置开启 datagram-first 实验。
- native SDK 当前默认与 Web Demo 对齐为 stream-first；Linux publisher 可通过 `[transport] video_delta_mode = "datagram_first"` 开启对照实验。
- 视频关键帧继续走可靠 stream；单个 MCA1 音频 packet 优先走 datagram，native 端由 `moqcast-client` 的 `NativeSenderController` 统一决策。内部历史类型名仍为 `encoded_audio_batch`。
- datagram 不可用或过大时会回退到可靠 stream。
- 观看端已接入 datagram 接收循环。
- Signaling 已把 Relay datagram 下发失败率和 stream 回退比纳入 Relay pressure 判断：失败率 >= 10% 触发 Congested，>= 25% 触发 Severe；datagram 上行存在但下发 stream 占比 >= 50% 时触发 Congested。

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

### 3. Subscriber QoE 反馈闭环验证

- 当前 QoE 已由 Signaling 服务端按 room/publisher/track 做 MVP 内存聚合，`publisher.adaptation.request` 已定向给目标 Publisher。
- 当前 Relay 队列压力已经可以通过控制面轮询聚合成标准化 adaptation request。
- 管理 API 和压力控制共享同一份 Relay 快照与差值窗口；管理请求不再直接访问 Relay，快照超过 6s 未更新时标记不可用。
- 发布端只做保守降级，QoE 恢复后的升级依赖本地 healthy recovery score：要求 normal、write p95/queue/object age 健康，且 profile 窗口内没有新增 drop、连续播放 gap 或远端 adaptation。
- 继续用公网样本验证 Relay pressure 的阈值、连续窗口确认、节流和房间隔离。
- QoE 已补 receive/decode/paint 阶段延迟，以及 AudioWorklet jitter buffer 的队列、underflow、丢帧指标；仍需补渲染掉帧明细与更完整的音视频同步观测。

### 4. 更完整的拥塞控制算法

- 当前不是 GCC、SCReAM、BBR-like 或完整带宽估计算法。
- Web 实验策略不会替换 QUIC 拥塞控制器，只调整媒体 profile 和现有丢帧动作。
- 公共策略已接收 RTT、丢包千分比和采样窗口内 PTO；浏览器是否暴露这些 WebTransport stats 取决于运行时。
- Web SDK 可选读取 `bytesAcknowledged`、`bytesSentOverhead`、`rttVariation`、`estimatedSendRate` 和 datagram 统计；字段不可用时保持缺失，不用发送速率伪装链路容量。
- 仍没有统一的 cwnd、pacing 和完整带宽估计接口。
- 没有 FEC/NACK/repair。

- 在浏览器指标限制下，用应用层 QoE 做近似控制。
- Native Publisher 已接入 Quinn path 的 RTT、发送包数和丢包数；当前 wtransport/quinn API 不提供 PTO 累计值，Native 的 PTO 信号保持为 0。
- 后续可在依赖升级后补充 PTO 和带宽估计，并继续把写入耗时/pending queue 纳入 Native 的队列信号。
- 需要 repair 时再评估 FEC/NACK。

## 后续验证

- 先用 `shadow` 保存基线，再在相同 netem 阶段切到 `enforced`；
- 分别验证应用受限、容量骤降、恢复、计数器重置和统计字段缺失；
- 用公网样本校准累计计数差值、连续坏窗口和 6s adaptation 冷却；
- 固定网络模型，对比 stream-first/datagram-first 的首帧、gap、fallback 和恢复时间；
- 让日志分析结果可以直接进入标准测试记录；
- 只有 datagram 收益得到重复验证后，再决定是否引入 FEC/NACK/repair。

## MVP 边界

当前拥塞控制适合 MVP 和公网 Demo 验证：

- 单节点内每 namespace 单发布者、多观看者；多个 tenant / room / publisher namespace 可并发，尚未实现跨节点 Relay mesh。
- 低延迟优先，允许牺牲部分视频 delta。
- 弱网时目标是防止延迟无限堆积，而不是保证画面完整性。
- 依赖浏览器可观察指标；Web 发布端可以使用 RTT/loss/PTO、ACK goodput 和有置信条件的估算发送速率，暂不直接读取 QUIC cwnd 或 pacing。

如果要进入更接近生产的公网环境，至少需要补齐：

- Relay stats 到 adaptation request 的公网阈值、断连、过期和恢复路径验证。
- 视频 delta datagram / partial reliability 通道的公网弱网验证。
- 详见 [公网压测记录模板](public-test-record.md)。

## 验证状态

2026-09-17 后端重构后的验证：

- `cargo test --workspace`：通过，共 129 个测试。
- `cargo clippy -p moqcast-core -p moqcast-signaling -p moqcast-relay --all-targets -- -D warnings`：通过。
- HTTP session 和真实 TCP WebSocket 生命周期已纳入自动化；公网弱网和真实浏览器媒体链路仍需单独验收。
