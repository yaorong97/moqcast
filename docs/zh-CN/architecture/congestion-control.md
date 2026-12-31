# MoqCast 拥塞控制机制

最后更新：2026-11-03。

本文说明单节点媒体链路如何在弱网下保护延迟。项目进度见 [Roadmap](../planning/roadmap.md)，
默认阈值以 [版本化拥塞策略](../../../schemas/protocol/v1/congestion-policy.default.json) 为准；
测试步骤与历史结果分别见 [延迟自动化](../testing/latency-automation.md)和
[公网测试记录](../testing/results/2026-08-16-public.md)。

## 策略来源与职责

Signaling 在创建 session 时下发必填的 `congestion_policy`。Rust Native SDK 与 Web
客户端根据同一策略判断 `normal`、`guarded`、`congested`、`severe` 四态，并使用滞回
时间避免频繁切换。策略定义写入耗时、待发送 object、object age、RTT、丢包和 PTO
的边界，以及各状态的视频帧期限、待发送上限、帧率和码率动作。Web SDK 会校验该字段；
生成的默认值只供开发与测试，不用于接受缺少策略的服务端响应。

| 对象 | 弱网动作 |
|---|---|
| 音频 | 独立发送 lane；Web 发布连接与视频分离，旧音频按播放期限淘汰 |
| 视频关键帧 | 使用可靠 stream；恢复依赖链时请求新关键帧 |
| 视频 delta | 超过期限或队列上限时丢弃，保护实时性 |

QUIC 继续负责连接级拥塞窗口、pacing 和丢包恢复。MoqCast 的应用层策略决定媒体对象
是否仍值得发送，以及何时降低编码负载。

## 发布端闭环

发布端从最近的 `writer.write()` 耗时、p95、pending objects/bytes 和 object age 计算
队列压力；传输统计可用时，再考虑 RTT、排队延迟、丢包和 PTO。队列与传输压力取更
严重的一侧。Web 对音视频分别计算最近两秒的写入 P95，并纳入未完成视频写入的等待
时长，避免快速音频写入掩盖慢视频。升级拥塞状态需要持续确认，恢复更慢。Web 与 CLI
均可直接降到目标档，恢复时逐档试升。Web 降档后要求新关键帧。档位配置包含分辨率、
帧率和码率。Web 最低应急档为 180p15 / 100kbps，另有 180p12 / 180kbps。

Web 发布端视频最多同时发送两个 object，关键帧等待前序视频写入结束，再恢复发送依赖帧。
恢复请求会合并，普通关键帧重试间隔至少 500ms；编码器重配后的首帧立即生成关键帧。
旧发送操作的异步失败不能重置新一代发送状态。

Web 音频使用同一信令 session 下的独立发布连接，避免与视频可靠写入共用拥塞窗口和
Datagram writer。两条连接仍共享上行带宽，这不构成网络层 QoS 保证。SDK 的
`openIndependentPublisher()` 与独立订阅一样由 session 统一跟踪和清理；两个音视频
PUBLISH 都被 Relay 接受后才对外宣布发布就绪。

Web Demo 设置 `datagramMaxAgeMs=120`，在浏览器支持时限制其内部未发送 Datagram
的年龄，并将缓冲上限设为 2；SDK 默认不替其他调用方设置此选项。浏览器版本之间
使用属性检测适配。行为依据 [WebTransport 标准](https://www.w3.org/TR/webtransport/)
的 `outgoingMaxAge`；应用 write 完成不能当作对端已经接收。

Web Demo 的 `publisher-send-controller.ts` 执行有界发送、过期 delta 丢弃、profile
切换和可靠 writer 恢复。Native SDK 的发送策略同样优先保留音频与关键帧，在 datagram
不可用或过大时回退可靠 stream。视频 delta 默认 stream-first，可配置 datagram-first
做对照；音频优先 datagram，关键帧使用可靠 stream。实际编码器重配由各平台外壳执行。

CLI 发布端现在按同一套视频预算执行：最低 100kbps、预留 96kbps 给 Opus 和传输开销，
并把目标预算映射到 720p24/700kbps、720p15/400kbps、360p15/350kbps、180p15/300kbps、
180p12/180kbps、180p15/100kbps 等离散档位。CLI 示例配置默认使用 `enforced`；公共
Native SDK 的默认模式仍是 `shadow`，便于其他外壳逐步接入。

Web 与 Native 还使用相同行为语义的实验性媒体速率估算：从可用的 ACK goodput、发送
速率、丢包和 `smoothedRtt - minRtt` 推断容量；只有处于发送容量上限时才把估算值当
上限。压力感知和服务端通知持续运行，由发布端配置决定是否执行自动调整：CLI 使用
`rate_control.mode`，Web 使用 `rateControlMode`。`shadow` 只记录建议和置信度；`off`
关闭速率估算，但仍接收压力信号；这两种模式均保持编码器参数，只有 `enforced`
会根据本地拥塞或远端建议自动调整码率、帧率和分辨率。Web Demo 新配置
默认 `enforced`，已保存的有效模式保持不变；CLI 默认 `enforced`，公共 Native SDK 默认仍为 `shadow`。浏览器
未提供 `WebTransport.getStats()` 时保持字段缺失，不能把实际发送速率伪装成链路容量；
Web 可在有条件时用 Relay ingress 差值作中等置信度反馈，Native 优先使用 Quinn 可见
统计。估算样本按约一秒 cadence 更新；跨语言行为由
[`media-rate-controller.json`](../../../tests/fixtures/media-rate-controller.json) 固定。

Web Demo 与 CLI 将视频最低预算设置为 100kbps，并预留 96kbps 给现有 64kbps Opus 和
媒体封装开销；公共 Web/Native 估算器的默认常量不变。这个预算只是应用目标，实际
编码大小、关键帧峰值和 QUIC 开销仍需用弱网实测验收。

Web Demo 和 CLI 恢复时，每连续获得 3 次间隔约一秒的健康采样，就尝试将预算提高到
原来的 1.5 倍，仍受有效容量限制。Web 的容量估算有效期为 2.5 秒，CLI 沿用 10 秒。
公共估算器默认的 10 次采样和 8% 增幅保持不变。

**发布端视频档位**

两端在 `enforced` 模式下按以下规则选择档位，使用
[`video-adaptation.json`](../../../tests/fixtures/video-adaptation.json) 回放相同的决策序列。

- 以会话初始码率为最高档，向下排列更低的标准档位。Web 额外过滤服务端不允许的档位。
  对已确认的本地状态和有效的远端建议取较严重者，从初始档计算降档步数，再用视频预算
  限制目标。可直接跨档下降，预算低于最低档时使用最低档。
- 视频单次写入达到严重阈值（默认 250 ms），或在默认 500 ms 窗口内两次写入达到
  预警阈值（60 ms），立即降到最低可用档。Web 还监测未完成的视频写入，等待达到
  250 ms，或达到 120 ms 且至少有 4 个在途或排队对象时即可触发。音频写入不计入慢视频写入次数。
- 仅接受需要进一步降档的本视频轨建议，默认保持 15 秒。已满足的建议不续期，
  更强的建议可立即生效。远端状态独立保存，不改写本地采样和候选状态。
  远端单独触发降档时也开启预算探测，避免估算器长期停留在受限码率。
- 链路、发送队列和速率估算连续健康时开始计时，可与本地状态恢复和远端保持时间重叠。
  合并状态正常且预算足够时，前两次升档各需连续健康 5 秒，随后每 2 秒最多升一档。
  新压力、丢弃或降档会清空连续升档次数。最近一次试升后 5 秒内出现新压力或丢弃就回退，
  若预算要求更低则继续降档。
- 因写阻塞紧急降档后，若试升观察期内收到本视频轨因缺帧、画面停滞或媒体过期发出的
  关键帧请求，回到试升前的档位，默认 15 秒内不再尝试更高档。新观众加入和解码器
  报错引发的关键帧请求不触发此限制。
- Web 使用 WebTransport、Relay 和浏览器发送队列采样，交由 WebCodecs 重配。
  CLI 使用 Quinn 和本地发送队列采样，按 GStreamer 编码器能力执行码率、帧率和分辨率变化。

Web Demo 可靠发送在写入完成并发起 FIN 后放行下一帧；SDK 默认仍等待可靠完成。
选择 `reliableCompletion=written` 时，最多有 8 个未结束的可靠生命周期；排队计入
写超时，取消或重置释放名额，后台失败通过 `onReliableError` 通知调用者。
Web 接收端对可靠流乱序等待最多 250ms，对 Datagram 仍为 40ms；连续对象立即解码，
等待队列仍受 8 个对象和 2MiB 限制，缺失参考帧超时后仅接受新关键帧恢复。

## Relay 队列与回放

Relay 在 `moqt/storage.rs` 中按 `(namespace, track)` 保存有界对象缓存，
每个订阅者拥有独立的有界事件队列。媒体对象通过 `Arc` 共享，ingest 使用非阻塞
`try_send` 分发；订阅者超过队列字节预算或无法接收时，Relay 移除该 listener，
由订阅任务完成退出，不阻塞其他订阅者。

同一对象缓存支持 fill 和独立 FETCH，按 Location 和请求过滤条件选择对象。
Relay `/stats` 提供全局、逐 track 和逐
Subscriber 的 ingest、fanout、队列、丢弃、慢观看者及 datagram/stream 计数。累计
计数必须先求相邻快照差值，不能直接当作当前压力。队列与统计字段的细节见
[Relay 架构](relay.md)和[观测接口](../deployment/server.md#观测接口)。

## 关键帧与服务端反馈

Subscriber 在加入、等待关键帧或解码失败时，经 Signaling 向目标 Publisher 请求
关键帧；Signaling 根据已认证 session 定向转发，并限制重复请求。Subscriber 周期
上报 QoE，Publisher 上报发送 telemetry。Signaling 以 room/publisher/track 为单位
聚合样本，确认持续异常后发送 `publisher.adaptation.request`；严重解码或队列故障可
更快触发。Publisher 合并远端建议与本地压力，建议到期后按健康时间和预算逐档恢复。

`RelayStatsService` 是 Relay `/stats` 的唯一轮询方。它每 2 秒更新共享的原始快照。
`RelayPressureWindow` 消费这些快照，把累计计数转换成窗口差值。首个快照只建立基线，
计数器重置时重新建立窗口。压力控制器和 Admin API 读取同一压力窗口。连续 6 秒没有
成功快照时，Admin 将 Relay 标记为不可用，压力控制不能把旧数据继续当作新样本。控制链路和授权边界见
[Signaling 架构](signaling.md)与[信令协议](../protocol/signaling.md)。

## 验证与边界

公网弱网验证应固定 commit、网络模型和发布源，对比 stream-first 与 datagram-first
的首帧、连续播放 gap、队列积压、delta 丢弃、datagram 失败、stream 回退、profile
迁移和恢复时间。先记录 `shadow` 基线，再用相同条件验证 `enforced`；保留原始输出，
按[公网压测模板](../testing/public-test-record.md)填写结果。

当前方案适用于单节点低延迟 Demo。低码率下清晰度和恢复后的升档速度仍需分别验收。
单慢观看端下行的独立选档、跨节点恢复以及 FEC/NACK/repair 没有形成已验证的通用链路；
是否引入这些机制应由重复的公网样本决定。

## 主要实现位置

| 组件 | 入口 |
|---|---|
| 公共策略与 Native 速率控制 | [`moqcast-core`](../../../crates/moqcast-core/src/lib.rs) |
| Web 速率统计适配 | [`quic-media-rate-controller.ts`](../../../packages/web-sdk/src/quic-media-rate-controller.ts) |
| Web 发送与档位执行 | [`publisher-send-controller.ts`](../../../apps/web-demo/src/media/publisher-send-controller.ts) |
| Web QoE 与远端建议 | [`qoe-telemetry.ts`](../../../apps/web-demo/src/observability/qoe-telemetry.ts) |
| Relay 队列 | [`moqt/storage.rs`](../../../services/relay/src/moqt/storage.rs) |
| Relay 统计投影 | [`stats.rs`](../../../services/relay/src/stats.rs) |
| Signaling QoE 聚合 | [`qoe_controller.rs`](../../../services/signaling/src/adaptation/qoe_controller.rs) |
| Relay 统计轮询 | [`relay/stats.rs`](../../../services/signaling/src/relay/stats.rs) |

## Native 发送 SDK 表面与 Web 对位

下表把本次为对齐 Web 行为新增或重写的 Native 发送 SDK 入口列出，并指明其
Web 端对位函数。`Publisher` / `NativePublisherSession` 的内部状态字段
不在表中，但 `AwaitingKeyframe` 这种**与状态机耦合的小结构**会单独说明。

| Native 入口 | 位置 | Web 对位 | 备注 |
|---|---|---|---|
| `NativeSenderController::video_delta_drop_reason` | [`sender.rs`](../../../crates/moqcast-client/src/sender.rs) | `senderControllerDecision` (`apps/web-demo/src/media/publisher-congestion-policy.ts`) | 共享 `object_age` / `pending_limit` 判定；`MAX_PENDING_MEDIA_BYTES = 2 MiB` 与 Web `pending.bytes` 上限一致 |
| `NativePublishOutcome::DroppedVideoDelta { reason, congestion, age_ms }` | [`sender.rs`](../../../crates/moqcast-client/src/sender.rs) | `PublisherSendController.recordDrop(priority, reason)` | 三个 reason（`ObjectAge` / `PendingLimit` / `Dependency`）覆盖 Web 的 `drop_reason_*` 全部路径 |
| `NativePublishOutcome::requires_keyframe()` | 同上 | 隐式：Web 走 `requireFreshVideoKeyframe` | 给 shell 一个单一入口判断"是否要 force-key-unit" |
| `Publisher::shed_pending_video_after_drop` | [`transport/publisher.rs`](../../../crates/moqcast-client/src/transport/publisher.rs) | `resetReliableTrackWriter` (`publisher-send-controller.ts`) | 取消该 track 的 in-flight subgroup，并 arm dependency gate |
| `Publisher::request_local_keyframe` | 同上 | `requireFreshVideoKeyframe` | shell 显式调；不影响状态机 |
| `Publisher::promote_severe_after_writer_stall` | 同上 | `promoteCongestionImmediately` (`adaptation.ts`) | SDK 内部用：写 p95 跨过 `severe_write_p95_ms` 时调用；不动 telemetry counter 的 `drop_reason_severe_congestion` |
| `NativePublisherSession::request_local_keyframe` | [`session/publisher.rs`](../../../crates/moqcast-client/src/session/publisher.rs) | `PublisherSendController.requireFreshVideoKeyframe` | shell 暴露给调用方，per-track |
| `NativePublisherSession::promote_severe_after_writer_stall` | 同上 | — | 保留给 SDK 内部使用，shell 不应主动调 |
| `AwaitingKeyframe` | 同上 | `state.adaptation.video.dropDeltasUntilKeyframe` | per-track `HashSet<TrackName>`，shed 时 arm、keyframe 写入时 clear |
| `MediaCongestionTracker::promote_immediately` | [`congestion.rs`](../../../crates/moqcast-core/src/congestion.rs) | `PublisherAdaptationController.promoteCongestionImmediately` | 单次样本突破 severe p95 时使用；仍受 `recovery_hold_ms` 约束以避免反复降级 |
| `drop_reason_dependency` / `drop_reason_severe_congestion` | [`signaling/messages.rs`](../../../crates/moqcast-client/src/signaling/messages.rs) | Web telemetry 同名字段 | Linux shell 在 metrics 层按 `congestion.state == Severe` 拆分两种 reason |

### 同一对象被多次丢弃时的事务语义

一次 `send_with_outcome` 只会返回一种 drop reason；优先级为：
`dependency` (gate 仍 armed) → `object_age` → `pending_limit` → `severe`。
含义是：

1. **dependency** 永远优先：只要 track 在 `AwaitingKeyframe` 中，所有 video
   delta 直接走 `Dependency` reason，不再评估 age / pending。这是与 Web
   `shouldDropBeforeSend` 顺序一致的处理。
2. **object_age** 优先于 **pending_limit**：age 是受政策强约束的硬截止
   (`video_delta_max_age_ms`)，pending 是受运行期波动影响的软上限。
3. **severe** 是最后一道 guard：发生在 age / pending 都没命中但状态机被
   升到 severe 的场景，shed 动作同时 arm dependency gate，下一帧 delta
   走 `dependency`。

修改或新增 Native drop 路径时，请同步：

- `NativeDropReason` 枚举和它的 `as_str()`；
- `crates/moqcast-client/src/publisher_metrics.rs` 的 `record` 分支（按 reason
  累计独立 counter）；
- `NativePublisherTelemetryReport` 字段（`drop_reason_*`）；
- Web 端 `drop_reason_*` 字段的命名保持一致（snake_case 同名），不要
  在某端重新起名。

