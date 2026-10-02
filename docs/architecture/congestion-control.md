# MoqCast 拥塞控制机制

最后更新：2026-09-30。

本文说明单节点媒体链路如何在弱网下保护延迟。项目进度见 [Roadmap](../planning/roadmap.md)，
默认阈值以 [版本化拥塞策略](../../schemas/protocol/v1/congestion-policy.default.json) 为准；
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
| 音频 | 优先发送，不主动按视频 delta 规则丢弃 |
| 视频关键帧 | 使用可靠 stream；恢复依赖链时请求新关键帧 |
| 视频 delta | 超过期限或队列上限时丢弃，保护实时性 |

QUIC 继续负责连接级拥塞窗口、pacing 和丢包恢复。MoqCast 的应用层策略决定媒体对象
是否仍值得发送，以及何时降低编码负载。

## 发布端闭环

发布端从最近的 `writer.write()` 耗时、p95、pending objects/bytes 和 object age 计算
队列压力；传输统计可用时，再考虑 RTT、排队延迟、丢包和 PTO。队列与传输压力取更
严重的一侧。升级拥塞状态需要持续确认，恢复更慢；视频档位一次只调整一级，降档后
要求新关键帧。当前档位主要改变视频 FPS 和 bitrate，不动态缩放分辨率。

Web Demo 的 `publisher-send-controller.ts` 执行有界发送、过期 delta 丢弃、profile
切换和可靠 writer 恢复。Native SDK 的发送策略同样优先保留音频与关键帧，在 datagram
不可用或过大时回退可靠 stream。视频 delta 默认 stream-first，可配置 datagram-first
做对照；音频优先 datagram，关键帧使用可靠 stream。实际编码器重配由各平台外壳执行。

Web 与 Native 还使用相同行为语义的实验性媒体速率估算：从可用的 ACK goodput、发送
速率、丢包和 `smoothedRtt - minRtt` 推断容量；只有处于发送容量上限时才把估算值当
上限。默认 `shadow` 只记录建议和置信度，`enforced` 才把建议映射到媒体码率。浏览器
未提供 `WebTransport.getStats()` 时保持字段缺失，不能把实际发送速率伪装成链路容量；
Web 可在有条件时用 Relay ingress 差值作中等置信度反馈，Native 优先使用 Quinn 可见
统计。估算样本按约一秒 cadence 更新；跨语言行为由
[`media-rate-controller.json`](../../tests/fixtures/media-rate-controller.json) 固定。

## Relay 队列与回放

Relay 为每个 `(namespace, track)` 维护一份有界 live `MediaQueue`，每位 Subscriber
用独立 cursor 消费。慢观看者不会阻塞 Publisher ingest 或其他观看者。达到对象数、
字节数或 delta age 上限时，Relay 优先淘汰旧视频 delta；持续落后的 cursor 记录
slow strike，并在阈值后断开。关键帧和音频尽量保留，但单个过大对象仍可能被拒绝。

`ReplayCache` 独立保存有界的最近对象和最新关键帧 group，供 joining FETCH 使用；
Publisher 断开时清理其 namespace 的缓存。Relay `/stats` 提供全局、逐 track 和逐
Subscriber 的 ingest、fanout、队列、丢弃、慢观看者及 datagram/stream 计数。累计
计数必须先求相邻快照差值，不能直接当作当前压力。队列与统计字段的细节见
[Relay 架构](relay.md)和[观测接口](../deployment/server.md#观测接口)。

## 关键帧与服务端反馈

Subscriber 在加入、等待关键帧或解码失败时，经 Signaling 向目标 Publisher 请求
关键帧；Signaling 根据已认证 session 定向转发，并限制重复请求。Subscriber 周期
上报 QoE，Publisher 上报发送 telemetry。Signaling 以 room/publisher/track 为单位
聚合样本，确认持续异常后发送 `publisher.adaptation.request`；严重解码或队列故障可
更快触发。Publisher 对远端建议做保守降档，本地恢复条件决定何时重新升级。

`RelayStatsService` 是 Relay `/stats` 的唯一轮询方。它每 2 秒更新共享快照，把累计
计数转换成窗口差值；首个快照只建立基线，计数器重置时重新建立窗口。压力控制器
和 Admin API 消费同一快照。连续 6 秒没有成功快照时，Admin 将 Relay 标记为不可用，
压力控制不能把旧数据继续当作新样本。控制链路和授权边界见
[Signaling 架构](signaling.md)与[信令协议](../protocol/signaling.md)。

## 验证与边界

公网弱网验证应固定 commit、网络模型和发布源，对比 stream-first 与 datagram-first
的首帧、连续播放 gap、队列积压、delta 丢弃、datagram 失败、stream 回退、profile
迁移和恢复时间。先记录 `shadow` 基线，再用相同条件验证 `enforced`；保留原始输出，
按[公网压测模板](../testing/public-test-record.md)填写结果。

当前方案适用于单节点低延迟 Demo。动态分辨率缩放、跨节点恢复以及 FEC/NACK/repair
没有形成已验证的通用链路；是否引入这些机制应由重复的公网样本决定。

## 主要实现位置

| 组件 | 入口 |
|---|---|
| 公共策略与 Native 速率控制 | [`moqcast-core`](../../crates/moqcast-core/src/lib.rs) |
| Web 速率统计适配 | [`quic-media-rate-controller.ts`](../../packages/web-sdk/src/quic-media-rate-controller.ts) |
| Web 发送与档位执行 | [`publisher-send-controller.ts`](../../apps/web-demo/src/media/publisher-send-controller.ts) |
| Web QoE 与远端建议 | [`qoe-telemetry.ts`](../../apps/web-demo/src/observability/qoe-telemetry.ts) |
| Relay 队列 | [`media_queue.rs`](../../crates/moqcast-relay/src/node/media_queue.rs) |
| Relay 统计投影 | [`stats.rs`](../../crates/moqcast-relay/src/node/stats.rs) |
| Signaling QoE 聚合 | [`qoe_controller.rs`](../../crates/moqcast-signaling/src/adaptation/qoe_controller.rs) |
| Relay 统计轮询 | [`relay_stats_service.rs`](../../crates/moqcast-signaling/src/admin/relay_stats_service.rs) |
