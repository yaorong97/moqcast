# MoqCast 公网拥塞控制方案与状态

本文记录 MoqCast MVP 的公网低延迟拥塞控制方案、当前代码已经实现的能力、尚未实现的能力和后续迭代顺序。

最后更新：2026-07-19。

## 当前结论

当前 MVP 仍使用 WebTransport 可靠 unidirectional stream 传输媒体 object。QUIC 自身会做连接级拥塞控制，但它不知道音频、视频关键帧、视频 delta 的业务优先级，也不知道过期视频帧可以丢弃。

因此 MoqCast 当前采用应用层媒体感知策略：

- 音频优先。
- 视频关键帧优先。
- 视频 delta 可丢弃。
- 发布端防止发送队列堆积。
- Relay 侧隔离慢观看者。
- 当前优先低延迟，不追求每个视频 delta object 必达。

当前已经做到了“可演示、可观察、可保护”的 MVP 级拥塞控制：发布端可以根据 WebTransport 写入压力降码率/降帧率并丢弃过期视频 delta，Relay 可以隔离慢观看者并暴露聚合 stats。还没有做到“完整自适应传输”：没有 datagram/partial reliability，没有观看端 QoE 反馈闭环，也没有服务端驱动的 profile 协商。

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
| Web Publisher | 动态分辨率 | 未完成 | 暂无 540p/360p 输出 |
| Web Publisher | audio only profile | 未完成 | 严重弱网下还不会自动切音频模式 |
| Relay | per-subscriber live queue | 已完成 | 每个观看者独立队列，慢观看者不阻塞其他人 |
| Relay | 队列超限丢旧 delta | 已完成 | 优先删除最旧视频 delta |
| Relay | slow subscriber 自动断开 | 已完成 | 10s 内 12 次 slow strike 后断开 |
| Relay | 聚合 stats | 已完成 | 暴露 ingest/fanout/replay/drop/slow 等聚合指标 |
| Relay | per-track stats | 未完成 | 还没有每个 track 的 ingest/fanout/drop 明细 |
| Relay | per-subscriber stats | 未完成 | 还没有每个 subscriber 的队列、丢弃和 slow strike 明细 |
| Subscriber | QoE 面板 | 已完成 | Web Demo 本地展示接收、解码、绘制等指标 |
| Subscriber | QoE 周期上报 | 未完成 | 观看端指标还没有通过信令/控制通道上报 |
| Subscriber | 请求关键帧 | 未完成 | 解码失败或新观看者恢复时不能主动请求关键帧 |
| Transport | WebTransport reliable stream | 已完成 | 媒体 object 走可靠单向 stream |
| Transport | WebTransport datagram | 未完成 | 视频 delta 还没有走可丢弃 datagram |
| Control | adaptation request | 未完成 | Relay 还不能给 Publisher 发降级/升级建议 |
| Control | profile 协商 | 未完成 | 信令还没有返回服务端允许 profile |

## 代码落点

| 文件 | 已落地内容 |
|---|---|
| [apps/web-demo/src/main.ts](../apps/web-demo/src/main.ts) | 发布端拥塞指标、状态机、delta 丢弃、动态视频 profile、Relay stats 展示 |
| [crates/moqcast-relay/src/bin/node.rs](../crates/moqcast-relay/src/bin/node.rs) | per-subscriber live queue、队列丢弃、slow subscriber 断开、stats API |
| [crates/moqcast-relay/src/lib.rs](../crates/moqcast-relay/src/lib.rs) | latest group replay cache，用于新观看者从最近关键帧起播 |
| [crates/moqcast-transport/src/lib.rs](../crates/moqcast-transport/src/lib.rs) | `MQC1` object framing 和 stream frame decoder |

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
| 升级 | 稳定状态持续 20s，且距离上次 profile 切换 >= 5s |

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

## 未完成

### 1. 真实 WebTransport Datagram / Partial Reliability

未完成：

- 视频 delta 仍走可靠 stream。
- 可靠 stream 在公网丢包时仍可能出现队头阻塞。
- 当前只是应用层提前丢弃，还没有真正避免 QUIC stream 内重传阻塞。

后续目标：

- 视频 delta object 支持 WebTransport datagram。
- 音频和关键帧继续走可靠 stream。
- datagram 不可用时回退到可靠 stream + 应用层丢弃。

### 2. 分辨率动态缩放

未完成：

- 当前 profile 都保持 1280x720。
- 只动态调整 fps 和 bitrate。
- 还没有 540p / 360p 缩放。

后续目标：

- 使用中间 canvas 或采集 constraints 做缩放。
- 增加 `p540_mid`、`p360_low`。
- 严重拥塞时支持 `audio_only`。

### 3. Subscriber QoE 反馈闭环

未完成：

- 观看端还没有周期性上报 QoE。
- Relay 还不会基于 subscriber QoE 汇总向 publisher 发 adaptation request。
- 发布端 profile 切换只基于本地写入和队列信号。

后续目标：

- subscriber 上报 receive bitrate、decode FPS、paint FPS、latency、buffer、decode errors。
- Relay 聚合 slow subscriber 和 fanout 队列。
- Relay 向 publisher 发 profile 建议。

### 4. 请求关键帧

未完成：

- 观看端解码失败后只能等待后续关键帧。
- Relay/subscriber 还不能主动请求 publisher 立即出关键帧。

后续目标：

- 增加 `video.keyframe.request` 控制消息。
- 新观看者、解码错误、恢复时触发关键帧请求。

### 5. Per-Track / Per-Subscriber 明细 Stats

未完成：

- 当前 Relay stats 仍以全局聚合为主。
- 没有每个 track 的 ingest/fanout/drop。
- 没有每个 subscriber 的队列长度、队列 bytes、丢弃数、slow strike。

后续目标：

- 增加 per-track stats。
- 增加 per-subscriber stats。
- Web Demo 展示慢 subscriber 和热点 track。

### 6. 服务端允许 Profile 协商

未完成：

- 信令没有返回服务端允许的 profile 列表。
- Publisher 本地写死 profile。

后续目标：

- 信令 capability 增加 profile 列表。
- Relay 或控制面可以限制最大 profile。
- Subscriber 可以声明 `max_profile` 或 `latency_target_ms`。

### 7. 更完整的拥塞控制算法

未完成：

- 当前不是 GCC、SCReAM、BBR-like 或完整带宽估计算法。
- 没有 RTT/loss/cwnd 等底层 QUIC 指标。
- 没有 FEC/NACK/repair。

后续目标：

- 在浏览器指标限制下，用应用层 QoE 做近似控制。
- 原生端可补更完整的 QUIC/网络指标。
- 需要 repair 时再评估 FEC/NACK。

## 建议下一步

优先顺序：

1. **Per-track / per-subscriber stats**
   先把 Relay 侧真实瓶颈暴露出来，方便公网压测。

2. **Subscriber QoE 上报**
   让 Relay/Publisher 能看到观看端实际体验，而不是只看发送端写入耗时。

3. **请求关键帧**
   解决弱网恢复、解码失败、新观看者起播时的恢复速度。

4. **动态分辨率 profile**
   加 `540p` / `360p` / `audio_only`，比继续只调 720p 码率更有效。

5. **WebTransport datagram**
   让视频 delta 真正摆脱可靠 stream 队头阻塞。

## MVP 边界

当前拥塞控制适合 MVP 和公网 Demo 验证：

- 单房间、单发布者、多观看者。
- 低延迟优先，允许牺牲部分视频 delta。
- 弱网时目标是防止延迟无限堆积，而不是保证画面完整性。
- 依赖浏览器可观察指标，暂不依赖 QUIC 底层 RTT、loss、cwnd。

如果要进入更接近生产的公网环境，至少需要补齐：

- 观看端 QoE 周期上报。
- Relay 按 track/subscriber 暴露明细 stats。
- 请求关键帧控制消息。
- 动态分辨率和 audio only profile。
- 视频 delta datagram 或其他 partial reliability 通道。

## 验证状态

最近一次本地验证：

- `cargo fmt --check`：通过。
- `cargo check`：通过。
- `npm run build`：未通过，原因是当前 `apps/web-demo` 没有安装 `node_modules`，`tsc` 不存在。
