# 端到端延迟自动化测试

本工具用两个独立 Chromium Context 自动完成 Web Publisher -> Relay -> Web Subscriber，按真正绘制到 Canvas 的视频帧采集延迟，而不是每隔几秒抓取一次页面快照。

## 采集指标

每个 paint 样本包含：

- `paint_latency_ms`：发布端 capture timestamp 到观看端 Canvas paint 的时间。
- `capture_to_encode_ms`：发布端 capture 到 VideoEncoder 输出编码 chunk 的时间。
- `encode_to_send_ms`：编码完成到 Publisher 开始写入 WebTransport 的时间，用于判断客户端发送队列。
- `send_to_receive_ms`：Publisher 开始写入到 Subscriber 收到 object 的时间，包含 Publisher 写入、Relay ingest/fanout 和公网传输。
- `publisher_to_relay_ms`：Publisher 发送时间到 Relay ingest 时间。
- `relay_queue_ms`：Relay ingest 到 Relay fanout 入队时间。
- `relay_to_receive_ms`：Relay fanout 到 Subscriber 收到时间。
- `relay_ingest_at_epoch_ms`、`relay_fanout_at_epoch_ms`：Relay 写入的逐帧 wall-clock 时间戳。
- `encoded_at_epoch_ms`：编码 chunk 输出的绝对时间戳。
- `sent_at_epoch_ms`：Publisher 开始为该 object 编码 MOQT payload/写入 WebTransport 的绝对时间戳。
- `receive_latency_ms`：capture 到浏览器收到编码 object 的时间，用于判断公网/Relay 接收长尾。
- `receive_to_decode_ms`：object 收到后到 VideoDecoder output 的时间，用于判断浏览器解码排队。
- `decode_latency_ms`：capture 到 VideoDecoder output 的时间。
- `decode_to_paint_ms`：VideoDecoder output 到 Canvas paint 的时间，用于判断 RAF/绘制调度。
- `received_at_epoch_ms`、`decoded_at_epoch_ms`：分段诊断的绝对时间戳。
- `object_group_id`、`object_id`、`object_priority`、`decoder_queue_size_at_input`：定位关键帧、delta 丢弃和 decoder 排队。
- `paint_gap_ms`：本帧与上一帧的实际绘制间隔。
- Publisher 的 pending objects、拥塞状态、视频 profile 和累计丢弃数。
- Publisher 的速率控制模式、建议码率、状态、置信度和信号来源。
- 发布路径的 ACK goodput、QUIC 排队延迟和窗口丢包千分比（浏览器提供时）。
- Subscriber 是否正在等待关键帧。

每个阶段自动计算：

- P50、P95、P99 和最大值。
- `>300ms` 的样本数及比例。
- `>500ms` 的样本数及比例。
- gap 的相同分布和阈值比例。
- capture→encode、encode→send、Publisher→Relay、Relay queue、Relay→Receive、send→receive、receive→decode、decode、decode→paint 各自的 P50/P95/P99、最大值和阈值比例。
- decoder queue 的分布、object priority 分布和 decoder queue drop 摘要。
- 最大 pending、拥塞状态/profile 的样本分布、等待关键帧样本数。
- 速率控制状态/来源分布，以及建议码率、ACK goodput、QUIC 排队延迟和丢包的 P50/P95/P99。

弱网解除后另外计算：

- `first_paint_ms`：解除弱网后第一帧画面的时间。
- `latency_recovery_ms`：连续指定数量的帧低于延迟阈值所需时间。
- `queue_recovery_ms`：Publisher pending 首次清零的时间。
- `normal_state_recovery_ms`：Publisher 首次回到 Normal 的时间。
- `nominal_profile_recovery_ms`：Publisher 恢复健康阶段 profile 的时间。

## 运行准备

服务可以运行在本机、测试环境或公网。设置 Web Demo 地址：

```bash
export MOQCAST_WEB_URL=https://your-web-demo.example.com
```

如果页面地址与被测后端不是同一套部署，可以单独覆盖 E2E 页面使用的端点：

```bash
export MOQCAST_E2E_SIGNALING_BASE_URL=http://127.0.0.1:18080
export MOQCAST_E2E_SIGNALING_WS_URL=ws://127.0.0.1:18080/v1/ws
export MOQCAST_E2E_RELAY_STATS_URL=http://127.0.0.1:14444/stats
```

这些值只通过测试桥更新当前浏览器页面，不改变 Web Demo 的构建配置。未设置时继续使用
页面自身的运行时配置。

Playwright 是可选的测试依赖，不进入生产前端包：

```bash
cd apps/web-demo
npm install --no-save playwright
npx playwright install chromium
```

公网 Web 页面必须能访问对应的 Signaling 和 Relay，浏览器会使用 fake camera/microphone，不需要人工授权或真实摄像头。

## 健康网络测试

默认先预热150帧，然后采集1000个有效 paint 样本：

```bash
MOQCAST_WEB_URL=https://your-web-demo.example.com \
  sh scripts/test/latency-e2e.sh
```

速率控制默认使用 `shadow`。A/B 时分别运行：

```bash
MOQCAST_RATE_CONTROL_MODE=shadow MOQCAST_WEB_URL=https://your-web-demo.example.com sh scripts/test/latency-e2e.sh
MOQCAST_RATE_CONTROL_MODE=enforced MOQCAST_WEB_URL=https://your-web-demo.example.com sh scripts/test/latency-e2e.sh
```

可调整样本数和超时：

```bash
MOQCAST_LATENCY_SAMPLES=1000 \
MOQCAST_LATENCY_WARMUP_SAMPLES=150 \
MOQCAST_LATENCY_TIMEOUT_MS=180000 \
MOQCAST_WEB_URL=https://your-web-demo.example.com \
  sh scripts/test/latency-e2e.sh
```

## 健康、弱网、恢复完整测试

测试工具不假设弱网如何实现，而是执行两个外部命令：

- `MOQCAST_WEAK_APPLY_COMMAND`：应用弱网。
- `MOQCAST_WEAK_CLEAR_COMMAND`：解除弱网。

测试前在 Web 配置中选择 `Shadow 验证` 保存基线；使用同一组网络阶段再次选择
`启用控制`，比较 profile 分布、建议码率、pending、恢复时间和 paint gap。当前这些
QUIC 指标描述 Publisher 到 Relay 的 WebTransport 路径，不代表 Relay 到 Subscriber
的下行容量。

在 Linux 专用 veth/network namespace 中可以使用仓库的安全 netem 工具：

```bash
export MOQCAST_WEAK_APPLY_COMMAND='sh scripts/test/netem.sh apply --interface veth-moqcast --delay 40 --jitter 10 --loss 0.5 --rate 600kbit --execute'
export MOQCAST_WEAK_CLEAR_COMMAND='sh scripts/test/netem.sh clear --interface veth-moqcast --execute'
export MOQCAST_LATENCY_WEAK_SAMPLES=1000
export MOQCAST_LATENCY_RECOVERY_SAMPLES=1000
export MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS=150
export MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES=30
export MOQCAST_WEB_URL=https://your-web-demo.example.com

sh scripts/test/latency-e2e.sh
```

公网环境也可以把两个命令替换为流量控制平台、云主机或路由器的 API/CLI。两个命令必须同时配置；测试失败时工具也会尽力执行解除弱网命令。

## macOS 弱网测试

运行 `latency-e2e.sh` 和 Chromium 客户端的机器不要求 Linux。macOS 可以直接完成健康公网测试、stream-first/datagram-first 对比，以及通过外部命令接入弱网配置；但仓库的 `scripts/test/netem.sh` 使用 Linux `tc/netem`，不能在 macOS 原生执行。

按自动化程度选择：

1. **Network Link Conditioner（适合人工/半自动）**：在 macOS 安装 Apple Additional Tools 后设置延迟、抖动、丢包和带宽。它作用于整台 Mac，因此同机 Publisher 和 Subscriber 会一起受限，不能严格区分上行/下行。可以把 GUI/配置切换封装到 `MOQCAST_WEAK_APPLY_COMMAND` 和 `MOQCAST_WEAK_CLEAR_COMMAND`，让主脚本负责采样和恢复分析。
2. **macOS + Linux 网关/虚拟机（推荐自动化）**：Mac 只运行两个 Chromium 和测试脚本，Linux 网关对经过的接口执行 `tc netem`。这样可以复用 `scripts/test/netem.sh`，参数可重复，且不会依赖 macOS GUI。
3. **两台 Linux 测试机**：Publisher 和 Subscriber 分开部署，分别对上行和下行施加限速/丢包，适合最终容量和弱网结论。

Toxiproxy 等主要面向 TCP 的工具不能完整模拟 WebTransport/QUIC 的 UDP 行为，不能替代 Linux `tc/netem` 作为最终弱网基线。

## stream-first 长尾诊断与恢复策略

`stream-first` 继续作为默认模式。订阅端会记录每个视频 object 的 Location（`groupId`/`objectId`）、priority、capture/encode/send/receive/decode/paint 时间和送入 decoder 时的 `decodeQueueSize`，因此可以把 `paint_latency_ms` 的长尾拆分为编码、Publisher 发送队列、传输接收、解码排队和绘制调度几类。

`send_to_receive_ms` 使用发送端和接收端的 wall-clock 时间戳。当前端到端脚本在同一台测试机上启动 Publisher 和 Subscriber，结果可直接比较；若两端分布在不同机器，必须启用 NTP/PTP 等时钟同步，否则该字段只能作为近似值。payload 本身不携带私有时间戳头；capture 时间使用 LOC-04 TIMESTAMP（0x10），encode/send 时间使用 MoqCast 私有 Object Property（0x3802/0x3804），relay ingest/fanout 时间不上线，详见 `docs/protocol/moqt-profile.md`。

为避免浏览器短暂忙碌时被过早打断，delta object 只有在 `decodeQueueSize >= 5` 时才触发丢弃当前 delta、重置 decoder 并请求关键帧；3–4 个排队帧会继续正常解码。该阈值是客户端常量，后续可通过公网样本对比 3/5/7 做 A/B 调优。真正发生恢复时，仍会保留 `decoder_queue` 丢弃计数和 `waiting_for_keyframe` 样本，避免把恢复成本隐藏掉。

## 输出文件

默认输出到：

```text
apps/web-demo/artifacts/test/latency-e2e/
```

可以通过 `MOQCAST_LATENCY_OUTPUT_DIR` 修改。输出包括：

- `summary.json`：各阶段完整统计和恢复时间。
- `summary.md`：可直接阅读的对比表和恢复时间。
- `paint-samples.jsonl`：逐帧原始数据，可用于画图和二次分析。
- 报告 `version=2` 且 `protocol=opaque`；分析器会按阶段输出各分段的 P50/P95/P99、最大值及 >300/>500ms 比例。
- `subscriber.png`：结束时观看端截图。
- 弱网 apply/clear 命令的输出日志。
- 如果首帧超时，`首帧超时-diagnostics.json` 会保存 Publisher/Subscriber 的状态、收发对象数、Track 和最近日志。

已有的逐帧 JSONL 也可以脱离浏览器重新分析：

```bash
cd apps/web-demo
npm run analyze:latency -- artifacts/test/latency-e2e/paint-samples.jsonl
```

如果测试中途失败，会保存 `failure.json`；已完成阶段的样本会尽量写入 `paint-samples.partial.jsonl`。

报告中的比例是0到1的小数。例如：

```json
{
  "count": 1000,
  "p50_ms": 82,
  "p95_ms": 176,
  "p99_ms": 310,
  "over_300_ms_count": 13,
  "over_300_ms_ratio": 0.013,
  "over_500_ms_count": 1,
  "over_500_ms_ratio": 0.001
}
```

其中 `0.013` 等于 `1.3%`，`0.001` 等于 `0.1%`。

## A/B 对照

分别执行相同网络模型和样本数：

```bash
MOQCAST_VIDEO_DELTA_MODE=stream_first sh scripts/test/latency-e2e.sh
MOQCAST_VIDEO_DELTA_MODE=datagram_first sh scripts/test/latency-e2e.sh
```

每个模式建议至少重复3次。比较时同时关注 paint latency、gap、恢复时间、关键帧等待和丢弃数，不能只比较 P50。

## 注意事项

- 该工具的 Publisher 和 Subscriber 运行在同一台测试机的两个浏览器 Context 中，所以双方 epoch 时钟天然对齐；媒体服务可以在公网。
- 如果 Publisher 和 Subscriber 分别运行在不同机器，必须先用 NTP/chrony 校时，并记录 clock offset。
- 1000帧在30fps且无丢帧时约需33秒；弱网下会更久，应保留足够超时。
- `paint_gap_ms` 是画面连续性指标，不等于端到端延迟。
- 恢复阈值默认是连续30个样本不超过150ms，可根据公网基线调整。
