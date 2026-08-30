# 端到端延迟自动化测试

本工具用两个独立 Chromium Context 自动完成 Web Publisher -> Relay -> Web Subscriber，按真正绘制到 Canvas 的视频帧采集延迟，而不是每隔几秒抓取一次页面快照。

## 采集指标

每个 paint 样本包含：

- `paint_latency_ms`：发布端 capture timestamp 到观看端 Canvas paint 的时间。
- `paint_gap_ms`：本帧与上一帧的实际绘制间隔。
- Publisher 的 pending objects、拥塞状态、视频 profile 和累计丢弃数。
- Subscriber 是否正在等待关键帧。

每个阶段自动计算：

- P50、P95、P99 和最大值。
- `>300ms` 的样本数及比例。
- `>500ms` 的样本数及比例。
- gap 的相同分布和阈值比例。
- 最大 pending、拥塞状态/profile 的样本分布、等待关键帧样本数。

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

## 输出文件

默认输出到：

```text
apps/web-demo/artifacts/test/latency-e2e/
```

可以通过 `MOQCAST_LATENCY_OUTPUT_DIR` 修改。输出包括：

- `summary.json`：各阶段完整统计和恢复时间。
- `summary.md`：可直接阅读的对比表和恢复时间。
- `paint-samples.jsonl`：逐帧原始数据，可用于画图和二次分析。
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
