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

Playwright 是锁定版本的开发依赖，不进入生产前端包。首次运行需要安装对应 Chromium：

```bash
npm ci
npm exec --workspace @moqcast/web-demo -- playwright install chromium
```

公网 Web 页面必须能访问对应的 Signaling 和 Relay，浏览器会使用 fake camera/microphone，不需要人工授权或真实摄像头。

## 健康网络测试

默认先预热150帧，然后采集1000个有效 paint 样本：

```bash
MOQCAST_WEB_URL=https://your-web-demo.example.com \
  sh tests/runners/latency-e2e.sh
```

速率控制默认使用 `shadow`。A/B 时分别运行：

```bash
MOQCAST_RATE_CONTROL_MODE=shadow MOQCAST_WEB_URL=https://your-web-demo.example.com sh tests/runners/latency-e2e.sh
MOQCAST_RATE_CONTROL_MODE=enforced MOQCAST_WEB_URL=https://your-web-demo.example.com sh tests/runners/latency-e2e.sh
```

可调整样本数和超时：

```bash
MOQCAST_LATENCY_SAMPLES=1000 \
MOQCAST_LATENCY_WARMUP_SAMPLES=150 \
MOQCAST_LATENCY_TIMEOUT_MS=180000 \
MOQCAST_WEB_URL=https://your-web-demo.example.com \
  sh tests/runners/latency-e2e.sh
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
export MOQCAST_WEAK_APPLY_COMMAND='sh tests/weak-network/netem.sh apply --interface veth-moqcast --delay 40 --jitter 10 --loss 0.5 --rate 600kbit --execute'
export MOQCAST_WEAK_CLEAR_COMMAND='sh tests/weak-network/netem.sh clear --interface veth-moqcast --execute'
export MOQCAST_LATENCY_WEAK_SAMPLES=1000
export MOQCAST_LATENCY_RECOVERY_SAMPLES=1000
export MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS=150
export MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES=30
export MOQCAST_WEB_URL=https://your-web-demo.example.com

sh tests/runners/latency-e2e.sh
```

公网环境也可以把两个命令替换为流量控制平台、云主机或路由器的 API/CLI。两个命令必须同时配置；测试失败时工具也会尽力执行解除弱网命令。

`netem.sh` 在设置 `--rate` 时会按“延迟 + 抖动 + `--queue-ms`（默认 200ms）”计算 netem 队列上限，
避免默认 1000 包队列把限速变成数秒的缓冲膨胀。该值按 1200 字节/包估算，至少保留
16 包；小音频包、包大小变化和极低带宽会改变实际排队时间，它不是严格的时延上限。`--loss` 接受随机丢包百分比，或 `ge:P:R`
形式的 Gilbert-Elliott 突发丢包；`--rate none` 表示不限速。

## Web → Web 弱网场景

`tests/weak-network/linux-weak-network-e2e.sh` 创建独立 network namespace，两个 Chromium 都在
namespace 内运行，自动配置并在退出时清理 veth、NAT 和 netem。上下行分别整形：

- `up`：离开 namespace 的所有流量，包括 Publisher 媒体和 Subscriber 的 ACK；
- `down`：进入 namespace 的所有流量，包括 Subscriber 媒体和 Publisher 的 ACK。

两个端点共享 namespace，因此方向隔离不等于端点隔离；`s6-downlink-only` 也会影响
Publisher 的 ACK。判断单个慢观看者是否影响其他观看者，需要使用独立 namespace 或两台测试机。

测试本机 `docker compose` 时设置 `MOQCAST_WEAK_LOCAL_STACK=1`。namespace 内会把
`127.0.0.1` 的 5173/8080/4444 TCP 和 4443 UDP 转发到宿主机（经过被整形的 veth），页面
origin 仍是 `http://127.0.0.1:5173`，CORS 与证书指纹无需修改；端口可用
`MOQCAST_WEAK_LOCAL_PORTS` 覆盖。宿主机防火墙需放行来自 `10.203.0.0/24` 的访问。

用 `MOQCAST_WEAK_SCENARIO` 选择 `tests/weak-network/scenarios/` 下的定时场景（也可给出
文件路径）。场景模式下弱网阶段按时间采集，覆盖整个场景时长，断网期间没有绘制也不会
判为超时：

| 场景 | 内容 | 主要观察 |
|---|---|---|
| `s1-uplink-step` | 上行 4M → 800k → 4M | 降档反应时间、升档是否振荡 |
| `s2-uplink-sawtooth` | 上行 2M/600k 每 10s 切换 | 滞回参数 |
| `s3-random-loss` | RTT 80ms，随机丢包 2% → 5% | 丢包阈值、stream/datagram 对比 |
| `s4-burst-loss` | Gilbert-Elliott 突发丢包 | 关键帧恢复、依赖链中断 |
| `s5-blackout` | 双向断网 2s | 首帧、重连、恢复时间 |
| `s6-downlink-only` | namespace 入方向 600k | 下行媒体与 Publisher ACK 共同受限 |
| `s7-high-rtt` | RTT ≈300ms ±50ms | RTT 阈值误判 |

```bash
npm ci
npm exec --workspace @moqcast/web-demo -- playwright install chromium

MOQCAST_WEAK_LOCAL_STACK=1 MOQCAST_WEAK_SCENARIO=s1-uplink-step \
MOQCAST_RATE_CONTROL_MODE=shadow \
  sh tests/weak-network/linux-weak-network-e2e.sh
```

步骤文件每行一个步骤：`<hold_s> <up|down|both> <delay_ms> <jitter_ms> <loss%|ge:P:R> <rate|none>`。
步骤立即生效并保持 `hold_s` 秒，`0` 表示与下一行同时生效；最后一步保持到解除弱网。
不设置场景时，`MOQCAST_WEAK_{UP,DOWN}_{DELAY_MS,JITTER_MS,LOSS,RATE}` 作为整个弱网阶段的
静态参数，未设置的方向沿用 `MOQCAST_WEAK_*`。

每次运行输出到 `.local/test-output/weak-<场景>-<delta 模式>-<速率控制>-<时间>/`，除下文的常规产物外，还有
实际执行的 `netem-steps.txt`，以及记录每次切换绝对时间的 `netem-timeline.jsonl`，可与
`paint-samples.jsonl` 的 epoch 时间戳对齐，计算网络变化到拥塞状态和档位变化的反应时间。

## Native 弱网测试与结果校验

需要 Python 3.10+、Linux 网络工具，以及已编译的 CLI：

```bash
cargo build --locked -p moqcast-cli --bins
MOQCAST_WEAK_CLIENT=native MOQCAST_WEAK_LOCAL_STACK=1 \
MOQCAST_WEAK_SCENARIO=s1-uplink-step MOQCAST_RATE_CONTROL_MODE=shadow \
  sh tests/weak-network/linux-weak-network-e2e.sh
```

`latency-e2e-native.sh` 调用 Python 驱动，沿用原有环境变量；`PUBLISH_CONFIG`、
`WATCH_CONFIG` 可覆盖 `tests/runners/native-config/` 下的默认配置。实际运行的配置会复制到
结果目录；模式、房间和 Publisher ID 的环境变量覆盖会写入这些副本，不修改源配置。
默认要求恢复阶段同时收到音视频；测试明确禁用音频时设置 `MOQCAST_E2E_REQUIRE_AUDIO=0`。

新记录使用 `schema_version=2`：驱动在启动客户端之前建立统一 epoch；Watcher 使用单调时钟
推导采样时间，重连后仍相对于同一次运行计时。阶段结束使用实际解除整形后的时间；分析器
优先使用 netem 时间线确定整形起点。旧记录仍可分析，但会标明时间基准不精确，不能用于
自动通过判定。

指标写入由有界后台队列处理，每 250ms 刷新，正常退出时排空并写入 `metrics_status`。
队列满时记录丢样数，避免文件写入阻塞媒体循环；丢样或缺少完整结束标记会使运行失败。
驱动以 SIGINT 请求 CLI 退出，超时才升级终止信号，并持续检查两端进程是否提前退出。
错误会保存在 `summary.json` 的 `run_error` 中；网络 hook 部分失败也会执行清理。

```bash
python3 tests/support/analyze-weak.py .local/test-output/<运行目录>
python3 tests/support/analyze-weak.py .local/test-output/<运行目录> --check --max-recovery-gap-ms 3000
sh tests/runners/test-infra.sh
```

这些回归测试位于 `tests/infra/`，验证分析口径和驱动失败清理，不施加真实弱网。
Linux CI 运行完整集合，其他平台会跳过 Linux 专属调度、namespace 和 Native 驱动用例。

驱动自动执行 `--check`。`MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS` 默认 3000ms，检查恢复阶段
每种必需媒体的最大接收间隔，包含阶段开始和结束处的静默；弱网阶段允许场景设计中的断流。
恢复阶段还会拒绝超过 1000ms 的旧音频、超过 2000ms 的旧视频，并要求解除整形 3000ms
之后的音视频接收延迟 P95 均不超过 250ms。缺少有效时间戳不能通过。这些阈值分别通过
`MOQCAST_NATIVE_MAX_AUDIO_LATENCY_MS`、`MOQCAST_NATIVE_MAX_VIDEO_LATENCY_MS`、
`MOQCAST_NATIVE_RECOVERY_GRACE_MS`、`MOQCAST_NATIVE_MAX_RECOVERY_P95_MS` 配置，写入
运行摘要；分析器对应支持同名的 `--max-audio-latency-ms` 等参数。
`MOQCAST_NATIVE_WARMUP_S`、`MOQCAST_NATIVE_RECOVERY_S` 默认为 5 秒，均必须大于 0。
恢复判定检查的是进程存活、样本完整性、持续收流和接收新鲜度，**不代表实际解码或屏幕呈现通过**；默认
测试配置使用 `fakesink`。Native Publisher 当前的时间戳还可能省略编码前后的排队时间，
不能把这些接收延迟直接解释为完整的采集到显示延迟。

报告的 `queue_peak` 来自 `subscriber_stats[].queued_objects`，缺少该指标显示 `N/A`。
`queued_fanout_objects` 是累计入队次数，不用于计算队列峰值；累计 ingest/drop 计数按相邻
快照求差并处理重置。接收码率以完整阶段时长计算，静默期也计入分母。Relay 指标当前是
全实例范围，比较时应使用独立测试实例，避免其他房间污染结果。

### 本机一键矩阵

准备 Rust 二进制；Native 合成音视频需要 GStreamer 运行时及相应插件。
Web 需要[受支持的 Node.js 版本](../architecture/repository.md#构建与检查)、已安装的 npm 依赖、Playwright 和 Chromium：

```bash
cargo build --locked -p moqcast-cli -p moqcast-relay -p moqcast-signaling --bins
python3 tests/weak-network/weak-network-matrix.py --backend netem \
  --modes shadow enforced --repeats 3 --warmup 5 --weak 10 --recovery 15 \
  --output .local/test-output/netem-matrix
```

`netem` 后端需要 Linux 的 `unshare`、`ip`、`tc`、`ethtool`，并允许非特权 user/network
namespace。每次运行都在独立 namespace 中创建本机 Relay、Signaling 和客户端，仅对
QUIC UDP 整形，无需 sudo，不修改宿主网络；退出即清理。工具在设置前验证 namespace。
不支持 user namespace 的环境可改用 `--backend udp`；该代理适合回归，不能替代内核整形。

默认场景为正常网、800/400kbps 上行、双向 3% 随机丢包、突发丢包、2 秒断网、双向
150ms 延迟和单 Viewer 400kbps 下行。`downlink400` 会增加一个不整形的 Viewer，同时
校验弱网期间该 Viewer 的音视频 P95 和接收连续性，避免恢复阶段掩盖对健康用户的影响。
断网的恢复最大接收间隔允许 8000ms，其余默认 3000ms；新鲜度门槛不随之放宽。

```bash
python3 tests/weak-network/weak-network-matrix.py --client web \
  --backend netem \
  --scenarios clear rate800 rate400 loss3 burst blackout highrtt \
  --modes enforced --repeats 3 --warmup 5 --weak 10 --recovery 20 \
  --output .local/test-output/web-matrix
```

Web 支持私有 namespace 中的内核 netem，也可使用 `--backend udp` 代理；实际启动 Chromium 页面，检查绘制、配对音频播放和
恢复后 250ms 延迟 P95。音频指标是基于 AudioWorklet 播放时钟的估计，未包含物理扬声器测量。
`--video-mode datagram_first` 可对比另一传输模式。Web `downlink400` 需要 netem，会增加
健康 Viewer，并仅将慢端的信令响应中的媒体地址改为同一 Relay 的 `127.0.0.2`；内核按
Relay 回复源地址隔离慢端音视频，Publisher 和健康端仍用 `127.0.0.1`。调整仅在测试驱动和
私有 namespace 中发生，不修改应用或证书校验逻辑。健康端检查各阶段的音视频 P95、最长
静默间隔及弱网帧率（至少为正常阶段的 70%），避免仅看恢复结果漏掉共享影响。

支持 `--video-file /absolute/path/clip.y4m` 使用可重复的动态测试画面替代 Chromium 默认
假摄像头。可以先生成 3 秒、720p/30fps 的循环素材，再执行持续限速：

```bash
mkdir -p .local/test-output/media
ffmpeg -f lavfi -i testsrc2=size=1280x720:rate=30 -t 3 -pix_fmt yuv420p \
  -f yuv4mpegpipe .local/test-output/media/complex-720p.y4m
python3 tests/weak-network/udp-weak-network-e2e.py --client web --backend netem \
  --scenario downlink400 --video-file .local/test-output/media/complex-720p.y4m \
  --warmup 5 --weak 180 --recovery 20 --output .local/test-output/web-downlink-180s
```

Web 还记录独立于绘制样本的 `playback-samples.jsonl`，每约 100ms 采集一次音频播放计数和
延迟；这样没有视频帧时仍能观察音频。摘要的 `playback` 包含按实际阶段时长计算的帧率、
画面及音频播放最长停顿。额外 Viewer 的样本和摘要分别为 `healthy-*-samples.jsonl` 及
`healthy_viewer`。宿主网络中的 UDP/Web 测试共用端口，需串行运行；独立 netem namespace
中的运行可以并行，但应监控 CPU 负载，避免把本机资源争用误判为网络问题。

上行限速优化可以增加 `--check-uplink`，独立检查弱网阶段，不以恢复成功替代体验验收：

```bash
python3 tests/weak-network/weak-network-matrix.py --client web --backend netem \
  --scenarios rate400 rate800 --modes enforced --repeats 3 \
  --video-file .local/test-output/media/complex-720p.y4m --check-uplink \
  --warmup 3 --weak 30 --recovery 8 --output .local/test-output/uplink-matrix
```

该开关仅适用于 Web 的 `rate400` / `rate800`；矩阵中其他场景继续执行原有检查。
弱网完整阶段要求实际绘制至少 10fps、视频 P95 ≤500ms、最长画面停顿 ≤1500ms，
音频播放 P95 ≤300ms、最长播放进度间隔 ≤500ms，且不能缺少音频延迟样本或出现解码错误。
这些是上行阶段门槛，与高 RTT、断网或单慢端下行的门槛分开。失败仍保存报告和原始数据。
`publisher-samples.jsonl` 每约 100ms 独立记录发布端档位、码率估计、发送/编码字节等，
不再依赖观看端是否成功绘制；失败时保存 `.partial.jsonl`。

每次矩阵输出 `matrix.json`、`matrix.md`、每例日志及 `run/` 中的原始样本和分析报告。
任意一例失败会使最终退出码非零，失败产物仍保留；输出目录须不存在。不要仅依据整体 P95
判断通过，还要查看恢复门槛、最大延迟、静默间隔和健康 Viewer 的结果。

矩阵支持 `--chromium /absolute/path/to/chromium`，将指定可执行文件传给每个 Web 用例。
UDP 与 netem 的同名场景不保证相同网络分布，尤其 `burst` 分别使用周期断流与
Gilbert-Elliott 模型；选择入口和比较口径见[测试入口说明](../../tests/README.md)。
Native/Web 矩阵、Relay 探针和压测目前均通过文档中的命令手动运行，未纳入 GitHub Actions。
报告和失败产物保存在执行测试的机器上，需要长期留存的结果整理到 `docs/testing/results/`。

本机使用受信任 CA 签发的 Relay 证书时，可在 Signaling 的启动环境中设置
`MOQCAST_MEDIA_CERTIFICATE_HASH_ENABLED=false`，选择客户端信任库校验。
该选项仅停止下发证书指纹，不会关闭浏览器的证书校验；客户端必须信任签发 CA，
证书也必须匹配访问地址。默认 Compose 继续从 `/certs/moqcast-relay.cert.pem` 读取指纹。
本机证书及其备份应留在不入库的 `.local/certs/` 下。

## macOS 弱网测试

运行 `latency-e2e.sh` 和 Chromium 客户端的机器不要求 Linux。macOS 可以直接完成健康公网测试、stream-first/datagram-first 对比，以及通过外部命令接入弱网配置；但仓库的 `tests/weak-network/netem.sh` 使用 Linux `tc/netem`，不能在 macOS 原生执行。

按自动化程度选择：

1. **Network Link Conditioner（适合人工/半自动）**：在 macOS 安装 Apple Additional Tools 后设置延迟、抖动、丢包和带宽。它作用于整台 Mac，因此同机 Publisher 和 Subscriber 会一起受限，不能严格区分上行/下行。可以把 GUI/配置切换封装到 `MOQCAST_WEAK_APPLY_COMMAND` 和 `MOQCAST_WEAK_CLEAR_COMMAND`，让主脚本负责采样和恢复分析。
2. **macOS + Linux 网关/虚拟机（推荐自动化）**：Mac 只运行两个 Chromium 和测试脚本，Linux 网关对经过的接口执行 `tc netem`。这样可以复用 `tests/weak-network/netem.sh`，参数可重复，且不会依赖 macOS GUI。
3. **两台 Linux 测试机**：Publisher 和 Subscriber 分开部署，分别对上行和下行施加限速/丢包，适合最终容量和弱网结论。

Toxiproxy 等主要面向 TCP 的工具不能完整模拟 WebTransport/QUIC 的 UDP 行为，不能替代 Linux `tc/netem` 作为最终弱网基线。

## stream-first 长尾诊断与恢复策略

`stream-first` 继续作为默认模式。订阅端会记录每个视频 object 的 Location（`groupId`/`objectId`）、priority、capture/encode/send/receive/decode/paint 时间和送入 decoder 时的 `decodeQueueSize`，因此可以把 `paint_latency_ms` 的长尾拆分为编码、Publisher 发送队列、传输接收、解码排队和绘制调度几类。

`send_to_receive_ms` 使用发送端和接收端的 wall-clock 时间戳。当前端到端脚本在同一台测试机上启动 Publisher 和 Subscriber，结果可直接比较；若两端分布在不同机器，必须启用 NTP/PTP 等时钟同步，否则该字段只能作为近似值。payload 本身不携带私有时间戳头；capture 时间使用 LOC-04 TIMESTAMP（0x10），encode/send 时间使用 MoqCast 私有 Object Property（0x3802/0x3804），relay ingest/fanout 时间不上线，详见 `docs/protocol/moqt-profile.md`。

为避免浏览器短暂忙碌时被过早打断，delta object 只有在 `decodeQueueSize >= 5` 时才触发丢弃当前 delta、重置 decoder 并请求关键帧；3–4 个排队帧会继续正常解码。该阈值是客户端常量，后续可通过公网样本对比 3/5/7 做 A/B 调优。真正发生恢复时，仍会保留 `decoder_queue` 丢弃计数和 `waiting_for_keyframe` 样本，避免把恢复成本隐藏掉。

## 输出文件

默认输出到：

```text
.local/test-output/latency-e2e/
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
npm run analyze:latency --workspace @moqcast/web-demo -- ../../.local/test-output/latency-e2e/paint-samples.jsonl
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
MOQCAST_VIDEO_DELTA_MODE=stream_first sh tests/runners/latency-e2e.sh
MOQCAST_VIDEO_DELTA_MODE=datagram_first sh tests/runners/latency-e2e.sh
```

每个模式建议至少重复3次。比较时同时关注 paint latency、gap、恢复时间、关键帧等待和丢弃数，不能只比较 P50。

## 注意事项

- 该工具的 Publisher 和 Subscriber 运行在同一台测试机的两个浏览器 Context 中，所以双方 epoch 时钟天然对齐；媒体服务可以在公网。
- 如果 Publisher 和 Subscriber 分别运行在不同机器，必须先用 NTP/chrony 校时，并记录 clock offset。
- 1000帧在30fps且无丢帧时约需33秒；弱网下会更久，应保留足够超时。
- `paint_gap_ms` 是画面连续性指标，不等于端到端延迟。
- 恢复阈值默认是连续30个样本不超过150ms，可根据公网基线调整。


## 真实 USB 摄像头回归

本机独立 namespace 驱动支持两端真实摄像头：

```bash
python3 tests/weak-network/udp-weak-network-e2e.py --client web --backend netem \
  --real-camera --scenario rate400 --check-uplink \
  --warmup 3 --weak 20 --recovery 40 --output .local/test-output/web-camera-400
python3 tests/weak-network/udp-weak-network-e2e.py --client native --backend netem \
  --real-camera --scenario rate400 \
  --warmup 5 --weak 20 --recovery 40 --output .local/test-output/cli-camera-400
```

Web 从浏览器实际获取摄像头和默认麦克风，并在报告记录设备名与采集参数。Native
使用 `/dev/video0`、1280×720@30、x264enc、1Mbps，音频仍使用可重复的合成正弦源；
生成的 `camera-publish.toml` 与 `run/publish.toml` 保存实际配置。两个真实摄像头测试
应串行运行，避免争用同一设备。Native 指标是 capture timestamp 到接收的时间，
不能与 Web 的 Canvas 绘制和音频播放指标等同。

该驱动现在让 Web 的 `--recovery` 按实际秒数采样，通过
`MOQCAST_LATENCY_RECOVERY_DURATION_MS` 传给浏览器测试器，报告同时保存阶段边界。
单独运行浏览器测试器时，不设置这个变量仍按 `MOQCAST_LATENCY_RECOVERY_SAMPLES`
采集帧数；帧数不能直接解释为固定秒数。
