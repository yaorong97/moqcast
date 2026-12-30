# MoqCast CLI

最后更新：2026-10-24。

`moqcast-cli` 提供 `moqcast-publish` 和 `moqcast-watch` 两个原生命令行客户端，使用 Rust 客户端 SDK 和 GStreamer 完成发布与观看。

当前接入 Linux 和 macOS ARM64（Apple Silicon），两端均使用 GStreamer。macOS 首版默认使用软件 H.264 编解码，VideoToolbox 编码可选；暂不支持 Intel Mac 和 Windows。平台依赖、编译和设备适配见 [Linux 平台文档](../../docs/zh-CN/platforms/linux.md)与 [macOS 平台文档](../../docs/zh-CN/platforms/macos.md)，`.deb` 打包和安装见 [Linux CLI 部署](../../docs/zh-CN/deployment/linux-cli.md)。

未传 `--config` 时，Linux 使用 `config/publish.toml` / `config/watch.toml`，macOS 使用 `config/publish_macos.toml` / `config/watch_macos.toml`，路径均相对仓库根目录。macOS 发布配置使用 AVFoundation 摄像头和 CoreAudio 麦克风；下文显式引用 Linux 配置的发布命令，在 Mac 上请替换为 `publish_macos.toml`。

下文命令均从仓库根目录执行，先按平台文档安装构建和媒体依赖。通过安装包使用时，直接运行 `moqcast-publish` 或 `moqcast-watch`，并用 `--config` 指定配置文件。

## 观看

观看端由 TOML 配置文件驱动。默认配置文件在 [config/watch.toml](config/watch.toml)。

最常改的字段：

- `session.publisher_id`：要观看的发布者 ID。
- `video.track` / `audio.track`：订阅的 track 名称。
- `video.codec` / `audio.codec`：观看端期望的编码类型。
- `video.decoder_factory` / `audio.decoder_factory`：显式指定解码器节点。
- `video.sink.factory` / `audio.sink.factory`：播放输出节点，例如 `autovideosink`、`autoaudiosink`；可用节点取决于平台。

先启动已有的 Signaling、Relay 与 Web 发布端，再运行：

```bash
cargo run -p moqcast-cli --bin moqcast-watch -- \
  --config apps/cli/config/watch.toml
```

配置文件路径可以在运行时自由指定；发布端和观看端都统一使用 `--config <path>`。

## 发布

发布端通过 TOML 描述媒体节点和编码参数。默认配置文件在 [config/publish.toml](config/publish.toml)。

跨设备运行时，`session.signaling_url` 应指向客户端能够访问的 Signaling 地址；信令返回的媒体 `endpoint` 也必须能从相机、开发机或浏览器所在环境访问。客户端直接使用信令返回的媒体地址。

最常改的字段：

- `video.source.factory` 和 `video.source.properties`：视频采集节点及其属性，按平台和设备选择。
- `audio.source.factory` 和 `audio.source.properties`：音频采集节点及其属性，按平台和设备选择。
- `video.encoding.codec` / `audio.encoding.codec`：编码类型；视频使用 `h264`，音频使用 `opus`。
- `video.encoding.width` 和 `height` 共同指定摄像头的采集分辨率和编码分辨率上限。
- `video.encoding.fps` 和 `bitrate_bps` 分别设置视频帧率和码率。
- `video.encoding.encoder_factory` / `audio.encoding.encoder_factory`：显式指定编码器节点，便于切换到硬件编码器。
- `video.encoding.encoder_properties` / `audio.encoding.encoder_properties`：传给所选 GStreamer 编码器的属性，适用于所有架构；具体属性名、类型和单位以目标设备上的 `gst-inspect-1.0 <encoder>` 为准。
- `transport.video_delta_mode`：视频 delta object 的传输实验开关。默认 `stream_first`，与 Web Demo 默认策略对齐；设为 `datagram_first` 可做公网对照实验。音频 packet 仍由 SDK 优先走 datagram，视频关键帧仍走可靠 stream。

发布端会在媒体连接前校验信令响应中的 `allowed_video_profiles`；若配置的编码参数超过服务端策略上限，会直接拒绝发布，而不会在 Relay 侧静默降级。服务端上限见 [信令协议的 Profile 协商](../../docs/zh-CN/protocol/signaling.md#视频-profile-协商)。

启动时直接传配置文件：

```bash
cargo run -p moqcast-cli --bin moqcast-publish -- \
  --config apps/cli/config/publish.toml
```

仅发布视频时，把配置文件里的 `audio.enabled` 改为 `false`。Linux 采集设备和 RV1126B 配置见 [Linux 平台文档](../../docs/zh-CN/platforms/linux.md#采集设备与嵌入式配置)。

## 日志与退出

客户端默认只输出错误和重连信息，正常的媒体收发、编码器状态和播放状态使用
`debug` 级别记录。排查媒体链路时可显式开启：

```bash
RUST_LOG=moqcast_cli=debug,moqcast_publish=debug cargo run -p moqcast-cli --bin moqcast-publish -- \
  --config apps/cli/config/publish.toml
```

两端共用 `moqcast-base` 的 `shutdown` 功能监听 `Ctrl+C`，退出信号会持久保存，供不同等待点重复检查。建连、媒体收发、报告发送、会话关闭及重连退避中的异步等待均可被中断；CLI 负责停止本地媒体管线并释放会话，不等待完整的媒体 FIN 或信令关闭排空。

如果你只是要切换设备和编码参数，通常只需要复制一份配置文件再改 TOML，不需要改命令行或源码。

## Web 双向互测

在已启动 Signaling、Relay 与 Web Demo 的机器上，脚本按模式启动 CLI；`publish-web` 会使用配置中的采集设备，不修改网络设置：

```bash
# 把 watch.toml 的 session.publisher_id 改成 Web Demo 显示的发布者 ID。
sh tests/smoke/cli-web-smoke.sh watch-web

# 终端打印 CLI publisher_id 后，在 Web Demo 中选择它并订阅。
RUST_LOG=moqcast_cli=debug,moqcast_publish=debug sh tests/smoke/cli-web-smoke.sh publish-web
```

可用 `WATCH_CONFIG=/path/watch.toml` 或 `PUBLISH_CONFIG=/path/publish.toml` 替换配置。Linux 弱网验证见 [Linux 平台文档](../../docs/zh-CN/platforms/linux.md#弱网验证)。

发布端连接成功后会以 `debug` 级别输出 `publisher_id`，并通过房间 WebSocket 自动广播 track catalog，因此 Web Demo 的观看 track 列表会出现它。按 `Ctrl+C` 会停止客户端并释放媒体连接。发布端会通过 SDK 解析 `video.keyframe.request` 与 `publisher.adaptation.request`，并向 GStreamer encoder 发送 force-key-unit 事件。本地 QUIC RTT、窗口丢包、cwnd、congestion event、写入 p95 和 object age 会进入公共策略；Quinn 未公开 ACK goodput、pacing/PTO 时 SDK 保持字段 unavailable。`rate_control.mode = "shadow"` 只计算 SDK 速率建议，并以 `debug` 级别记录；`"off"` 关闭速率估算，但仍接收服务端压力信息。这两种模式均不自动调整编码器参数；只有 `"enforced"` 会根据公共策略、服务端 adaptation request 和建议码率上限调整码率、帧率及分辨率。当前软件 `x264enc` 会动态调整码率，硬件 encoder 因属性不统一暂不写入未知属性；跨 encoder 的帧率/profile 重配仍待补齐。

## 公网连接

公网真实证书场景：

```bash
cargo run -p moqcast-cli --bin moqcast-watch -- \
  --config /path/to/watch-public.toml
```

这里的配置文件里应把 `session.signaling_url`、`tenant_id`、`room_id`、`publisher_id` 改成公网值。若公网入口把信令和 WebTransport 分到不同域名，信令响应中的 `endpoint` 仍是唯一的媒体目标，客户端不会自行猜测 Relay 地址。

## 当前范围

当前包含原生观看端和发布端：两者通过 HTTP(S) 创建 session，以 Rust `wtransport`
建立 WebTransport/MOQT；媒体对象由 `moqcast-client` 处理，GStreamer 负责采集、
编码、解码和播放。

```mermaid
flowchart LR
  App["moqcast-watch\nCLI / 进程生命周期"] --> Client["moqcast-client\nSession + WebTransport + MOQT"]
  Client --> Signal["Signaling\nPOST /v1/session"]
  Client --> Relay["Relay\nWebTransport / QUIC"]
  Relay --> Client
  Client --> Gst["GStreamer appsrc\nH.264 + Opus decode / render"]
```

已经实现：

- `crates/moqcast-client`：平台无关的创建 session、WebTransport 建连、MOQT request/subgroup 编解码、发布/订阅对象收发。
- session 请求支持 `target_publisher_id`，Subscriber token 能绑定到要观看的发布者；旧 Web 请求可省略该字段，保持兼容。
- `apps/cli`：`moqcast-watch`，接收 H.264 视频和 Opus 音频 object，以 GStreamer `appsrc` 保留 object/编码帧边界并播放。
- Opus payload 会解析当前私有 `MCA1` 小头，按每个 object 的 sample rate/channel 配置 `audio/x-opus` caps；音频 pipeline 的队列上限为 80ms，超出时丢弃旧数据以保护实时性。
- `moqcast-publish`：由 TOML 配置文件驱动发布端。配置文件可定义视频采集节点、音频采集节点、编码类型、编码器节点、分辨率、帧率和码率；视频使用 H.264，自动优先选择已安装的硬件编码器，最后回退到 `x264enc`；采集节点和编码器由配置选择，管线通过 `appsink` 输出编码帧。Linux 默认采集链路见平台文档。每个 encoded frame / packet 会映射成一个 MoqCast object。发布端读取 SDK 的公共拥塞决策，并对 `x264enc` 动态调整码率。
- Publisher 和 Watcher 的配置定义、默认值、TOML 加载和校验统一位于 `apps/cli/src/config.rs`，CLI 参数保留在各自入口。发布端的视频和音频管线分别位于 [video_capture.rs](src/bin/publish/video_capture.rs) 和 [audio_capture.rs](src/bin/publish/audio_capture.rs)，共用的帧类型和时间戳转换位于 [capture.rs](src/bin/publish/capture.rs)。发布端 telemetry 由 `moqcast-client` 的 `NativePublisherMetrics` 聚合，Watcher 的 QoE 聚合位于 `apps/cli/src/bin/watch/metrics.rs`。两端共用 `apps/cli/src/{gst_elements,diagnostics}.rs` 中的节点构造和诊断函数。两个入口负责连接生命周期和媒体收发编排，平台管线由 CLI 管理。
- 发布端将采集队列中的真实 pending objects/bytes 上报给 SDK telemetry。拥塞时通过 `videorate` 限制帧率，并在编码器支持时调整码率。`x264enc` 还可在低码率档位降低编码分辨率，网络恢复后再升档。
- TLS 默认使用系统根证书；本地自签名 Relay 调试通过配置文件中的 `session.insecure = true` 跳过证书校验。公网真实证书场景使用 `false`；CLI 没有 `--insecure` 参数。

当前能力与限制：

- watch 使用 SDK 的有界媒体重排缓冲，音视频 appsrc 采用同一 capture timestamp 原点；当缺关键帧或 appsrc 拒绝视频对象，会按 800ms 限频向发布端请求关键帧。
- watch 每 2 秒、publish 每 10 秒通过 SDK 上报与 Web 同语义的 QoE / telemetry。GStreamer 插件并没有统一的跨硬件“真实 paint/decode”计数接口，因此 CLI 当前的 decode/paint fps 是成功送入 appsrc 的保守近似值，不能和浏览器的 WebCodecs 指标做逐帧等同解释。
- 两个 CLI 在信令或 WebTransport 断开后会重建 session：首次 1 秒、指数退避且最多 10 秒。重新连接时保持 GStreamer 采集 / 播放管线，不伪造平台设备重启。
- CLI 和 Web 使用 H.264 + Opus。H.264 每个 object 携带一个 Annex-B access unit，关键帧携带 SPS/PPS，供观看端从中途开始解码。

跨端分层见 [客户端架构与跨端验收](../../docs/zh-CN/architecture/client.md)，后续工作见 [Roadmap](../../docs/zh-CN/planning/roadmap.md)。
