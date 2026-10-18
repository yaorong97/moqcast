# Linux 原生客户端

最后更新：2026-10-17。

本文定义 MoqCast 第一个 Linux 原生客户端落地。它不是把 Web Demo 包进桌面壳，而是验证 Rust 公共客户端层可由 Linux、Android 等原生端复用。

开发机默认构建 Ubuntu `amd64`，也支持使用 `/opt/sdk` 中的 Buildroot 工具链交叉构建 Linux `arm64` 客户端。

## 构建目标约定

客户端发行包默认使用 `linux-x64`，它映射到：

- Rust target triple
- `deb` 包架构名
- Docker `--platform`
- 产物目录 `target/<triple>/<profile>`

公共映射入口在 [scripts/release/linux-target.sh](../../scripts/release/linux-target.sh)。`LINUX_TARGET` 仍可作为本地构建参数，但 CI 与 Release 不处理非 amd64 目标。

Linux 客户端统一构建入口在 [scripts/release/build-linux-client.sh](../../scripts/release/build-linux-client.sh)，参数顺序为 `[x64|arm64] [release|debug] [bin ...]`。架构和构建模式都可省略；未设置相关环境变量时，默认构建 x64 Release，不自动检测宿主机架构：

```bash
sh scripts/release/build-linux-client.sh
```

选择目标架构时将 `x64` 或 `arm64` 作为第一个参数；不传二进制参数时会构建观看端和发布端：

```bash
sh scripts/release/build-linux-client.sh x64
sh scripts/release/build-linux-client.sh arm64
sh scripts/release/build-linux-client.sh arm64 moqcast-linux-publish
```

可以指定多个二进制，脚本会合并为一次 Cargo 构建：

```bash
sh scripts/release/build-linux-client.sh x64 release moqcast-linux-publish moqcast-linux-watch
```

架构参数后可指定 `release` 或 `debug`，也可以省略架构直接指定构建模式：

```bash
sh scripts/release/build-linux-client.sh x64 debug
sh scripts/release/build-linux-client.sh arm64 release moqcast-linux-publish
sh scripts/release/build-linux-client.sh debug
```

ARM64 构建前需要安装 Rust target；SDK 的 sysroot 中还需包含目标架构的 GStreamer 开发库和 pkg-config 元数据：

```bash
rustup target add aarch64-unknown-linux-gnu
```

ARM64 默认使用 `SDK_ROOT=/opt/sdk`。脚本支持工具链直接位于 SDK 根目录或其 `host/` 子目录的布局，使用 `aarch64-buildroot-linux-gnu-*` 工具及对应 sysroot。也可以指定 SDK 路径：

```bash
SDK_ROOT=/path/to/sdk sh scripts/release/build-linux-client.sh arm64
```

架构和构建模式分别按以下优先级选择：命令行参数 → `LINUX_TARGET` / `PROFILE` 环境变量 → `x64` / `release`。例如，原有的环境变量调用方式仍然有效：

```bash
LINUX_TARGET=linux-x64 PROFILE=debug sh scripts/release/build-linux-client.sh moqcast-linux-watch
```

x64 和 ARM64 的 Rust target 分别是 `x86_64-unknown-linux-gnu`、`aarch64-unknown-linux-gnu`，产物位于 `target/<triple>/release` 或 `target/<triple>/debug`。`.deb` 打包与 GitHub Release 使用独立脚本，仍默认构建 `linux-x64`，不复用这里的 ARM64 SDK 设置。

## Ubuntu `.deb` 打包与发版

发布包包含观看端、发布端和示例配置。打包、安装、版本映射及 GitHub Release 流程见
[Linux 客户端部署](../deployment/linux-client.md)。运行时依赖的 GStreamer 基础工具和
常用插件由包管理器安装；摄像头、音频和硬件编码设备可能需要额外的厂商插件。

## 当前范围

当前包含原生观看端和发布端：两者通过 HTTP(S) 创建 session，以 Rust `wtransport`
建立 WebTransport/MOQT；媒体对象由 `moqcast-client` 处理，GStreamer 负责采集、
编码、解码和播放。

```mermaid
flowchart LR
  App["moqcast-linux-watch\nCLI / 进程生命周期"] --> Client["moqcast-client\nSession + WebTransport + MOQT"]
  Client --> Signal["Signaling\nPOST /v1/session"]
  Client --> Relay["Relay\nWebTransport / QUIC"]
  Relay --> Client
  Client --> Gst["GStreamer appsrc\nVP8 / H.264 + Opus decode / render"]
```

已经实现：

- `crates/moqcast-client`：平台无关的创建 session、WebTransport 建连、MOQT request/subgroup 编解码、发布/订阅对象收发。
- session 请求支持 `target_publisher_id`，Subscriber token 能绑定到要观看的发布者；旧 Web 请求可省略该字段，保持兼容。
- `apps/linux`：`moqcast-linux-watch`，接收 VP8/H.264 视频和 Opus 音频 object，以 GStreamer `appsrc` 保留 object/编码帧边界并播放。
- Opus payload 会解析当前私有 `MCA1` 小头，按每个 object 的 sample rate/channel 配置 `audio/x-opus` caps；音频 pipeline 的队列上限为 80ms，超出时丢弃旧数据以保护实时性。
- `moqcast-linux-publish`：由 TOML 配置文件驱动发布端。配置文件可定义视频采集节点、音频采集节点、编码类型、编码器节点、分辨率、帧率和码率；默认视频配置使用 H.264，自动优先选择已安装的硬件编码器，最后回退到 `x264enc`；采集链路包含 `v4l2src`、`decodebin`、`videoconvert`、编码器、`h264parse` 和 `appsink`。默认音频链路是 `pulsesrc -> audioconvert -> audioresample -> opusenc -> appsink`。每个 encoded frame / packet 会映射成一个 MoqCast object。发布端读取 SDK 的公共拥塞决策，并对 `vp8enc`/`x264enc` 动态调整码率。
- Publisher 和 Watcher 的配置定义、默认值、TOML 加载和校验统一位于 `apps/linux/src/config.rs`，CLI 参数保留在各自入口。GStreamer capture 位于 `apps/linux/src/bin/publish/capture.rs`，telemetry 聚合由 `moqcast-client` 的 `NativePublisherMetrics` 提供；Watcher 的播放器相关 QoE 聚合位于 `apps/linux/src/bin/watch/metrics.rs`。两端共用 `apps/linux/src/{gst_elements,diagnostics}.rs` 中的节点构造和诊断函数。两个入口保留连接生命周期与媒体发送/接收编排，平台管线仍属于 Linux shell，不下沉到传输 SDK。
- Linux 发布端将采集队列中的真实 pending objects/bytes 上报给 SDK telemetry；VP8/H.264 软件链路支持通过 `videorate` 动态限制 FPS，并动态调整编码码率。profile 热重协商需要 caps 重协商，当前能力声明为 unsupported。
- TLS 默认使用系统根证书；本地自签名 Relay 调试通过配置文件中的 `session.insecure = true` 跳过证书校验。公网真实证书场景使用 `false`；CLI 没有 `--insecure` 参数。

当前能力与限制：

- watch 使用 SDK 的有界媒体重排缓冲，音视频 appsrc 采用同一 capture timestamp 原点；当缺关键帧或 appsrc 拒绝视频对象，会按 800ms 限频向发布端请求关键帧。
- watch 每 2 秒、publish 每 10 秒通过 SDK 上报与 Web 同语义的 QoE / telemetry。GStreamer 插件并没有统一的跨硬件“真实 paint/decode”计数接口，因此 Linux 当前的 decode/paint fps 是成功送入 appsrc 的保守近似值，不能和浏览器的 WebCodecs 指标做逐帧等同解释。
- 两个 CLI 在信令或 WebTransport 断开后会重建 session：首次 1 秒、指数退避且最多 10 秒。重新连接时保持 GStreamer 采集 / 播放管线，不伪造平台设备重启。
- H.264 codec config（SPS/PPS/AVCC 与 Annex-B）协商仍然比较初级；嵌入式产品主线应转到硬件优先的 H.264 + Opus，VP8 仅用于先与 Web MVP 互通。

## 本地构建与媒体依赖

以 Ubuntu 24.04/22.04 `amd64` 为目标：

```bash
sudo apt update
sudo apt install -y build-essential pkg-config libssl-dev \
  libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
  gstreamer1.0-tools gstreamer1.0-plugins-base \
  gstreamer1.0-plugins-good gstreamer1.0-plugins-bad \
  gstreamer1.0-plugins-ugly
rustup toolchain install stable
rustup target add x86_64-unknown-linux-gnu
```

`autovideosink` 由 GStreamer 根据 X11、Wayland 或 DRM/KMS 环境选择输出；纯 SSH 无图形环境需要后续指定 KMS 或应用侧渲染 sink。

## 本地运行

观看端也改成了配置文件驱动。默认配置文件在 [apps/linux/config/watch.toml](../../apps/linux/config/watch.toml)。

最常改的字段：

- `session.publisher_id`：要观看的发布者 ID。
- `video.track` / `audio.track`：订阅的 track 名称。
- `video.codec` / `audio.codec`：观看端期望的编码类型。
- `video.decoder_factory` / `audio.decoder_factory`：显式指定解码器节点。
- `video.sink.factory` / `audio.sink.factory`：播放输出节点，例如 `autovideosink`、`kmssink`、`alsasink`。

先启动已有的 Signaling、Relay 与 Web 发布端，再运行：

```bash
cargo run -p moqcast-linux --bin moqcast-linux-watch -- \
  --config apps/linux/config/watch.toml
```

配置文件路径可以在运行时自由指定；发布端和观看端都统一使用 `--config <path>`。

## 本地发布

Linux 发布端现在优先通过配置文件描述媒体节点和编码参数。默认配置文件在 [apps/linux/config/publish.toml](../../apps/linux/config/publish.toml)。

跨设备运行时，`session.signaling_url` 应指向客户端能够访问的 Signaling 地址；信令返回的媒体 `endpoint` 也必须能从相机、开发机或浏览器所在环境访问。客户端直接使用信令返回的媒体地址。

最常改的字段：

- `video.source.factory` 和 `video.source.properties`：视频采集节点，例如 `v4l2src`、后续也可以换成板卡自带源节点。
- `audio.source.factory` 和 `audio.source.properties`：音频采集节点，例如 `pulsesrc`、`alsasrc`。
- `video.encoding.codec` / `audio.encoding.codec`：编码类型；当前视频支持 `vp8`、`h264`，音频支持 `opus`。
- `video.encoding.width` / `height` / `fps` / `bitrate_bps`：视频编码分辨率、帧率和码率。
- `video.encoding.encoder_factory` / `audio.encoding.encoder_factory`：显式指定编码器节点，便于切换到硬件编码器。
- `video.encoding.encoder_properties` / `audio.encoding.encoder_properties`：传给所选 GStreamer 编码器的属性，适用于所有架构；具体属性名、类型和单位以目标设备上的 `gst-inspect-1.0 <encoder>` 为准。
- `transport.video_delta_mode`：视频 delta object 的传输实验开关。默认 `stream_first`，与 Web Demo 默认策略对齐；设为 `datagram_first` 可做公网对照实验。音频 packet 仍由 SDK 优先走 datagram，视频关键帧仍走可靠 stream。

发布端会在媒体连接前校验信令响应中的 `allowed_video_profiles`；若配置的编码参数超过服务端策略上限，会直接拒绝发布，而不会在 Relay 侧静默降级。服务端上限见 [信令协议的 Profile 协商](../protocol/signaling.md#视频-profile-协商)。

启动时直接传配置文件：

```bash
cargo run -p moqcast-linux --bin moqcast-linux-publish -- \
  --config apps/linux/config/publish.toml
```

RV1126B 相机测试使用独立的 [publish_rv1126b.toml](../../apps/linux/config/publish_rv1126b.toml)，其中指定 `/dev/video12`、`mpph264enc` 及其编码属性，并关闭音频。相机上的采集设备、信令地址和证书校验设置按测试环境调整；运行时将编译产物和配置文件复制到相机，再执行：

```bash
./moqcast-linux-publish --config ./publish_rv1126b.toml
```

`publish.toml` 保留通用配置；watch 共用同一个配置结构，按发布端填写 `session.publisher_id`、编码参数和音频开关，无需另建相机专用的 watch 配置。

客户端默认只输出错误和重连信息，正常的媒体收发、编码器状态和播放状态使用
`debug` 级别记录。排查媒体链路时可显式开启：

```bash
RUST_LOG=moqcast_linux=debug cargo run -p moqcast-linux --bin moqcast-linux-publish -- \
  --config apps/linux/config/publish.toml
```

两端共用 `moqcast-base` 的 `shutdown` 功能监听 `Ctrl+C`，退出信号会持久保存，供不同等待点重复检查。建连、媒体收发、报告发送、会话关闭及重连退避中的异步等待均可被中断；CLI 负责停止本地媒体管线并释放会话，不等待完整的媒体 FIN 或信令关闭排空。

如果你只是要切换设备和编码参数，通常只需要复制一份配置文件再改 TOML，不需要改命令行或源码。

## Web 双向互测

在已启动 Signaling、Relay 与 Web Demo 的机器上，脚本按模式启动 Linux CLI；`publish-web` 会使用配置中的采集设备，不修改网络设置：

```bash
# 把 watch.toml 的 session.publisher_id 改成 Web Demo 显示的发布者 ID。
sh scripts/test/linux-web-smoke.sh watch-web

# 终端打印 Linux publisher_id 后，在 Web Demo 中选择它并订阅。
RUST_LOG=moqcast_linux=debug sh scripts/test/linux-web-smoke.sh publish-web
```

可用 `WATCH_CONFIG=/path/watch.toml` 或 `PUBLISH_CONFIG=/path/publish.toml` 替换配置。弱网测试前使用现有 `scripts/test/netem.sh` 建立受控网络条件，并记录 QoE / telemetry 输出、关键帧请求和重连次数。

发布端连接成功后会以 `debug` 级别输出 `publisher_id`，并通过房间 WebSocket 自动广播 track catalog，因此 Web Demo 的观看 track 列表会出现它。按 `Ctrl+C` 会停止客户端并释放媒体连接。发布端会通过 SDK 解析 `video.keyframe.request` 与 `publisher.adaptation.request`，并向 GStreamer encoder 发送 force-key-unit 事件。本地 QUIC RTT、窗口丢包、cwnd、congestion event、写入 p95 和 object age 会进入公共策略；Quinn 未公开 ACK goodput、pacing/PTO 时 SDK 保持字段 unavailable。`rate_control.mode = "shadow"` 只计算 SDK 速率建议，并以 `debug` 级别记录；`"enforced"` 会在公共策略与服务端 adaptation request 的保守上限之外，再应用建议码率上限。当前软件 `vp8enc`/`x264enc` 会动态调整码率，硬件 encoder 因属性不统一暂不写入未知属性；跨 encoder 的帧率/profile 重配仍待补齐。

仅发布视频时，把配置文件里的 `audio.enabled` 改为 `false`。音频输入节点、设备选择、回声消除和 PipeWire portal 接入会在产品化阶段继续补齐。

公网真实证书场景：

```bash
cargo run -p moqcast-linux --bin moqcast-linux-watch -- \
  --config /path/to/watch-public.toml
```

这里的配置文件里应把 `session.signaling_url`、`tenant_id`、`room_id`、`publisher_id` 改成公网值。若公网入口把信令和 WebTransport 分到不同域名，信令响应中的 `endpoint` 仍是唯一的媒体目标，客户端不会自行猜测 Relay 地址。

Linux 保留 GStreamer 管线与进程生命周期，复用公共客户端的协议和传输能力；跨端分层
统一见[客户端架构与跨端验收](../architecture/client.md)，后续工作见 [Roadmap](../planning/roadmap.md)。
