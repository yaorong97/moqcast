# Linux 原生客户端

最后更新：2026-07-31。

本文定义 MoqCast 第一个 Linux 原生客户端落地。它不是把 Web Demo 包进桌面壳，而是验证 Rust 公共客户端层可由 Linux、Android 等原生端复用。

当前主验证环境仍然是 Ubuntu 22.04/24.04，但仓库内的 Rust 公共层与 Linux shell 已按多架构整理，默认面向：

- `amd64`
- `arm64`

其中 `arm64` 当前定义为“支持构建与集成验证”的目标架构，不等同于所有板卡都已经完成实机性能验收。发布端是否能稳定推 `1280x720@30fps`，仍取决于目标 SoC、GStreamer 插件集和是否具备硬件编码路径。

## 构建目标约定

Linux 相关构建统一使用 `LINUX_TARGET` 表示“我要产出哪个 Linux 目标”，而不是隐式跟随当前宿主机架构。当前只定义两档：

- `linux-x64`
- `linux-arm64`

这两个逻辑目标统一映射到：

- Rust target triple
- `deb` 包架构名
- Docker `--platform`
- 产物目录 `target/<triple>/<profile>`

公共映射入口在 [scripts/release/linux-target.sh](/Users/yaorong/workspace/moqcast/scripts/release/linux-target.sh:1)。后续 arm64 通过 Docker 编译时，容器内外都只需要传 `LINUX_TARGET=linux-arm64`，不需要重复维护另一套架构判断逻辑。

Linux 客户端统一构建入口在 [scripts/release/build-linux-client.sh](/Users/yaorong/workspace/moqcast/scripts/release/build-linux-client.sh:1)：

```bash
LINUX_TARGET=linux-x64 sh scripts/release/build-linux-client.sh
LINUX_TARGET=linux-arm64 sh scripts/release/build-linux-client.sh moqcast-linux-publish
```

这个脚本当前只统一目标架构、Rust target 和产物目录约定；真正的 arm64 sysroot、交叉工具链和 Docker 镜像选择，会在后续 Docker 构建方案里补齐。

## 当前范围

首个可运行切片是原生观看端：它通过 HTTPS 创建 Subscriber session，以 Rust `wtransport` 建立 WebTransport，再订阅当前 Web 发布端的 `camera/main/video` 和 `microphone/main/audio` track。媒体对象由 `moqcast-client` 解析，交给 GStreamer `appsrc` 解码播放。

```mermaid
flowchart LR
  App["moqcast-linux-watch\nCLI / 进程生命周期"] --> Client["moqcast-client\nSession + WebTransport + MQC1/MQC2"]
  Client --> Signal["Signaling\nPOST /v1/session"]
  Client --> Relay["Relay\nWebTransport / QUIC"]
  Relay --> Client
  Client --> Gst["GStreamer appsrc\nVP8 + Opus decode / render"]
```

已经实现：

- `crates/moqcast-client`：平台无关的创建 session、WebTransport 建连、兼容 `MQC1` / 默认 `MQC2` stream/datagram 编解码、发布/订阅对象收发。
- session 请求支持 `target_publisher_id`，Subscriber token 能绑定到要观看的发布者；旧 Web 请求可省略该字段，保持兼容。
- `apps/linux`：`moqcast-linux-watch`，接收 VP8 视频和 Opus 音频 object，以 GStreamer `appsrc` 保留 object/编码帧边界并播放。
- Opus payload 会解析当前私有 `MCA1` 小头，按每个 object 的 sample rate/channel 配置 `audio/x-opus` caps；音频 pipeline 的队列上限为 80ms，超出时丢弃旧数据以保护实时性。
- `moqcast-linux-publish`：由 TOML 配置文件驱动发布端。配置文件可定义视频采集节点、音频采集节点、编码类型、编码器节点、分辨率、帧率和码率；默认视频链路是 `v4l2src -> decodebin -> videoconvert -> vp8enc -> appsink`，默认音频链路是 `pulsesrc -> audioconvert -> audioresample -> opusenc -> appsink`。每个 encoded frame / packet 会映射成一个 MoqCast object。
- TLS 默认使用 Ubuntu 系统根证书；`--insecure` 仅供本地自签名 Relay 调试，公网禁止使用。

当前尚未实现：

- 独立 jitter buffer、跨音视频 pipeline 的统一 A/V 时钟、关键帧请求和重连状态机；当前是协议互通验证客户端，不是量产播放器。
- H.264 codec config（SPS/PPS/AVCC 与 Annex-B）协商仍然比较初级；嵌入式产品主线应转到硬件优先的 H.264 + Opus，VP8 仅用于先与 Web MVP 互通。

## Ubuntu 安装

以 Ubuntu 24.04/22.04 为目标。`amd64` 与 `arm64` 都需要同一组 GStreamer 基础开发包；差异主要在运行时插件可用性和编码性能：

```bash
sudo apt update
sudo apt install -y build-essential pkg-config libssl-dev \
  libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
  gstreamer1.0-tools gstreamer1.0-plugins-base \
  gstreamer1.0-plugins-good gstreamer1.0-plugins-bad
rustup toolchain install stable
```

`autovideosink` 由 GStreamer 根据 X11、Wayland 或 DRM/KMS 环境选择输出；纯 SSH 无图形环境需要后续指定 KMS 或应用侧渲染 sink。

## 本地运行

观看端也改成了配置文件驱动。默认配置文件在 [apps/linux/config/watch.toml](/Users/yaorong/workspace/moqcast/apps/linux/config/watch.toml:1)。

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

Linux 发布端现在优先通过配置文件描述媒体节点和编码参数。默认配置文件在 [apps/linux/config/publish.toml](/Users/yaorong/workspace/moqcast/apps/linux/config/publish.toml:1)。

最常改的字段：

- `video.source.factory` 和 `video.source.properties`：视频采集节点，例如 `v4l2src`、后续也可以换成板卡自带源节点。
- `audio.source.factory` 和 `audio.source.properties`：音频采集节点，例如 `pulsesrc`、`alsasrc`。
- `video.encoding.codec` / `audio.encoding.codec`：编码类型；当前视频支持 `vp8`、`h264`，音频支持 `opus`。
- `video.encoding.width` / `height` / `fps` / `bitrate_bps`：视频编码分辨率、帧率和码率。
- `video.encoding.encoder_factory` / `audio.encoding.encoder_factory`：显式指定编码器节点，便于切换到硬件编码器。

发布端会在媒体连接前校验信令响应中的 `allowed_video_profiles`；若配置的编码参数超过服务端策略上限，会直接拒绝发布，而不会在 Relay 侧静默降级。服务端上限见 [信令协议的 Profile 协商](../protocol/signaling.md#视频-profile-协商)。

启动时直接传配置文件：

```bash
cargo run -p moqcast-linux --bin moqcast-linux-publish -- \
  --config apps/linux/config/publish.toml
```

如果你只是要切换设备和编码参数，通常只需要复制一份配置文件再改 TOML，不需要改命令行或源码。

进程会输出 `publisher_id`，并通过房间 WebSocket 自动广播 track catalog，因此 Web Demo 的观看 track 列表会出现它。按 `Ctrl+C` 会结束 stream、撤销 track catalog 并关闭媒体连接。发布端会持续消费控制事件；`video.keyframe.request` 与 adaptation request 的实际编码器控制仍待补齐。

仅发布视频时，把配置文件里的 `audio.enabled` 改为 `false`。音频输入节点、设备选择、回声消除和 PipeWire portal 接入会在产品化阶段继续补齐。

公网真实证书场景：

```bash
cargo run -p moqcast-linux --bin moqcast-linux-watch -- \
  --config /path/to/watch-public.toml
```

这里的配置文件里应把 `session.signaling_url`、`tenant_id`、`room_id`、`publisher_id` 改成公网值。若公网入口把信令和 WebTransport 分到不同域名，信令响应中的 `endpoint` 仍是唯一的媒体目标，客户端不会自行猜测 Relay 地址。

## 公共层边界

| 层 | 责任 | 不负责 |
| --- | --- | --- |
| `moqcast-core` | 跨端领域模型、session/track/object 类型 | HTTP、QUIC、平台媒体 API |
| `moqcast-transport` | `MQC1` / `MQC2` object 与 stream frame 编解码 | socket 生命周期、编解码 |
| `moqcast-client` | signaling session、token URL、WebTransport、可靠 stream/datagram 选择 | GStreamer、Camera、MediaCodec、渲染 |
| `apps/linux` | CLI、GStreamer 管线、Linux 生命周期 | 重复实现 MoqCast 协议 |

Android 后续直接复用 `moqcast-client`，只替换外层为 Kotlin/JNI + CameraX/MediaCodec/AudioTrack；不要复制 token、媒体 object 和拥塞优先级逻辑。

## arm64 说明

当前代码路径没有 `target_arch = "x86_64"` 绑定；Rust 公共层、信令、WebTransport 和 GStreamer Rust binding 均按 Linux 通用方式接入。因此 arm64 适配的主要风险不在协议层，而在运行环境：

- `vp8enc`、`opusenc`、`v4l2src`、`pulsesrc`/`alsasrc` 是否在目标系统可用。
- 默认视频链路 `v4l2src -> decodebin -> videoconvert -> vp8enc -> appsink` 是否能在目标 arm64 CPU 预算内跑满。
- 默认音频源 `pulsesrc` 在部分嵌入式系统上可能不可用，届时应直接在配置文件里切到 `alsasrc` 或其他平台节点。
- `publish.toml` 默认使用 H.264 + Opus。未显式设置 `video.encoding.encoder_factory` 时，发布端按 `v4l2h264enc`、`vaapih264enc`、`nvh264enc`、`vtenc_h264`、`x264enc` 的顺序选择已安装 encoder；启动日志会输出最终选择。最后的 `x264enc` 仅是软件兜底。
- 插件存在不等于目标设备可实际编码：量产前应在目标机执行 `gst-inspect-1.0 v4l2h264enc vaapih264enc nvh264enc`，在 `publish.toml` 固定已验证的 factory，并采集发布端 CPU、端到端首帧、A/V 偏差和丢帧指标。若硬件驱动初始化失败，显式切换到 `x264enc`，不要依赖运行时静默降级。

建议在目标 arm64 主机上至少完成以下检查：

```bash
cargo check -p moqcast-linux --bin moqcast-linux-publish
gst-inspect-1.0 vp8enc
gst-inspect-1.0 opusenc
gst-inspect-1.0 v4l2src
gst-inspect-1.0 pulsesrc
gst-inspect-1.0 alsasrc
```

## 下一步顺序

1. 将 `video.keyframe.request` 映射为 GStreamer VP8 force-key-unit，并把 adaptation request 映射为 encoder bitrate/fps profile。
2. 增加接收端 jitter buffer、统一 A/V 时钟、网络切换重连和 QoE 上报。
3. 实现 H.264 + Opus 的标准化 codec config；锁定嵌入式 SoC/BSP 后，将 `v4l2src`/vendor encoder 替换为对应零拷贝管线。
