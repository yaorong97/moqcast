# x86 Ubuntu 原生客户端

最后更新：2026-07-26。

本文定义 MoqCast 第一个原生客户端落地：x86_64 Ubuntu。它不是把 Web Demo 包进桌面壳，而是验证 Rust 公共客户端层可由 Linux、Android 等原生端复用。

## 当前范围

首个可运行切片是原生观看端：它通过 HTTPS 创建 Subscriber session，以 Rust `wtransport` 建立 WebTransport，再订阅当前 Web 发布端的 `camera/main/video` 和 `microphone/main/audio` track。媒体对象由 `moqcast-client` 解析，交给 GStreamer `appsrc` 解码播放。

```mermaid
flowchart LR
  App["moqcast-linux-watch\nCLI / 进程生命周期"] --> Client["moqcast-client\nSession + WebTransport + MQC1"]
  Client --> Signal["Signaling\nPOST /v1/session"]
  Client --> Relay["Relay\nWebTransport / QUIC"]
  Relay --> Client
  Client --> Gst["GStreamer appsrc\nVP8 + Opus decode / render"]
```

已经实现：

- `crates/moqcast-client`：平台无关的创建 session、WebTransport 建连、`MQC1` stream/datagram 编解码、发布/订阅对象收发。
- session 请求支持 `target_publisher_id`，Subscriber token 能绑定到要观看的发布者；旧 Web 请求可省略该字段，保持兼容。
- `apps/linux-x86`：`moqcast-linux-watch`，接收 VP8 视频和 Opus 音频 object，以 GStreamer `appsrc` 保留 object/编码帧边界并播放。
- Opus payload 会解析当前私有 `MCA1` 小头，按每个 object 的 sample rate/channel 配置 `audio/x-opus` caps；音频 pipeline 的队列上限为 80ms，超出时丢弃旧数据以保护实时性。
- `moqcast-linux-publish`：V4L2 摄像头通过 `v4l2src -> vp8enc -> appsink` 采集和编码，麦克风通过 `autoaudiosrc -> opusenc -> appsink` 采集和编码；两条轨进入同一个有界发送队列。每个 VP8 encoded frame 映射成一个 MoqCast video object，关键帧开启新的 group，delta frame 优先走 datagram；每个 Opus packet 会封装为与 Web 一致的 `MCA1` 音频 object。
- TLS 默认使用 Ubuntu 系统根证书；`--insecure` 仅供本地自签名 Relay 调试，公网禁止使用。

当前尚未实现：

- Linux 摄像头/麦克风采集和发布。下一步应采用 GStreamer Rust bindings，通过 `v4l2src` / PipeWire、硬件优先 H.264/VP8 encoder 取得保留时间戳的 encoded frame，再调用 `Publisher::send`。
- 独立 jitter buffer、跨音视频 pipeline 的统一 A/V 时钟、关键帧请求和重连状态机；当前是协议互通验证客户端，不是量产播放器。
- H.264 codec config（SPS/PPS/AVCC 与 Annex-B）协商。嵌入式产品主线应转到 H.264 + Opus，VP8 仅用于先与 Web MVP 互通。

## Ubuntu 安装

以 Ubuntu 24.04/22.04 为目标：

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

先启动已有的 Signaling、Relay 与 Web 发布端。发布端的 `publisher_id` 在 Web Demo 的 track catalog 或日志中可见。

```bash
cargo run -p moqcast-linux-x86 --bin moqcast-linux-watch -- \
  --publisher-id web_abc123 \
  --insecure
```

只验证视频时增加 `--no-audio`。

## 本地发布

Linux 发布端使用 V4L2 摄像头和 GStreamer `vp8enc` 发布视频，默认也采集麦克风并使用 `opusenc` 发布音频，用于与 Web MVP 的 VP8/Opus 路径直接互通：

```bash
cargo run -p moqcast-linux-x86 --bin moqcast-linux-publish -- \
  --device /dev/video0 \
  --user-id linux_camera_01 \
  --width 1280 --height 720 --fps 30 --bitrate-bps 1000000 \
  --insecure
```

进程会输出 `publisher_id`，并通过房间 WebSocket 自动广播 track catalog，因此 Web Demo 的观看 track 列表会出现它。按 `Ctrl+C` 会结束 stream、撤销 track catalog 并关闭媒体连接。发布端会持续消费控制事件；`video.keyframe.request` 与 adaptation request 的实际编码器控制仍待补齐。

仅发布视频时增加 `--no-audio`。音频输入由 `autoaudiosrc` 选择系统默认设备；设备选择、回声消除和 PipeWire portal 接入会在产品化阶段独立补齐。

公网真实证书场景：

```bash
cargo run -p moqcast-linux-x86 --bin moqcast-linux-watch -- \
  --signaling-url https://signal.example.com/ \
  --tenant-id demo \
  --room-id live_123 \
  --publisher-id camera_01
```

这里的 `--signaling-url` 目前需要能够访问 `POST /v1/session`。若公网入口把信令和 WebTransport 分到不同域名，信令响应中的 `endpoint` 仍是唯一的媒体目标，客户端不会自行猜测 Relay 地址。

## 公共层边界

| 层 | 责任 | 不负责 |
| --- | --- | --- |
| `moqcast-core` | 跨端领域模型、session/track/object 类型 | HTTP、QUIC、平台媒体 API |
| `moqcast-transport` | `MQC1` object 与 stream frame 编解码 | socket 生命周期、编解码 |
| `moqcast-client` | signaling session、token URL、WebTransport、可靠 stream/datagram 选择 | GStreamer、Camera、MediaCodec、渲染 |
| `apps/linux-x86` | CLI、GStreamer 管线、Linux 生命周期 | 重复实现 MoqCast 协议 |

Android 后续直接复用 `moqcast-client`，只替换外层为 Kotlin/JNI + CameraX/MediaCodec/AudioTrack；不要复制 token、媒体 object 和拥塞优先级逻辑。

## 下一步顺序

1. 将 `video.keyframe.request` 映射为 GStreamer VP8 force-key-unit，并把 adaptation request 映射为 encoder bitrate/fps profile。
2. 增加接收端 jitter buffer、统一 A/V 时钟、网络切换重连和 QoE 上报。
3. 实现 H.264 + Opus 的标准化 codec config；锁定嵌入式 SoC/BSP 后，将 `v4l2src`/vendor encoder 替换为对应零拷贝管线。
