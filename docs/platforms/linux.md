# Linux 原生客户端

最后更新：2026-09-18。

本文定义 MoqCast 第一个 Linux 原生客户端落地。它不是把 Web Demo 包进桌面壳，而是验证 Rust 公共客户端层可由 Linux、Android 等原生端复用。

当前验证与发布环境为 Ubuntu 22.04/24.04 `amd64`。客户端安装包只构建和发布 `amd64`；没有维护 arm64 的交叉编译、打包或实机验证流程。

## 构建目标约定

客户端发行包默认使用 `linux-x64`，它映射到：

- Rust target triple
- `deb` 包架构名
- Docker `--platform`
- 产物目录 `target/<triple>/<profile>`

公共映射入口在 [scripts/release/linux-target.sh](../../scripts/release/linux-target.sh)。`LINUX_TARGET` 仍可作为本地构建参数，但 CI 与 Release 不处理非 amd64 目标。

Linux 客户端统一构建入口在 [scripts/release/build-linux-client.sh](../../scripts/release/build-linux-client.sh)：

```bash
LINUX_TARGET=linux-x64 sh scripts/release/build-linux-client.sh
```

GitHub Actions 和 `.deb` 打包默认固定使用 `linux-x64`，不维护额外平台的构建环境。

## Ubuntu `.deb` 打包与发版

原生客户端可打成一个包含观看端和发布端的 Ubuntu `.deb`：

```bash
sudo apt install -y pkg-config libssl-dev libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev
# 安装 nfpm 后：
LINUX_TARGET=linux-x64 sh scripts/release/build-linux-client-deb.sh
```

产物为 `artifacts/packages/linux-client/out/moqcast-linux-client_<version>_amd64.deb`，安装后包含：

- `/usr/bin/moqcast-linux-watch`
- `/usr/bin/moqcast-linux-publish`
- `/etc/moqcast/linux/{watch,publish}.toml.example`

运行时依赖的 GStreamer 基础工具和常用插件由包管理器自动安装；根据摄像头、音频和硬件编码能力，目标主机仍可能需要额外安装厂商插件。

推送与根 `Cargo.toml` 版本匹配的 `v*` tag 时，[Release Ubuntu client](../../.github/workflows/release.yml) 会在 Ubuntu 24.04 构建 amd64 包，并将它上传到 GitHub Release。

### 版本映射

根目录 [Cargo.toml](../../Cargo.toml) 中的 `workspace.package.version` 是所有发布物的唯一版本来源；各 crate 通过 `version.workspace = true` 继承此值。发布流程会校验 Git tag 必须为 `v<该版本>`，不接受手动指定的不同版本。

| Cargo 版本 | Git tag / GitHub Release | Debian 包版本与文件名 | GHCR 镜像 tag |
| --- | --- | --- | --- |
| `0.2.0` | `v0.2.0` | `0.2.0` / `moqcast-linux-client_0.2.0_amd64.deb` | `0.2.0` |
| `0.2.0-rc.1` | `v0.2.0-rc.1` | `0.2.0~rc.1` / `moqcast-linux-client_0.2.0~rc.1_amd64.deb` | `0.2.0-rc.1` |

其中 Debian 使用 `~` 表示预发布版本，确保 `0.2.0~rc.1` 会被包管理器正确判定为低于正式版 `0.2.0`。

手动发版流程：

1. 在 GitHub Actions 里手动运行 [Create release tag](../../.github/workflows/create-release-tag.yml)，选择 `patch`、`minor` 或 `major`。
2. 或者本地运行 `sh scripts/release/create-release-tag.sh patch --push`。
3. 两种入口都会在 `main` 上递增根 `Cargo.toml` 的 `workspace.package.version`，更新 `Cargo.lock`，提交 `chore(release): v<version>`，然后推送同名 tag。
4. Tag workflow 自动校验 tag、发布同版本 GHCR 镜像，并将 amd64 `.deb` 附加到 GitHub Release。

## 当前范围

当前包含原生观看端和发布端：两者通过 HTTPS 创建 session，以 Rust `wtransport`
建立 WebTransport/MOQT；媒体对象由 `moqcast-client` 处理，GStreamer 负责采集、
编码、解码和播放。

```mermaid
flowchart LR
  App["moqcast-linux-watch\nCLI / 进程生命周期"] --> Client["moqcast-client\nSession + WebTransport + MOQT"]
  Client --> Signal["Signaling\nPOST /v1/session"]
  Client --> Relay["Relay\nWebTransport / QUIC"]
  Relay --> Client
  Client --> Gst["GStreamer appsrc\nVP8 + Opus decode / render"]
```

已经实现：

- `crates/moqcast-client`：平台无关的创建 session、WebTransport 建连、MOQT request/subgroup 编解码、发布/订阅对象收发。
- session 请求支持 `target_publisher_id`，Subscriber token 能绑定到要观看的发布者；旧 Web 请求可省略该字段，保持兼容。
- `apps/linux`：`moqcast-linux-watch`，接收 VP8/H.264 视频和 Opus 音频 object，以 GStreamer `appsrc` 保留 object/编码帧边界并播放。
- Opus payload 会解析当前私有 `MCA1` 小头，按每个 object 的 sample rate/channel 配置 `audio/x-opus` caps；音频 pipeline 的队列上限为 80ms，超出时丢弃旧数据以保护实时性。
- `moqcast-linux-publish`：由 TOML 配置文件驱动发布端。配置文件可定义视频采集节点、音频采集节点、编码类型、编码器节点、分辨率、帧率和码率；默认视频链路是 `v4l2src -> decodebin -> videoconvert -> vp8enc -> appsink`，默认音频链路是 `pulsesrc -> audioconvert -> audioresample -> opusenc -> appsink`。每个 encoded frame / packet 会映射成一个 MoqCast object。发布端读取 SDK 的公共拥塞决策，并对 `vp8enc`/`x264enc` 动态调整码率。
- Publisher 的配置解析、GStreamer capture/encoder 和 telemetry 聚合分别位于 `apps/linux/src/bin/publish/{config,capture,metrics}.rs`；Watcher 的配置和 QoE 聚合对应位于 `apps/linux/src/bin/watch/{config,metrics}.rs`。两个入口保留连接生命周期与媒体发送/接收编排，平台管线仍属于 Linux shell，不下沉到传输 SDK。
- Linux 发布端将采集队列中的真实 pending objects/bytes 上报给 SDK telemetry；VP8/H.264 软件链路支持通过 `videorate` 动态限制 FPS，并动态调整编码码率。profile 热重协商需要 caps 重协商，当前能力声明为 unsupported。
- TLS 默认使用 Ubuntu 系统根证书；`--insecure` 仅供本地自签名 Relay 调试，公网禁止使用。

当前能力与限制：

- watch 使用 SDK 的有界媒体重排缓冲，音视频 appsrc 采用同一 capture timestamp 原点；当缺关键帧或 appsrc 拒绝视频对象，会按 800ms 限频向发布端请求关键帧。
- watch 每 2 秒、publish 每 10 秒通过 SDK 上报与 Web 同语义的 QoE / telemetry。GStreamer 插件并没有统一的跨硬件“真实 paint/decode”计数接口，因此 Linux 当前的 decode/paint fps 是成功送入 appsrc 的保守近似值，不能和浏览器的 WebCodecs 指标做逐帧等同解释。
- 两个 CLI 在信令或 WebTransport 断开后会重建 session：首次 1 秒、指数退避且最多 10 秒。重新连接时保持 GStreamer 采集 / 播放管线，不伪造平台设备重启。
- H.264 codec config（SPS/PPS/AVCC 与 Annex-B）协商仍然比较初级；嵌入式产品主线应转到硬件优先的 H.264 + Opus，VP8 仅用于先与 Web MVP 互通。

## Ubuntu 安装

以 Ubuntu 24.04/22.04 `amd64` 为目标：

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

最常改的字段：

- `video.source.factory` 和 `video.source.properties`：视频采集节点，例如 `v4l2src`、后续也可以换成板卡自带源节点。
- `audio.source.factory` 和 `audio.source.properties`：音频采集节点，例如 `pulsesrc`、`alsasrc`。
- `video.encoding.codec` / `audio.encoding.codec`：编码类型；当前视频支持 `vp8`、`h264`，音频支持 `opus`。
- `video.encoding.width` / `height` / `fps` / `bitrate_bps`：视频编码分辨率、帧率和码率。
- `video.encoding.encoder_factory` / `audio.encoding.encoder_factory`：显式指定编码器节点，便于切换到硬件编码器。
- `transport.video_delta_mode`：视频 delta object 的传输实验开关。默认 `stream_first`，与 Web Demo 默认策略对齐；设为 `datagram_first` 可做公网对照实验。音频 packet 仍由 SDK 优先走 datagram，视频关键帧仍走可靠 stream。

发布端会在媒体连接前校验信令响应中的 `allowed_video_profiles`；若配置的编码参数超过服务端策略上限，会直接拒绝发布，而不会在 Relay 侧静默降级。服务端上限见 [信令协议的 Profile 协商](../protocol/signaling.md#视频-profile-协商)。

启动时直接传配置文件：

```bash
cargo run -p moqcast-linux --bin moqcast-linux-publish -- \
  --config apps/linux/config/publish.toml
```

如果你只是要切换设备和编码参数，通常只需要复制一份配置文件再改 TOML，不需要改命令行或源码。

## Web 双向互测

在已启动 Signaling、Relay 与 Web Demo 的机器上，脚本只启动 Linux CLI，不会访问摄像头或修改网络：

```bash
# 把 watch.toml 的 session.publisher_id 改成 Web Demo 显示的发布者 ID。
sh scripts/test/linux-web-smoke.sh watch-web

# 终端打印 Linux publisher_id 后，在 Web Demo 中选择它并订阅。
sh scripts/test/linux-web-smoke.sh publish-web
```

可用 `WATCH_CONFIG=/path/watch.toml` 或 `PUBLISH_CONFIG=/path/publish.toml` 替换配置。弱网测试前使用现有 `scripts/test/netem.sh` 建立受控网络条件，并记录 QoE / telemetry 输出、关键帧请求和重连次数。

进程会输出 `publisher_id`，并通过房间 WebSocket 自动广播 track catalog，因此 Web Demo 的观看 track 列表会出现它。按 `Ctrl+C` 会结束 stream、撤销 track catalog 并关闭媒体连接。发布端会通过 SDK 解析 `video.keyframe.request` 与 `publisher.adaptation.request`，并向 GStreamer encoder 发送 force-key-unit 事件。本地 QUIC RTT、窗口丢包、cwnd、congestion event、写入 p95 和 object age 会进入公共策略；Quinn 未公开 ACK goodput、pacing/PTO 时 SDK 保持字段 unavailable。`rate_control.mode = "shadow"` 只输出 SDK 速率建议，`"enforced"` 会在公共策略与服务端 adaptation request 的保守上限之外，再应用建议码率上限。当前软件 `vp8enc`/`x264enc` 会动态调整码率，硬件 encoder 因属性不统一暂不写入未知属性；跨 encoder 的帧率/profile 重配仍待补齐。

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
| `moqcast-transport` | MOQT request、subgroup 与 application payload 编解码 | socket 生命周期、编解码 |
| `moqcast-client` | signaling session、token URL、WebTransport、可靠 stream/datagram 选择、Publisher 控制事件解析 | GStreamer、Camera、MediaCodec、渲染、平台编码器重配 |
| `apps/linux` | CLI、GStreamer 管线、Linux 生命周期 | 重复实现 MoqCast 协议 |

Android 首版已经复用 `moqcast-client`，外层使用 Kotlin/JNI + CameraX/MediaCodec/AudioTrack；不要复制 token、媒体 object、stream/datagram 选择和 signaling 控制事件解析逻辑。

## 下一步顺序

1. 在软件和目标硬件 encoder 上验证 force-key-unit，并把公共 bitrate 决策扩展为各 encoder 的 fps/profile 重配。
2. 用实机长稳和弱网样本校准现有重排 buffer、A/V 时钟、退避重连和 QoE 指标。
3. 完善 H.264 SPS/PPS、AVCC/Annex-B 约定；锁定嵌入式 SoC/BSP 后，将 `v4l2src`/vendor encoder 替换为对应零拷贝管线。
