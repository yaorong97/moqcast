# MoqCast CLI

[English](README.md) · **简体中文** · [文档导航](../../docs/zh-CN/README.md)

`moqcast-cli` 提供 `moqcast-publish` 和 `moqcast-watch` 两个原生命令行客户端，使用 Rust 客户端 SDK 和 GStreamer 完成发布与观看。

当前接入 Linux 和 macOS ARM64（Apple Silicon），两端均使用 GStreamer。macOS 首版默认使用软件 H.264 编解码，VideoToolbox 编码可选；暂不支持 Intel Mac 和 Windows。平台依赖、编译和设备适配见 [Linux 平台文档](../../docs/zh-CN/platforms/linux.md)与 [macOS 平台文档](../../docs/zh-CN/platforms/macos.md)，`.deb` 打包和安装见 [Linux CLI 部署](../../docs/zh-CN/deployment/linux-cli.md)。

不传 `--config` 时，命令从当前工作目录下的 `apps/cli/config/` 读取配置。Linux 使用 [publish.toml](config/publish.toml) 和 [watch.toml](config/watch.toml)，macOS 使用 [publish_macos.toml](config/publish_macos.toml) 和 [watch_macos.toml](config/watch_macos.toml)。下面的源码示例从仓库根目录运行。安装包用户请按[安装指南](../../docs/zh-CN/deployment/linux-cli.md#配置与运行)指定自己的配置文件。

## 准备本地配置

先启动[本地服务](../../docs/zh-CN/deployment/server.md#本地部署测试)。无论从哪个方向测试，都先在仓库根目录复制当前平台的配置。命令会保留 `.local/cli/` 中已有的文件。

```sh
mkdir -p .local/cli
suffix=
if [ "$(uname -s)" = Darwin ]; then suffix=_macos; fi
cp -n "apps/cli/config/watch${suffix}.toml" .local/cli/watch.toml
cp -n "apps/cli/config/publish${suffix}.toml" .local/cli/publish.toml
```

**仅限本机自签证书测试。** 浏览器通过 Signaling 获取证书指纹，CLI 默认使用系统信任。测试本机生成的自签证书时，在每份要使用的本地配置副本的 `[session]` 中设置 `insecure = true`，跳过媒体证书校验。使用受信任的证书或公网服务时保留 `false`。

## 观看浏览器发布的流

1. 按[快速开始](../../README.zh-CN.md#快速开始)在 Web Demo 中以 `web_publisher` 发布并保持推流。
2. 编辑 `.local/cli/watch.toml` 的 `[session]`，把 `publisher_id` 从 `web_abc123` 改为 `web_publisher`，保持租户 `demo` 和房间 `live_123` 一致。
3. 启动观看端，检查画面和声音。按 Ctrl+C 退出。

```sh
cargo run --locked -p moqcast-cli --bin moqcast-watch -- --config .local/cli/watch.toml
```

## 发布到浏览器

如果 Web Demo 仍在发布，先点击 **Release devices** 释放设备。检查[本地副本](#准备本地配置) `.local/cli/publish.toml` 中的摄像头和麦克风设置。仅发布视频时在 `[audio]` 中设置 `enabled = false`。

```sh
cargo run --locked -p moqcast-cli --bin moqcast-publish -- --config .local/cli/publish.toml
```

另开窗口进入 [Web Demo](http://127.0.0.1:5173)，在 **Stream settings** 中将 **Target publisher ID** 设为 `linux_camera` 或 `macos_camera`，与发布配置的 `session.user_id` 一致。点击 **Save**，再点击 **Watch**。

## 观看配置

最常改的字段：

- `session.publisher_id`：要观看的发布者 ID。
- `video.track` / `audio.track`：订阅的 track 名称。
- `video.codec` / `audio.codec`：观看端期望的编码类型。
- `video.decoder_factory` / `audio.decoder_factory`：显式指定解码器节点。
- `video.sink.factory` / `audio.sink.factory`：播放输出节点，例如 `autovideosink`、`autoaudiosink`；可用节点取决于平台。

## 发布配置

跨设备运行时，`session.signaling_url` 应指向客户端能够访问的 Signaling 地址；信令返回的媒体 `endpoint` 也必须能从相机、开发机或浏览器所在环境访问。客户端直接使用信令返回的媒体地址。

最常改的字段：

- `video.source.factory` 和 `video.source.properties`：视频采集节点及其属性，按平台和设备选择。
- `audio.source.factory` 和 `audio.source.properties`：音频采集节点及其属性，按平台和设备选择。
- `video.encoding.codec` / `audio.encoding.codec`：编码类型；视频使用 `h264`，音频使用 `opus`。
- `video.encoding.width` 和 `height` 共同指定摄像头的采集分辨率和编码分辨率上限。
- `video.encoding.fps` 和 `bitrate_bps` 分别设置视频帧率和码率。
- `video.encoding.encoder_factory` / `audio.encoding.encoder_factory`：显式指定编码器节点，便于切换到硬件编码器。
- `video.encoding.encoder_properties` / `audio.encoding.encoder_properties`：传给所选 GStreamer 编码器的属性，适用于所有架构；具体属性名、类型和单位以目标设备上的 `gst-inspect-1.0 <encoder>` 为准。

发布端会在媒体连接前校验信令响应中的 `allowed_video_profiles`；若配置的编码参数超过服务端策略上限，会直接拒绝发布，而不会在 Relay 侧静默降级。服务端上限见 [信令协议的 Profile 协商](../../docs/zh-CN/protocol/signaling.md#视频-profile-协商)。

Linux 采集设备和 RV1126B 配置见 [Linux 平台文档](../../docs/zh-CN/platforms/linux.md#采集设备与嵌入式配置)。

## 日志与退出

客户端默认只输出错误和重连信息，正常的媒体收发、编码器状态和播放状态使用
`debug` 级别记录。排查媒体链路时可显式开启：

```bash
RUST_LOG=moqcast_cli=debug,moqcast_publish=debug cargo run -p moqcast-cli --bin moqcast-publish -- \
  --config .local/cli/publish.toml
```

两端共用 `moqcast-base` 的 `shutdown` 功能监听 `Ctrl+C`，退出信号会持久保存，供不同等待点重复检查。建连、媒体收发、报告发送、会话关闭及重连退避中的异步等待均可被中断；CLI 负责停止本地媒体管线并释放会话，不等待完整的媒体 FIN 或信令关闭排空。

如果你只是要切换设备和编码参数，通常只需要复制一份配置文件再改 TOML，不需要改命令行或源码。

## Web 双向互测

在已启动 Signaling、Relay 与 Web Demo 的机器上，脚本按模式启动 CLI；`publish-web` 会使用配置中的采集设备，不修改网络设置：

```sh
WATCH_CONFIG=.local/cli/watch.toml sh tests/smoke/cli-web-smoke.sh watch-web
```

```sh
PUBLISH_CONFIG=.local/cli/publish.toml RUST_LOG=moqcast_cli=debug,moqcast_publish=debug \
  sh tests/smoke/cli-web-smoke.sh publish-web
```

可用 `WATCH_CONFIG=/path/watch.toml` 或 `PUBLISH_CONFIG=/path/publish.toml` 替换配置。Linux 弱网验证见 [Linux 平台文档](../../docs/zh-CN/platforms/linux.md#弱网验证)。

发布端连接成功后通过信令广播轨道信息。若观看端没有画面，先检查发布者 ID、租户、房间和视频轨道，再检查 H.264 解码器与显示设备。只有画面没有声音时，检查两端音频开关、音频轨道、Opus 插件和输出设备。

## 传输与自适应

- 视频关键帧使用可靠流，音频优先使用数据报。视频帧间预测帧默认使用 `stream_first`，可将 `transport.video_delta_mode` 改成 `datagram_first` 做对照测试。超出数据报上限的媒体对象会回退到流。
- `rate_control.mode` 默认为 `enforced`，发布端根据速率建议和服务端反馈调整编码参数。`shadow` 只计算和记录建议，`off` 关闭速率估算。这两种模式仍接收反馈，但不会自动调整编码器。
- 发布端通过 `videorate` 在编码前限帧。`x264enc` 支持动态调整码率和分辨率。硬件编码器的码率调整取决于插件属性是否允许在播放时写入。
- 每个 H.264 对象包含一个 Annex B 访问单元，关键帧携带 SPS/PPS。观看端使用有界缓冲区重排对象，解码出现缺口时请求新关键帧。

## 公网连接

公网使用受信任的 HTTPS 地址，保持 `session.insecure = false`。启用[会话创建鉴权](../../docs/zh-CN/deployment/server.md#会话创建)后，网关需要认证客户端并注入身份头。服务端密钥不要写入客户端配置。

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
