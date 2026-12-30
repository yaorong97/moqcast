# Linux CLI

[English](../../platforms/linux.md) · **简体中文** · [文档导航](../README.md)

本文说明 CLI 在 Linux 上的依赖、编译和采集设备适配。通用的发布、观看、配置、日志和 Web 互操作用法见 [MoqCast CLI](../../../apps/cli/README.zh-CN.md)。

Cargo 包名为 `moqcast-cli`，命令名为 `moqcast-publish` 和 `moqcast-watch`。macOS ARM64 构建方法见 [macOS 平台文档](macos.md)。

开发机默认构建 Ubuntu `amd64`，也支持使用 `/opt/sdk` 中的 Buildroot 工具链交叉构建 Linux `arm64` 客户端。

## 本地构建与媒体依赖

以 Ubuntu 24.04/22.04 `amd64` 为目标：

```bash
sudo apt update
sudo apt install -y build-essential pkg-config libssl-dev \
  libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
  gstreamer1.0-tools gstreamer1.0-plugins-base \
  gstreamer1.0-plugins-good gstreamer1.0-plugins-bad \
  gstreamer1.0-plugins-ugly gstreamer1.0-libav gstreamer1.0-pulseaudio
rustup toolchain install stable
rustup target add x86_64-unknown-linux-gnu
```

`autovideosink` 由 GStreamer 根据 X11、Wayland 或 DRM/KMS 环境选择输出；纯 SSH 无图形环境需要后续指定 KMS 或应用侧渲染 sink。

## 构建目标约定

客户端发行包默认使用 `linux-x64`，它映射到：

- Rust target triple
- `deb` 包架构名
- Docker `--platform`
- 产物目录 `target/<triple>/<profile>`

公共映射入口在 [scripts/release/linux-target.sh](../../../scripts/release/linux-target.sh)。`LINUX_TARGET` 仍可作为本地构建参数，但 CI 与 Release 不处理非 amd64 目标。

Linux 客户端统一构建入口在 [scripts/release/build-linux-cli.sh](../../../scripts/release/build-linux-cli.sh)，参数顺序为 `[x64|arm64] [release|debug] [bin ...]`。架构和构建模式都可省略；未设置相关环境变量时，默认构建 x64 Release，不自动检测宿主机架构：

```bash
sh scripts/release/build-linux-cli.sh
```

选择目标架构时将 `x64` 或 `arm64` 作为第一个参数；不传二进制参数时会构建观看端和发布端：

```bash
sh scripts/release/build-linux-cli.sh x64
sh scripts/release/build-linux-cli.sh arm64
sh scripts/release/build-linux-cli.sh arm64 moqcast-publish
```

可以指定多个二进制，脚本会合并为一次 Cargo 构建：

```bash
sh scripts/release/build-linux-cli.sh x64 release moqcast-publish moqcast-watch
```

架构参数后可指定 `release` 或 `debug`，也可以省略架构直接指定构建模式：

```bash
sh scripts/release/build-linux-cli.sh x64 debug
sh scripts/release/build-linux-cli.sh arm64 release moqcast-publish
sh scripts/release/build-linux-cli.sh debug
```

ARM64 构建前需要安装 Rust target；SDK 的 sysroot 中还需包含目标架构的 GStreamer 开发库和 pkg-config 元数据：

```bash
rustup target add aarch64-unknown-linux-gnu
```

ARM64 默认使用 `SDK_ROOT=/opt/sdk`。脚本支持工具链直接位于 SDK 根目录或其 `host/` 子目录的布局，使用 `aarch64-buildroot-linux-gnu-*` 工具及对应 sysroot。也可以指定 SDK 路径：

```bash
SDK_ROOT=/path/to/sdk sh scripts/release/build-linux-cli.sh arm64
```

架构和构建模式分别按以下优先级选择：命令行参数 → `LINUX_TARGET` / `PROFILE` 环境变量 → `x64` / `release`。例如，原有的环境变量调用方式仍然有效：

```bash
LINUX_TARGET=linux-x64 PROFILE=debug sh scripts/release/build-linux-cli.sh moqcast-watch
```

x64 和 ARM64 的 Rust target 分别是 `x86_64-unknown-linux-gnu`、`aarch64-unknown-linux-gnu`，产物位于 `target/<triple>/release` 或 `target/<triple>/debug`。`.deb` 打包与 GitHub Release 使用独立脚本，仍默认构建 `linux-x64`，不复用这里的 ARM64 SDK 设置。

## Ubuntu `.deb` 打包与发版

发布包包含观看端、发布端和示例配置。打包、安装、版本映射及 GitHub Release 流程见
[Linux CLI 部署](../deployment/linux-cli.md)。运行时依赖的 GStreamer 基础工具和
常用插件由包管理器安装；摄像头、音频和硬件编码设备可能需要额外的厂商插件。

## 采集设备与嵌入式配置

默认 [publish.toml](../../../apps/cli/config/publish.toml) 使用 `v4l2src` 读取 `/dev/video0`，音频使用 `pulsesrc`。可通过 `video.source.factory` / `properties`、`audio.source.factory` / `properties` 指定板卡源节点、PulseAudio 设备或 `alsasrc`。

默认视频链路为 `v4l2src -> decodebin -> videoconvert -> videorate -> encoder -> h264parse -> appsink`，其中 `h264parse` 只用于 H.264；音频链路为 `pulsesrc -> audioconvert -> audioresample -> opusenc -> appsink`。

硬件编码器和属性依赖目标设备及 BSP，使用 `gst-inspect-1.0 <encoder>` 确认节点、属性类型和单位，再设置 `video.encoding.encoder_factory` / `encoder_properties`。通用编码和拥塞控制能力见 [CLI 传输与自适应](../../../apps/cli/README.zh-CN.md#传输与自适应)。

RV1126B 相机测试使用独立的 [publish_rv1126b.toml](../../../apps/cli/config/publish_rv1126b.toml)，其中指定 `/dev/video12`、`mpph264enc` 及其编码属性，并关闭音频。相机上的采集设备、信令地址和证书校验设置按测试环境调整；运行时将编译产物和配置文件复制到相机，再执行：

```bash
./moqcast-publish --config ./publish_rv1126b.toml
```

`publish.toml` 保留通用配置；watch 共用同一个配置结构，按发布端填写 `session.publisher_id`、编码参数和音频开关，无需另建相机专用的 watch 配置。

音频输入节点、设备选择、回声消除和 PipeWire portal 接入仍需继续完善。

## 验证构建

在仓库根目录运行常规测试。第二条命令还会使用 GStreamer 测试源检查 Annex B 关键帧和分辨率切换。

```sh
cargo test --locked -p moqcast-cli
cargo test --locked -p moqcast-cli --bin moqcast-publish -- --ignored
```

## 弱网验证

CLI 与 Web 的基本互操作使用 [cli-web-smoke.sh](../../../tests/smoke/cli-web-smoke.sh)，运行方法见 [CLI Web 双向互测](../../../apps/cli/README.zh-CN.md#web-双向互测)。

Linux 上可用 [netem.sh](../../../tests/weak-network/netem.sh) 建立受控网络条件，并记录 QoE / telemetry、关键帧请求和重连次数。[linux-weak-network-e2e.sh](../../../tests/weak-network/linux-weak-network-e2e.sh) 依赖 Linux network namespace、`tc` 和 iptables，默认编排 Web 弱网测试；设置 `MOQCAST_WEAK_CLIENT=native` 可改用 CLI Publisher/Watcher。Native 默认使用 `fakesink`，验证接收连续性与新鲜度，实际解码和播放仍需单独验收。具体方法见 [延迟自动化](../testing/latency-automation.md)。
