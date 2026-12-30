# macOS ARM64 CLI

[English](../../platforms/macos.md) · **简体中文** · [文档导航](../README.md)

首版仅面向 Apple Silicon，复用现有 Rust SDK 和 GStreamer 媒体管线。代码、配置和本地构建入口已接入，暂不接入 macOS CI。不包含 Intel Mac、Windows、屏幕采集、系统音频采集、媒体运行库打包及签名公证。

## 依赖与构建

使用原生 ARM64 终端，准备 Xcode Command Line Tools、Rust >= 1.88 和 GStreamer >= 1.22：

```bash
xcode-select --install
brew install pkg-config gstreamer
rustup target add aarch64-apple-darwin
sh scripts/release/build-macos-cli.sh debug
```

脚本参数为 `[release|debug] [bin ...]`，默认构建两个命令的 Release 版本；也可以仅构建 `moqcast-publish` 或 `moqcast-watch`。产物位于 `target/aarch64-apple-darwin/<profile>/`。此版本动态依赖外部安装的 GStreamer，不能只复制两个二进制到干净机器使用。

也可以从 [GStreamer 官网](https://gstreamer.freedesktop.org/download/)安装同版本的 macOS Universal 运行库和开发库。使用官方 SDK 时，直接使用 Cargo 编译、运行或测试前，从仓库根目录加载环境脚本（每个新终端执行一次）：

```bash
source ./macos-env.sh
pkg-config --modversion gstreamer-1.0 gstreamer-app-1.0
cargo build --locked -p moqcast-cli
```

`macos-env.sh` 只负责官方 SDK：检查平台和开发库目录，将 SDK 的工具和库元数据路径加入当前环境，重复加载不会重复添加路径。默认目录为 `/Library/Frameworks/GStreamer.framework/Versions/1.0`；自定义位置时先执行 `export GSTREAMER_ROOT="/path/to/GStreamer"`。使用 Homebrew 无需加载它，依赖版本由 Cargo 检查。macOS 构建脚本会优先使用已能找到的 GStreamer，必要时加载官方 SDK 环境；Linux 构建不使用此脚本。

构建时会写入 GStreamer 动态库目录作为运行时搜索路径，包括测试程序，无需设置 `DYLD_LIBRARY_PATH`。选择一种 GStreamer 发行方式使用，不要混用 Homebrew 与官方 SDK 的库，也不要混用 Intel 与 ARM64 库。

确认所需插件：

```bash
for plugin in avfvideosrc osxaudiosrc x264enc h264parse opusenc avdec_h264 opusdec autovideosink osxaudiosink; do
  gst-inspect-1.0 "$plugin" >/dev/null || break
done
```

## 发布与观看

从仓库根目录运行时，Mac 会自动选择 `_macos.toml` 配置。先按 [CLI 指南](../../../apps/cli/README.zh-CN.md#准备本地配置)准备本地副本并检查证书设置，再按需运行以下命令。

```bash
cargo run --locked -p moqcast-cli --bin moqcast-publish -- --config .local/cli/publish.toml
cargo run --locked -p moqcast-cli --bin moqcast-watch -- --config .local/cli/watch.toml
```

先按运行环境修改信令 URL、房间和租户；观看配置还需填写实际 `session.publisher_id`。相机使用 `avfvideosrc`，麦克风使用 `osxaudiosrc`，音频输出使用 `osxaudiosink`。默认打开系统默认输入设备；外接设备的选择属性以本机 `gst-inspect-1.0` 为准。

发布程序内嵌相机及麦克风用途说明。首次使用时允许 macOS 的权限请求；拒绝后在“系统设置 → 隐私与安全性 → 相机 / 麦克风”中检查 CLI 或启动它的终端宿主权限，并重启进程。具体权限归属需在所用终端及系统版本上验收。无需摄像头或麦克风权限即可运行 `--help`；发布配置中设置 `audio.enabled = false` 可关闭音频。

GStreamer >= 1.22 的 `macos_main` 保持 Cocoa 事件循环在进程主线程，Tokio 应用运行在它启动的工作线程。Ctrl+C 仍通过原有公共退出逻辑停止媒体管线并释放会话。

## 编码选择

默认显式使用 `x264enc` 和 `avdec_h264`，优先验证与 Linux/Web 的互通，并沿用软件编码器动态码率和 FPS 控制。

将发布配置的 `video.encoding.encoder_factory` 改为 `vtenc_h264` 可试用 VideoToolbox。该节点可能使用硬件或软件实现；需要强制硬件时，先确认本机有 `vtenc_h264_hw` 再显式选择。CLI 为这两个节点设置初始码率、关键帧间隔、实时模式并关闭帧重排；用户的 `encoder_properties` 最后应用，可覆盖这些默认值。编码前可通过 `videorate` 限制帧率。只有插件的整数 `bitrate` 属性允许在播放时写入，才能动态调整 VideoToolbox 码率。动态分辨率调整适用于 `x264enc`。

H.264 发布管线在 `h264parse` 后强制输出 Annex-B、AU 对齐，并在关键帧附带 SPS/PPS，避免 VideoToolbox 的 AVC 输出直接进入现有媒体对象协议。

## 验证

安装媒体依赖后执行：

```bash
cargo clippy --locked -p moqcast-cli --all-targets -- -D warnings
cargo test --locked -p moqcast-cli
cargo test --locked -p moqcast-cli --bin moqcast-publish synthetic_capture_emits_annex_b_keyframes -- --ignored
cargo test --locked -p moqcast-cli --bin moqcast-publish videotoolbox_encoder_initializes_for_realtime_h264 -- --ignored
```

测试画面用例无需相机、麦克风或服务器，检查实际采集/编码管线的 Annex-B 关键帧及 SPS/PPS；VideoToolbox 用例只检查初始化参数，不启动硬件编码。macOS 当前只做本地验证，修改共用 CLI 或升级媒体依赖后应重跑上述检查及两个命令的 `--help`；这些检查不能替代真实设备及窗口验收。

手动互通复用以下脚本，Mac 会自动选择 Mac 配置：

```bash
PUBLISH_CONFIG=.local/cli/publish.toml sh tests/smoke/cli-web-smoke.sh publish-web
WATCH_CONFIG=.local/cli/watch.toml sh tests/smoke/cli-web-smoke.sh watch-web
```

实机验收至少包括：Mac 发布 → Web/Linux 观看、Web/Linux 发布 → Mac 观看、音视频同时播放、晚加入与关键帧请求、断线重连、Ctrl+C 退出，以及首次授权/拒绝授权的反馈。VideoToolbox 需另做同样验证，并观察实际延迟和码率。

平台依据：[GStreamer 主线程入口](https://gstreamer.freedesktop.org/releases/1.22/)、[AVFoundation 视频源](https://gstreamer.freedesktop.org/documentation/applemedia/avfvideosrc.html)、[VideoToolbox H.264 编码器](https://gstreamer.freedesktop.org/documentation/applemedia/vtenc_h264.html)、[Apple 媒体权限](https://developer.apple.com/documentation/bundleresources/requesting-authorization-for-media-capture-on-macos)。
