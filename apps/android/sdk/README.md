# MoqCast Android SDK (首版)

这是 Android 原生 SDK 的发布/观看 API 外壳：Kotlin 负责生命周期和编码帧、媒体对象接口；Rust FFI 负责 session、WebSocket 信令、WebTransport/MOQT 和 Web/Linux 一致的传输策略。CameraX/MediaCodec 采集与渲染管线位于 `apps/android/app`。

## 当前 API

`MoqCastAndroidPublisher` 提供：

- `connect(config)`：通过 Rust SDK 创建并连接 publisher session。
- `sendVideo(ByteArray, timestampUs, durationUs, keyframe)`：发送一个 H.264/VP8 编码帧。
- `sendAudio(ByteArray, timestampUs, durationUs)`：发送一个 Opus 编码包，Rust 层自动添加 MCA1 音频封装。
- `close()`：结束发布、撤销 track catalog 并关闭信令。

`MoqCastAndroidSubscriber` 提供：

- `connect(SubscriberConfig)`：连接指定房间和发布者。
- `next()`：阻塞等待下一个 `MediaObject`（`kind=1` 视频、`kind=2` MCA1 封装音频）。
- `close()`：关闭订阅会话。

Kotlin 层必须在编码器输出线程或专用协程调用 `sendVideo`，不要在 UI 线程阻塞。

## native 构建

```bash
cargo build -p moqcast-android-ffi --target aarch64-linux-android
```

将生成的 `libmoqcast_android_ffi.so` 放入 SDK 的 `src/main/jniLibs/<abi>/`。应用工程位于仓库根目录的 `apps/android`，通过 Gradle project dependency 引用本 SDK。Android 专属绑定与应用放在同一平台目录，公共 Rust 能力仍由 `crates/moqcast-client` 提供。CameraX/MediaCodec 发布和 MediaCodec/AudioTrack 观看管线已接入示例 App，真实设备互操作与长稳仍待验收。构建工具链和验收边界见 [Android 客户端文档](../../../docs/platforms/android.md)。
