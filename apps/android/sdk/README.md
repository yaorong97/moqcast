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
- `next()`：在工作线程阻塞等待下一个 `MediaObject`（`kind=1` 视频、`kind=2` MCA1 封装音频），取消后返回 null。
- `requestKeyframe()`：发送关键帧请求；当前 native 实现与 `next()` 串行，不能保证在阻塞读取期间即时发送，应在进入读循环前发送初始请求。
- `cancel()`：幂等取消阻塞读取或关键帧请求，不等待 native session 锁、不立即释放句柄；取消不可恢复。
- `close()`：禁止新调用并取消在途调用，全部调用退出后在后台唯一释放 native 句柄。UI 可发起关闭，但不等待关闭完成。
- `awaitClosed()`：仅供工作线程等待最终释放完成，不得在 UI 调用。

示例 App 在连接开始时登记观看任务，停止或销毁仅取消该任务；连接迟到后不会重新进入观看。
subscriber、decoder 和 audio renderer 由观看 worker 在 finally 中统一释放，清理完成前不启动新任务。
直接调用 C ABI 时仍必须遵守句柄约束：cancel 可与 next/keyframe 并发，finish 消费句柄，
必须在所有在途调用退出后执行一次；不能用裸指针在 finish 后继续访问。

Kotlin 层必须在编码器输出线程或专用协程调用 `sendVideo`，不要在 UI 线程阻塞。

## native 构建

```bash
cargo build -p moqcast-android-ffi --target aarch64-linux-android
```

将生成的 `libmoqcast_android_ffi.so` 放入 SDK 的 `src/main/jniLibs/<abi>/`。应用工程位于仓库根目录的 `apps/android`，通过 Gradle project dependency 引用本 SDK。Android 专属绑定与应用放在同一平台目录，公共 Rust 能力仍由 `crates/moqcast-client` 提供。CameraX/MediaCodec 发布和 MediaCodec/AudioTrack 观看管线已接入示例 App，真实设备互操作与长稳仍待验收。构建工具链和验收边界见 [Android 客户端文档](../../../docs/platforms/android.md)。
