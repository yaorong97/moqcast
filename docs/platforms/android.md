# Android 原生客户端（首版）

当前分支 `client-android` 已建立 Android SDK 首版边界：

- Kotlin `MoqCastAndroidPublisher` 和 `MoqCastAndroidSubscriber` 负责 SDK 生命周期和平台媒体 API；Android 平台工程位于 `apps/android`，其中 `app` 是示例应用、`sdk` 是 Android Library、`native` 是 Rust FFI。
- Rust `moqcast-android-ffi` 复用 `moqcast-client`，负责 session、WebSocket、WebTransport/MOQT、track catalog 和 Web/Linux 一致的对象传输策略。
- `PublisherConfig` 通过 JSON 传入 Rust，profile 会经过 signaling 的 capability 校验。
- 编码帧通过 `sendVideo` 交给公共 SDK；关键帧自动开始新的 MOQT group。
- 观看端通过 `MoqCastAndroidSubscriber.next()` 拉取视频/音频对象，App 使用 MediaCodec H.264 解码到 `SurfaceView`，Opus 解码后输出到 `AudioTrack`。

## 当前限制

这是 Android 发布/观看端的可运行首版，不声称已经完成 Android 产品验收。当前已接入相机/麦克风权限、CameraX `ImageAnalysis`、MediaCodec H.264/Opus、JNI publisher/subscriber、SurfaceView 视频渲染和 AudioTrack 音频输出。仍未接入 MediaProjection、后台服务、网络切换 UI、自动重连和完整 QoE 上报。后续设备验收应优先做：

1. Android Studio/Gradle module + NDK 交叉编译 `aarch64-linux-android`。
2. CameraX YUV → MediaCodec H.264 surface/byte-buffer 编码。
3. 复用 `MoqCastAndroidPublisher` 发布，并用 App 的“观看发布者”或 Web Demo 验证互通。
4. 增加 QoE/telemetry、重连、关键帧请求和 MediaCodec force-keyframe 回调。

## 本地构建外壳

在 Android Studio 或安装好 Gradle/Android SDK 的环境中：

```bash
cd apps/android
gradle :app:assembleDebug
```

Rust 动态库需先按目标 ABI 构建并放入 `apps/android/sdk/src/main/jniLibs/<abi>/`；当前仓库未捆绑 Gradle wrapper、Android NDK 和预构建 `.so`，因此 macOS/Linux 工作站只能验证 Rust crate 和 Kotlin/CMake 源码，不能在没有 Android 工具链的环境声称 APK 已产出。

`apps/android/settings.gradle.kts` 已配置阿里云 Maven 镜像优先，`gradle/wrapper/gradle-wrapper.properties` 使用 Gradle 8.7 的腾讯国内镜像：`https://mirrors.cloud.tencent.com/gradle/gradle-8.7-bin.zip`。

SDK 构建固定使用 NDK `23.2.8568313` 和 CMake `3.22.1`；本机的 NDK `26.1.10909125` 目录不完整（缺少 `source.properties`），不要选择该版本。

先运行 `rustup target add aarch64-linux-android && scripts/android/build-native.sh` 生成并复制 `arm64-v8a` 的 Rust `.so`，再执行 Gradle assemble。
