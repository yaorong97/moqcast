# MoqCast Android App

这是 Android 平台工程：`app` 是实际应用，`sdk` 是可复用 Android Library，`native` 是 Android 专用 Rust FFI crate；跨平台协议和传输能力位于 `crates/moqcast-client`。

工程通过 `:moqcast-sdk` project dependency 引用 SDK：

```bash
cd apps/android
gradle :app:assembleDebug
```

当前 App 已包含发布和观看管线：发布模式运行时申请相机和麦克风权限，CameraX `ImageAnalysis` 采集 YUV，MediaCodec 编码 H.264，AudioRecord + MediaCodec 编码 Opus，再通过 `MoqCastAndroidPublisher` 发布；观看模式通过 `MoqCastAndroidSubscriber` 拉取对象，MediaCodec 解码视频到 SurfaceView，Opus 解码后由 AudioTrack 播放。信令参数通过启动 Intent extras 传入；观看模式还需要 `publisher_id`（以及可选的 `video_track`、`audio_track`）。

真实设备接入前，需要准备 Android SDK、NDK，并将对应 ABI 的 `libmoqcast_android_ffi.so` 放入 `apps/android/sdk/src/main/jniLibs/<abi>/`。

当前工程固定使用 NDK `23.2.8568313` 和 CMake `3.22.1`，首版 native ABI 为 `arm64-v8a`；如果 Android Studio 检测到其他 NDK 版本，请在 SDK Manager 中安装该版本。

生成 Rust native 库：

```bash
rustup target add aarch64-linux-android
scripts/android/build-native.sh
```

工程已将 Gradle 插件和依赖仓库配置为阿里云镜像优先。Wrapper 配置使用稳定版 Gradle 8.7；国内镜像地址为：

```text
https://mirrors.cloud.tencent.com/gradle/gradle-8.7-bin.zip
```
