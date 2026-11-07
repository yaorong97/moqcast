# Android 原生客户端

最后更新：2026-09-18。

Android 平台工程位于 `apps/android`：

- `app`：CameraX、MediaCodec、SurfaceView 和 AudioTrack 组成的示例应用；
- `sdk`：对应用暴露 `MoqCastAndroidPublisher` 和 `MoqCastAndroidSubscriber`；
- `native`：Android 专用 Rust FFI，复用 `crates/moqcast-client` 的 session、信令、
  WebTransport/MOQT 和对象发送策略。

当前首版已经具备摄像头和麦克风发布、H.264/Opus 编码、视频和音频观看能力。
它仍处于设备验收阶段，尚未完成 MediaProjection、后台服务、网络切换 UI、自动
重连、关键帧恢复和完整 QoE 上报。

发布 SDK 还提供 `mediaRateTargetBps()` 读取共享 Native 策略的最新建议，以及
`reportAppliedVideoBitrateBps()` 回报实际写入 MediaCodec 的码率。默认仍是 shadow：
应用决定何时把建议应用到编码器，再将实际目标回写 SDK。

## 工具链

- JDK 17；
- Android SDK 35；
- Android NDK `23.2.8568313`；
- CMake `3.22.1`；
- Rust `aarch64-linux-android` target；
- 当前产物 ABI 为 `arm64-v8a`，最低 Android API 为 26。

仓库目前只有 wrapper 配置文件，尚未纳入 `gradlew`/`gradlew.bat` 启动脚本，因此本地
构建需要可用的系统 Gradle 或由 Android Studio 调用 Gradle。

## 构建

在仓库根目录执行：

```bash
rustup target add aarch64-linux-android
scripts/android/build-native.sh
cd apps/android
gradle :app:assembleDebug
```

`build-native.sh` 使用 `ANDROID_SDK_ROOT`，未设置时再读取 `ANDROID_HOME`，构建 Rust
动态库并复制到 `apps/android/sdk/src/main/jniLibs/arm64-v8a/`。可通过
`ANDROID_API_LEVEL` 覆盖默认 API 26。

## 当前验收边界

代码可构建不等于 Android 产品验收完成。设备测试至少应覆盖：

1. Android 发布，Web 和 Linux 观看；
2. Web/Linux 发布，Android 观看；
3. 权限拒绝、前后台切换、熄屏和网络切换；
4. 首帧、长稳播放、音画同步和断线恢复；
5. 关键帧请求、拥塞降级和 QoE 上报。
6. 连接中取消、无媒体时停止、连续启停、Activity 销毁和初始化失败时的资源释放。

Subscriber 关闭采用取消与释放分离：UI 发起 cancel/close，工作线程退出 native 调用后，
最后一个调用租约安排后台唯一 finish。App 的 decoder/audio renderer 由观看 worker
统一释放。host Rust 取消测试和 Kotlin fake-native 生命周期测试分别覆盖取消与句柄
门控；它们不替代 JNI 构建、设备上的无 ANR 和平台资源回收验收。

Kotlin 生命周期单测使用 fake-native，不需要先构建 Rust FFI。准备 JDK、Android SDK
及项目配置要求的工具链后手动执行，当前未纳入 CI：

```bash
gradle -p apps/android :moqcast-sdk:testDebugUnitTest -x buildAndroidNative
```

Kotlin API 说明见 [`apps/android/sdk/README.md`](../../apps/android/sdk/README.md)，示例
应用和 Intent 参数见 [`apps/android/README.md`](../../apps/android/README.md)。
