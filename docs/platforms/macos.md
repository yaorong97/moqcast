# Build the CLI on macOS

**English** · [Simplified Chinese](../zh-CN/platforms/macos.md) · [Documentation](../README.md)

Use a native Apple Silicon terminal with Xcode Command Line Tools, Rust 1.88 or later and GStreamer 1.22 or later. The CLI supports camera and microphone capture. Screen and system audio capture are outside the native CLI's scope.

## Choose one GStreamer installation

**Homebrew.** Install the tools below if needed. Skip the first command if the Xcode tools are already installed.

```sh
xcode-select --install
brew install pkg-config gstreamer
```

**Official SDK.** Install matching macOS Universal runtime and development packages from [GStreamer](https://gstreamer.freedesktop.org/download/). When running Cargo directly, source the environment script from the repository root in each new terminal.

```bash
source ./macos-env.sh
pkg-config --modversion gstreamer-1.0 gstreamer-app-1.0
```

[macos-env.sh](../../macos-env.sh) defaults to `/Library/Frameworks/GStreamer.framework/Versions/1.0`. Set `GSTREAMER_ROOT` before sourcing it for a custom SDK. Keep the runtime, headers and plugins from the same distribution and architecture.

## Build and check plugins

```sh
rustup target add aarch64-apple-darwin
sh scripts/release/build-macos-cli.sh debug
target/aarch64-apple-darwin/debug/moqcast-publish --help
target/aarch64-apple-darwin/debug/moqcast-watch --help
for plugin in avfvideosrc osxaudiosrc x264enc h264parse opusenc avdec_h264 opusdec autovideosink osxaudiosink; do
  gst-inspect-1.0 "$plugin" >/dev/null || echo "Missing $plugin"
done
```

The [build script](../../scripts/release/build-macos-cli.sh) takes `[release|debug] [bin ...]` and builds both binaries in release mode by default. It loads the official SDK environment when requested or when pkg-config cannot find a suitable installation. The binaries dynamically link GStreamer, so the destination Mac also needs the runtime and plugins.

## Capture and permissions

Follow the [browser and CLI walkthrough](../../apps/cli/README.md#prepare-local-configuration) to set the publisher ID and local certificate options. When started from the repository root, the CLI selects [publish_macos.toml](../../apps/cli/config/publish_macos.toml) and [watch_macos.toml](../../apps/cli/config/watch_macos.toml) by default.

| Task | GStreamer element | What to check |
| --- | --- | --- |
| Capture video | `avfvideosrc` | Camera access and the selected device |
| Capture audio | `osxaudiosrc` | Microphone access or `audio.enabled = false` for video only |
| Play audio | `osxaudiosink` | The Mac's selected output device |

Approve the camera and microphone prompts when publishing. If you denied access, open **System Settings → Privacy & Security** and review **Camera** and **Microphone** for the CLI or the terminal that launched it. Restart the process after changing permissions. The `--help` commands do not require device access.

The [platform entry point](../../apps/cli/src/platform.rs) keeps the Cocoa event loop on the main thread through GStreamer's `macos_main`. Ctrl+C stops the pipeline and releases the session.

## Encoding

The examples select `x264enc` and `avdec_h264`. To try VideoToolbox, set `video.encoding.encoder_factory` to `vtenc_h264`. For hardware-only encoding, first verify availability with `gst-inspect-1.0 vtenc_h264_hw`. Encoder properties override the initial settings.

The publisher requests Annex B access units with SPS/PPS on keyframes. Frame rate limiting happens before encoding. VideoToolbox bitrate changes depend on a writable `bitrate` property during playback. Dynamic resolution changes use `x264enc`.

## Test changes

```sh
cargo clippy --locked -p moqcast-cli --all-targets -- -D warnings
cargo test --locked -p moqcast-cli
cargo test --locked -p moqcast-cli --bin moqcast-publish synthetic_capture_emits_annex_b_keyframes -- --ignored
cargo test --locked -p moqcast-cli --bin moqcast-publish videotoolbox_encoder_initializes_for_realtime_h264 -- --ignored
```

The first optional test encodes synthetic video and checks the Annex B keyframe. The second checks VideoToolbox initialization parameters without starting hardware encoding. For hardware changes, also [test both directions with the browser](../../apps/cli/README.md#diagnostics-and-interoperability). Check audio and video together, late joins, reconnection, permissions and device release on exit.
