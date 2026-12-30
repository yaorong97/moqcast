# Build the CLI on Linux

**English** · [Simplified Chinese](../zh-CN/platforms/linux.md) · [Documentation](../README.md)

For a prebuilt Ubuntu 24.04 amd64 package, see [Install the Ubuntu CLI](../deployment/linux-cli.md). To use either binary after building, follow the [CLI walkthrough](../../apps/cli/README.md).

## Build on Ubuntu

Run the commands from the repository root. The workspace requires Rust 1.88 or later. The package list covers the development headers and the examples' camera, microphone, H.264 and Opus plugins.

```sh
sudo apt update
sudo apt install -y build-essential pkg-config libssl-dev \
  libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
  gstreamer1.0-tools gstreamer1.0-plugins-base gstreamer1.0-plugins-good \
  gstreamer1.0-plugins-bad gstreamer1.0-plugins-ugly \
  gstreamer1.0-libav gstreamer1.0-pulseaudio
rustup target add x86_64-unknown-linux-gnu
sh scripts/release/build-linux-cli.sh x64 debug
target/x86_64-unknown-linux-gnu/debug/moqcast-publish --help
target/x86_64-unknown-linux-gnu/debug/moqcast-watch --help
```

The [build script](../../scripts/release/build-linux-cli.sh) accepts `[x64|arm64] [release|debug] [bin ...]`. With no arguments it builds both binaries in release mode for x64, regardless of host architecture. Arguments override `LINUX_TARGET` and `PROFILE`. Output goes to `target/<triple>/<profile>/`.

## Capture devices

Check the plugins before opening a camera. A missing `avdec_h264` commonly means the libav plugin is missing. `x264enc` provides software encoding.

```sh
for plugin in v4l2src pulsesrc h264parse x264enc avdec_h264 opusenc opusdec autovideosink autoaudiosink; do
  gst-inspect-1.0 "$plugin" >/dev/null || echo "Missing $plugin"
done
```

The [Linux publisher](../../apps/cli/config/publish.toml) reads `/dev/video0` through `v4l2src` and captures audio with `pulsesrc`. Change `video.source.properties.device` for another camera. Choose a compatible audio source such as `alsasrc` and set its properties under `audio.source.properties`.

Video passes through conversion, frame rate control, encoding and `h264parse` before `appsink` hands frames to the CLI. Audio uses conversion, resampling and `opusenc`. The viewer's `autovideosink` needs a usable display. For a headless target, select an appropriate hardware sink or use `fakesink` to test reception alone.

## Cross-compile for ARM64

The [target mapping](../../scripts/release/linux-target.sh) uses `x86_64-unknown-linux-gnu` for x64 and `aarch64-unknown-linux-gnu` for ARM64. The ARM64 build expects a Buildroot SDK under `/opt/sdk` or `SDK_ROOT`. It looks for `aarch64-buildroot-linux-gnu-*` tools under `bin/` or `host/bin/` and needs GStreamer libraries and pkg-config metadata in the target sysroot.

```sh
rustup target add aarch64-unknown-linux-gnu
SDK_ROOT=/opt/sdk sh scripts/release/build-linux-cli.sh arm64 release moqcast-publish
```

For an RV1126B device, review [publish_rv1126b.toml](../../apps/cli/config/publish_rv1126b.toml). It selects `/dev/video12` and `mpph264enc` with audio disabled. Replace the lab address and review certificate verification before copying the file and binary to the target. Use `gst-inspect-1.0 mpph264enc` on the device to check supported properties and units.

```sh
./moqcast-publish --config ./publish_rv1126b.toml
```

The watcher uses the normal watch configuration. Set the matching publisher ID and disable audio for a video-only source.

## Verify the build

```sh
cargo test --locked -p moqcast-cli
cargo test --locked -p moqcast-cli --bin moqcast-publish -- --ignored
```

The second command exercises synthetic capture, Annex B keyframes and resolution changes using GStreamer plugins. For a live check, [publish to a browser](../../apps/cli/README.md#publish-to-a-browser). For automated Linux tests, see the [test runner](../../tests/README.md) and [network impairment scenarios](../../tests/README.md#network-impairment). Native network tests using `fakesink` measure object delivery and recovery. Check actual video rendering and speaker output separately.
