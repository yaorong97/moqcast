# MoqCast CLI

**English** · [Simplified Chinese](README.zh-CN.md) · [Documentation](../../docs/README.md)

Use `moqcast-publish` to stream a camera and microphone and `moqcast-watch` to play a stream. Both use GStreamer for media processing and the [Rust client](../../crates/moqcast-client) for signaling and WebTransport.

## Choose an installation

| Platform | Instructions | Default configuration files |
| --- | --- | --- |
| Linux | [Ubuntu 24.04 amd64 package](../../docs/deployment/linux-cli.md) or [build from source](../../docs/platforms/linux.md) | [publish.toml](config/publish.toml) · [watch.toml](config/watch.toml) |
| macOS on Apple Silicon | [Build from source](../../docs/platforms/macos.md) | [publish_macos.toml](config/publish_macos.toml) · [watch_macos.toml](config/watch_macos.toml) |

Run the source examples from the repository root. Without `--config`, the commands look under `apps/cli/config/` relative to the working directory. For an installed package, pass the path to your own TOML file as shown in the [package guide](../../docs/deployment/linux-cli.md#configure-and-run).

## Prepare local configuration

Start the [local services](../../docs/deployment/server.md#local-demo). For either direction of the browser test, copy the examples for your platform from the repository root. These commands preserve existing copies under the ignored `.local/` directory.

```sh
mkdir -p .local/cli
suffix=
if [ "$(uname -s)" = Darwin ]; then suffix=_macos; fi
cp -n "apps/cli/config/watch${suffix}.toml" .local/cli/watch.toml
cp -n "apps/cli/config/publish${suffix}.toml" .local/cli/publish.toml
```

**Local self-signed relay only.** The browser obtains a certificate fingerprint from Signaling. The CLI uses system trust by default. For this loopback test with the generated certificate, set `insecure = true` under `[session]` in each local TOML file you plan to use. This skips media certificate verification. Keep `insecure = false` for trusted certificates and public deployments.

## Watch a browser stream

1. Follow the [Web Demo quick start](../../README.md#quick-start) to publish as `web_publisher`. Leave the browser publishing.
2. In `.local/cli/watch.toml`, change `publisher_id` under `[session]` from `web_abc123` to `web_publisher`. Keep the default tenant `demo` and room `live_123`.
3. Start the viewer. Check that you see video and hear audio if the publisher has a microphone and your audio output works.

```sh
cargo run --locked -p moqcast-cli --bin moqcast-watch -- --config .local/cli/watch.toml
```

Press Ctrl+C to stop the viewer. To watch a native publisher, change `session.publisher_id` to that publisher's `session.user_id`.

## Publish to a browser

If the Web Demo is still publishing, click **Release devices** first. Check the camera and microphone in your [local copy](#prepare-local-configuration) of `publish.toml`. To publish video alone, set `enabled = false` under `[audio]`.

```sh
cargo run --locked -p moqcast-cli --bin moqcast-publish -- --config .local/cli/publish.toml
```

Open the [Web Demo](http://127.0.0.1:5173) in a separate window. Under **Stream settings**, set **Target publisher ID** to `linux_camera` or `macos_camera`, matching `session.user_id` in the publisher file. Click **Save**, then **Watch**. The default video track is `camera/main/video`.

## Configure a stream

Edit the existing tables in your TOML copy and restart the command. The [configuration loader](src/config.rs) validates settings before starting the media pipeline.

| Setting | How to choose it |
| --- | --- |
| `session.signaling_url` | Use `http://127.0.0.1:8080/` locally. For another machine, use a reachable signaling URL. The returned media endpoint must also be reachable over UDP. |
| `session.tenant_id`, `session.room_id` | Match the other client. Each client has its own `user_id`. |
| `video.track`, `audio.track` | Match both ends. The default audio track is `microphone/main/audio`. |
| `video.source`, `audio.source` | Set a GStreamer `factory` and its `properties`. See [Linux devices](../../docs/platforms/linux.md#capture-devices) or [macOS permissions](../../docs/platforms/macos.md#capture-and-permissions). |
| `video.encoding` | Set `codec = "h264"`, width, height, fps and `bitrate_bps`. The publisher checks the server's `allowed_video_profiles` before connecting to the relay. |
| `audio.encoding` | Use Opus. Match sample rate and channel count to the source and receiver. |
| `encoder_factory`, `encoder_properties` | Set under the relevant encoding table. Check names and units with `gst-inspect-1.0` on the target machine. |
| `video.decoder_factory`, `audio.decoder_factory` | Override the viewer's default `avdec_h264` and `opusdec` decoders. |
| `video.sink.factory`, `audio.sink.factory` | Choose outputs supported by the local display and sound system. |

For public access, use a trusted HTTPS signaling address and leave `session.insecure` disabled. If a [gateway](../../docs/deployment/server.md#session-creation) authenticates session creation, it must authorize your client and supply the required identity headers. Keep server secrets out of the client configuration.

## Transport and adaptation

- `transport.video_delta_mode` defaults to `stream_first`. The experimental `datagram_first` mode tries datagrams for delta frames. Audio prefers datagrams, keyframes use streams, and oversized media objects fall back to streams.
- `rate_control.mode` defaults to `enforced` in the examples. It applies rate recommendations and server feedback. `shadow` computes recommendations for diagnostics. `off` skips rate estimation. Both still receive feedback without automatically changing encoder settings.
- The publisher can limit frame rate before encoding. `x264enc` also supports bitrate and resolution changes. Hardware bitrate updates depend on the selected plugin and its writable properties.
- Each H.264 object contains an Annex B access unit. Keyframes carry SPS/PPS for viewers joining midstream. The viewer reorders objects in a bounded buffer and requests a fresh keyframe after a decoding gap.

## Diagnostics and interoperability

Enable debug logs for the publisher or use `moqcast_watch=debug` for the viewer. The smoke script starts one CLI role against services you already have running.

```sh
WATCH_CONFIG=.local/cli/watch.toml sh tests/smoke/cli-web-smoke.sh watch-web
```

```sh
PUBLISH_CONFIG=.local/cli/publish.toml RUST_LOG=moqcast_cli=debug,moqcast_publish=debug \
  sh tests/smoke/cli-web-smoke.sh publish-web
```

| Symptom | Check |
| --- | --- |
| Media connection fails after signaling succeeds | Check the advertised endpoint, UDP reachability and relay certificate. The CLI reads `insecure` from TOML. |
| Connected but no picture | Check the publisher ID, tenant, room and track. Verify that an H.264 decoder and a display sink are available. |
| Picture but no sound | Check both audio switches, the paired track, Opus plugins and the output device. |
| Publisher rejects a profile | Lower the configured dimensions, frame rate or bitrate to fit the server limits. |

After a connection loss, the CLI recreates the session with exponential backoff from 1 to 10 seconds while retaining the local pipeline. Ctrl+C interrupts reconnect waits and releases the session. Viewer QoE and publisher telemetry use different reporting intervals. Native playback counters approximate frames accepted by GStreamer and do not measure screen presentation.

For code and further tests, see [video capture](src/bin/publish/video_capture.rs), [audio capture](src/bin/publish/audio_capture.rs), [playback](src/bin/watch/player.rs) and the [test guide](../../tests/README.md).
