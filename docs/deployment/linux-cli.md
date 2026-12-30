# Install the Ubuntu CLI

**English** · [Simplified Chinese](../zh-CN/deployment/linux-cli.md) · [Documentation](../README.md)

The `moqcast-linux-client` package targets Ubuntu 24.04 amd64. For other build targets see [Linux](../platforms/linux.md) or [macOS](../platforms/macos.md).

## Install

Download the `.deb` and matching `.deb.sha256` from the same [GitHub release](https://github.com/yaorong97/moqcast/releases). In a directory containing only that pair, verify the checksum before installing.

```sh
sha256sum -c moqcast-linux-client_*_amd64.deb.sha256 &&
  sudo apt install ./moqcast-linux-client_*_amd64.deb
moqcast-publish --help
moqcast-watch --help
```

The package declares dependencies on the core GStreamer tools and base, good and bad plugins. For the sample software decoder, encoder and microphone source, install the additional plugins if missing.

```sh
sudo apt install gstreamer1.0-libav gstreamer1.0-plugins-ugly gstreamer1.0-pulseaudio
```

## Configure and run

Keep your settings separate from the installed examples. The following commands leave existing copies untouched.

```sh
mkdir -p "$HOME/.config/moqcast"
cp -n /etc/moqcast/linux/watch.toml.example "$HOME/.config/moqcast/watch.toml"
cp -n /etc/moqcast/linux/publish.toml.example "$HOME/.config/moqcast/publish.toml"
```

Set the signaling service URL in `session.signaling_url`, the tenant and the room. For viewing, set `session.publisher_id` to the publisher's actual user ID. For publishing, select a working camera and microphone. See [CLI configuration and local certificates](../../apps/cli/README.md#prepare-local-configuration) before connecting to a local demo.

Run either command in its own terminal.

```sh
moqcast-watch --config "$HOME/.config/moqcast/watch.toml"
```

```sh
moqcast-publish --config "$HOME/.config/moqcast/publish.toml"
```

The package retains its Linux name and `/etc/moqcast/linux/` directory. Update older scripts that still refer to `moqcast-linux-watch` or `moqcast-linux-publish`.

## Build a package

Install [Linux build dependencies](../platforms/linux.md#build-on-ubuntu) and make `nfpm` available on `PATH`. Run from the repository root.

```sh
LINUX_TARGET=linux-x64 sh scripts/release/package-linux-cli-deb.sh
```

The [packaging script](../../scripts/release/package-linux-cli-deb.sh) reads the Cargo workspace version and writes to `artifacts/packages/linux-client/out/`. The [release workflow](../../.github/workflows/publish-ubuntu-cli.yml) checks package contents, runs both help commands and publishes a checksum alongside the package.

| Cargo version | Git tag | Package filename |
| --- | --- | --- |
| `0.2.0` | `v0.2.0` | `moqcast-linux-client_0.2.0_amd64.deb` |
| `0.2.0-rc.1` | `v0.2.0-rc.1` | `moqcast-linux-client_0.2.0~rc.1_amd64.deb` |

For the version and tag rules, see the [release workflow](../../.github/workflows/create-release-tag.yml).
