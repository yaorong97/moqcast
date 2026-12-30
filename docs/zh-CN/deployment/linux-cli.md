# Linux CLI 部署

[English](../../deployment/linux-cli.md) · **简体中文** · [文档导航](../README.md)

Ubuntu 原生客户端以 `.deb` 形式发布，仅覆盖 Ubuntu 24.04 `amd64` 制品。包中包含
`moqcast-watch`、`moqcast-publish` 和两个示例配置：
`/etc/moqcast/linux/watch.toml.example`、`/etc/moqcast/linux/publish.toml.example`。
运行、配置和互操作见 [MoqCast CLI](../../../apps/cli/README.zh-CN.md)，Linux 构建依赖和设备适配见 [Linux 平台文档](../platforms/linux.md)。

CLI 已改用平台中立命令名；旧命令 `moqcast-linux-watch`、`moqcast-linux-publish` 不再生成，已有启动脚本需要同步更新。Linux 发行包名 `moqcast-linux-client` 和 `/etc/moqcast/linux` 配置安装目录保持不变，以延续现有包升级路径。

## 安装

从同一个 [GitHub Release](https://github.com/yaorong97/moqcast/releases) 下载 `.deb` 和对应的 `.deb.sha256`，在只包含这两个文件的目录中校验并安装。

```sh
sha256sum -c moqcast-linux-client_*_amd64.deb.sha256 &&
  sudo apt install ./moqcast-linux-client_*_amd64.deb
moqcast-publish --help
moqcast-watch --help
```

安装包会拉取 GStreamer 工具和 base、good、bad 插件。示例中的 `avdec_h264`、`x264enc` 和 `pulsesrc` 还需要以下插件。

```sh
sudo apt install gstreamer1.0-libav gstreamer1.0-plugins-ugly gstreamer1.0-pulseaudio
```

## 配置与运行

复制示例配置，保留已有的本地副本。

```sh
mkdir -p "$HOME/.config/moqcast"
cp -n /etc/moqcast/linux/watch.toml.example "$HOME/.config/moqcast/watch.toml"
cp -n /etc/moqcast/linux/publish.toml.example "$HOME/.config/moqcast/publish.toml"
```

设置 `session.signaling_url`、租户和房间。观看时将 `session.publisher_id` 改为实际发布者 ID，发布时选择可用的摄像头和麦克风。本机自签证书的处理见 [CLI 指南](../../../apps/cli/README.zh-CN.md#准备本地配置)。按需在不同终端执行下面的命令。

```sh
moqcast-watch --config "$HOME/.config/moqcast/watch.toml"
```

```sh
moqcast-publish --config "$HOME/.config/moqcast/publish.toml"
```

## 本地打包

安装 [Linux 构建依赖](../platforms/linux.md#本地构建与媒体依赖)，确保 `nfpm` 已在 `PATH` 中，再在仓库根目录执行。

```sh
LINUX_TARGET=linux-x64 sh scripts/release/package-linux-cli-deb.sh
```

产物位于 `artifacts/packages/linux-client/out/`。

## GitHub Release 与版本映射

与根目录 [Cargo.toml](../../../Cargo.toml) 版本匹配的 `v*` tag 会触发
[Publish Ubuntu CLI](../../../.github/workflows/publish-ubuntu-cli.yml)，在 Ubuntu 24.04
构建 amd64 包并附加到 GitHub Release。标签创建方式见[统一版本与发布标签](server.md#统一版本和发布标签)。
Debian 版本使用 `~` 表示预发布版本，使它排在正式版之前。

| Cargo 版本 | Git tag | Debian 包版本与文件名 |
|---|---|---|
| `0.2.0` | `v0.2.0` | `0.2.0` / `moqcast-linux-client_0.2.0_amd64.deb` |
| `0.2.0-rc.1` | `v0.2.0-rc.1` | `0.2.0~rc.1` / `moqcast-linux-client_0.2.0~rc.1_amd64.deb` |
