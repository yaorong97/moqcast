# Linux 客户端部署

最后更新：2026-10-01。

Ubuntu 原生客户端以 `.deb` 形式发布，仅覆盖 Ubuntu 24.04 `amd64` 制品。包中包含
`moqcast-linux-watch`、`moqcast-linux-publish` 和两个示例配置：
`/etc/moqcast/linux/watch.toml.example`、`/etc/moqcast/linux/publish.toml.example`。
运行、配置和互操作见 [Linux 平台文档](../platforms/linux.md)。

## 本地打包

先安装原生依赖，确保 `nfpm` 已在 `PATH` 中，然后在仓库根目录执行：

```bash
sudo apt update
sudo apt install -y pkg-config libssl-dev libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev
LINUX_TARGET=linux-x64 sh scripts/release/build-linux-client-deb.sh
```

产物位于 `artifacts/packages/linux-client/out/moqcast-linux-client_<version>_amd64.deb`。

## 安装

```bash
sudo apt install ./moqcast-linux-client_<version>_amd64.deb
```

运行时依赖的 GStreamer 工具和插件由包管理器安装；摄像头、音频和硬件编码设备可能还
需要厂商插件。首次运行前复制并修改包内的示例 TOML 配置。

## GitHub Release 与版本映射

与根目录 [Cargo.toml](../../Cargo.toml) 版本匹配的 `v*` tag 会触发
[Release Ubuntu client](../../.github/workflows/release.yml)，在 Ubuntu 24.04
构建 amd64 包并附加到 GitHub Release。标签创建方式见[统一版本与发布标签](server.md#统一版本和发布标签)。
Debian 版本使用 `~` 表示预发布版本，使它排在正式版之前。

| Cargo 版本 | Git tag | Debian 包版本与文件名 |
|---|---|---|
| `0.2.0` | `v0.2.0` | `0.2.0` / `moqcast-linux-client_0.2.0_amd64.deb` |
| `0.2.0-rc.1` | `v0.2.0-rc.1` | `0.2.0~rc.1` / `moqcast-linux-client_0.2.0~rc.1_amd64.deb` |
