# 发布与制品

最后更新：2026-09-18。

根 `Cargo.toml` 的 `workspace.package.version` 是 release version 的唯一来源。与该版本
匹配的 `v<version>` tag 会触发服务端镜像和 Ubuntu 客户端制品发布。

Ubuntu 原生客户端仍以 `.deb` 形式发版，包中包含：

- `moqcast-linux-watch`
- `moqcast-linux-publish`
- 示例配置 `/etc/moqcast/linux/watch.toml.example`
- 示例配置 `/etc/moqcast/linux/publish.toml.example`

## 服务端镜像

`v*` tag 会并行构建 `web`、`admin`、`signaling` 和 `relay` 四个 linux/amd64
GHCR 镜像，写入版本号与 commit SHA tag；稳定版本另外更新 `latest`。服务端部署、
环境变量、TLS 和服务器侧准备见 [Docker 部署](docker.md)。

## Ubuntu 客户端 `.deb`

本地构建前先安装原生依赖和 `nfpm`：

```bash
sudo apt update
sudo apt install -y pkg-config libssl-dev libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev
# 安装 nfpm 后：
LINUX_TARGET=linux-x64 sh scripts/release/build-linux-client-deb.sh
```

产物路径：

```text
artifacts/packages/linux-client/out/moqcast-linux-client_<version>_amd64.deb
```

安装：

```bash
sudo apt install ./moqcast-linux-client_<version>_amd64.deb
```

推送与根 `Cargo.toml` 版本匹配的 `v*` tag 时，[Release Ubuntu client](../../.github/workflows/release.yml) 会在 Ubuntu 24.04 构建 amd64 包并附加到 GitHub Release。版本映射规则见 [Linux 客户端文档](../platforms/linux.md#版本映射)。

## 创建版本

推荐从 GitHub Actions 手动触发 `Create release tag`，选择 patch/minor/major。本地也可在
干净且与 `origin/main` 一致的工作区运行：

```bash
sh scripts/release/create-release-tag.sh patch
```

脚本更新 `Cargo.toml`/`Cargo.lock`、创建 release commit 和 annotated tag，但默认不 push。
发布前必须让 CI 通过。回滚步骤和协议版本注意事项见
[运维手册](../operations/runbook.md#回滚)。
