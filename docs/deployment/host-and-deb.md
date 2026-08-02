# Docker 服务端与 Ubuntu 客户端发版

MoqCast 的服务端和 Web 前端只通过 Docker 镜像与 Docker Compose 交付；不再生成服务端、Relay、Web 或管理后台的 `.deb` 包。

Ubuntu 原生客户端仍以 `.deb` 形式发版，包中包含：

- `moqcast-linux-watch`
- `moqcast-linux-publish`
- 示例配置 `/etc/moqcast/linux/watch.toml.example`
- 示例配置 `/etc/moqcast/linux/publish.toml.example`

## 服务端部署

服务端部署、环境变量、TLS 证书和 GitHub Actions 所需的 production Secrets 请参阅 [Docker 部署方案](docker.md)。

Docker Compose 统一管理以下服务：

- `caddy`
- `web`
- `admin`
- `signaling`
- `relay`

部署服务器应预装 Docker Engine 和 Docker Compose plugin，并放行 `80/tcp`、`443/tcp`、`443/udp`。

## Ubuntu 客户端 `.deb`

本地构建前先安装原生依赖和 `nfpm`：

```bash
sudo apt update
sudo apt install -y pkg-config libssl-dev libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev
# 安装 nfpm 后：
LINUX_TARGET=linux-x64 sh scripts/release/build-linux-client-deb.sh 0.1.0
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

## 回滚

将服务器 `.env.public` 里的 `MOQCAST_IMAGE_TAG` 改为上一个 Git tag 或提交 SHA，然后运行：

```bash
docker compose --env-file .env.public -f docker-compose.public.yml pull
docker compose --env-file .env.public -f docker-compose.public.yml up -d
```
