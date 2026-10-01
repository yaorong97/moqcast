# 发布与制品

最后更新：2026-09-29。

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

## 镜像构建和发布

在仓库根目录手动构建的示例。将 registry 地址改为有推送权限的仓库：

```bash
export MOQCAST_IMAGE_REGISTRY=ghcr.io/yaorong97
export MOQCAST_IMAGE_TAG="$(sh -c '. scripts/release/version.sh; workspace_version "$PWD"')"

docker build -f apps/web-demo/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-web:$MOQCAST_IMAGE_TAG .
docker build -f apps/admin-console/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-admin:$MOQCAST_IMAGE_TAG .
docker build -f crates/moqcast-signaling/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-signaling:$MOQCAST_IMAGE_TAG .
docker build -f crates/moqcast-relay/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-relay:$MOQCAST_IMAGE_TAG .

docker push $MOQCAST_IMAGE_REGISTRY/moqcast-web:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-admin:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-signaling:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-relay:$MOQCAST_IMAGE_TAG
```

仓库已提供 GitHub Actions 工作流：

- [CI](../../.github/workflows/ci.yml)：Pull Request 和常用分支执行 Rust 与两个前端的校验。
- [Create release tag](../../.github/workflows/create-release-tag.yml)：手动触发后按 `patch`、`minor` 或 `major` 递增 `workspace.package.version`，提交版本变更并推送 `v<version>` tag。
- [Publish server images](../../.github/workflows/publish-images.yml)：推送与根 `Cargo.toml` 版本匹配的 `v*` tag 时，构建并推送 `web`、`admin`、`signaling`、`relay` 四个镜像到 GHCR；镜像会带版本号和提交 SHA 标签，正式版 tag 还会更新 `latest`。
- 普通 `main` push 只做 CI 校验，不生成镜像、不生成 `.deb` 包，也不自动部署。

手动发版 workflow 需要仓库 Secrets 中配置 `RELEASE_TAG_TOKEN`，使用具备 `contents:write` 权限的 fine-grained PAT。只使用默认 `GITHUB_TOKEN` 推送 tag 时，GitHub 通常不会继续触发镜像和 `.deb` 发布 workflow。

当前 workflow 不执行 SSH 或自动部署。服务器需要预装 Docker Engine 和 Docker Compose
plugin，并由运维人员准备 Compose 文件、证书和运行时 secret 后执行 `pull` / `up`。
如果 GHCR package 是私有的，服务器还需使用具备 `read:packages` 权限的 token 执行
`docker login ghcr.io`；公开 package 不需要读取 token。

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

推送与根 `Cargo.toml` 版本匹配的 `v*` tag 时，[Release Ubuntu client](../../.github/workflows/release.yml) 会在 Ubuntu 24.04 构建 amd64 包并附加到 GitHub Release。运行、配置和互操作见 [Linux 客户端文档](../platforms/linux.md)。

### 版本映射

根目录 [Cargo.toml](../../Cargo.toml) 的 `workspace.package.version` 是所有发布物的唯一版本来源。发布流程要求 Git tag 为 `v<该版本>`；Debian 使用 `~` 表示预发布版本，使其排序低于正式版。

| Cargo 版本 | Git tag / GitHub Release | Debian 包版本与文件名 | GHCR 镜像 tag |
| --- | --- | --- | --- |
| `0.2.0` | `v0.2.0` | `0.2.0` / `moqcast-linux-client_0.2.0_amd64.deb` | `0.2.0` |
| `0.2.0-rc.1` | `v0.2.0-rc.1` | `0.2.0~rc.1` / `moqcast-linux-client_0.2.0~rc.1_amd64.deb` | `0.2.0-rc.1` |

## 创建版本

推荐从 [GitHub Actions](../../.github/workflows/create-release-tag.yml) 手动触发 `Create release tag`，选择 patch/minor/major。本地也可在
干净且与 `origin/main` 一致的工作区运行：

```bash
sh scripts/release/create-release-tag.sh patch
```

脚本更新 `Cargo.toml`/`Cargo.lock`、创建 release commit 和 annotated tag，但默认不 push；确认后可显式使用 `--push`。
发布前必须让 CI 通过。回滚步骤和协议版本注意事项见
[运维手册](runbook.md#回滚)。
