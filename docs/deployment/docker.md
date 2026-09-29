# Docker 部署方案

最后更新：2026-09-18。

本文记录 MoqCast MVP 的 Docker 化方案，分为本地 Docker Compose 测试和公网 Docker Compose 部署。

## 镜像拆分

MVP 拆成 4 个业务镜像：

| 镜像 | Dockerfile | 运行内容 | 暴露端口 |
|---|---|---|---|
| `moqcast-web` | [apps/web-demo/Dockerfile](../../apps/web-demo/Dockerfile) | Nginx 托管 Web Demo 静态文件 | `80/tcp` |
| `moqcast-admin` | [apps/admin-console/Dockerfile](../../apps/admin-console/Dockerfile) | 只读服务端流量管理后台 | `80/tcp` |
| `moqcast-signaling` | [crates/moqcast-signaling/Dockerfile](../../crates/moqcast-signaling/Dockerfile) | Axum 信令 REST + WebSocket | `8080/tcp` |
| `moqcast-relay` | [crates/moqcast-relay/Dockerfile](../../crates/moqcast-relay/Dockerfile) | WebTransport / HTTP3 / QUIC Relay + stats | `4443/udp`、`4444/tcp` |

本地测试使用 [docker-compose.yml](../../docker-compose.yml)。

公网部署使用 [docker-compose.public.yml](../../deploy/docker-compose.public.yml)，并额外使用 [nginx.public.conf](../../deploy/nginx.public.conf) 做 HTTPS 入口。以下 Compose 命令均在仓库根目录执行；项目名固定为 `moqcast`，证书仍放在 `deploy/certs/`，日志仍写入根目录的 `logs/`。

- `443/tcp`：前端页面、管理后台、信令 REST、WebSocket。
- `443/udp`：Relay WebTransport / QUIC 媒体入口。

## 运行时配置

完整环境变量、默认值、作用域和敏感性见 [配置参考](../configuration.md)。本节只列出
Docker 部署时最常调整的连接配置。

### 前端

前端镜像启动时会生成 `/env.js`，因此同一个镜像可以用于本地和公网，不需要为了换域名重新构建。

可配置环境变量：

| 变量 | 本地示例 | 公网示例 |
|---|---|---|
| `MOQCAST_SIGNALING_BASE_URL` | `http://127.0.0.1:8080` | `https://moq.example.com` |
| `MOQCAST_SIGNALING_WS_URL` | `ws://127.0.0.1:8080/v1/ws` | `wss://moq.example.com/v1/ws` |
| `MOQCAST_RELAY_STATS_URL`（Web 容器） | `http://127.0.0.1:4444/stats` | 通常留空，公网使用 Admin Console 观测 |

### Signaling 的 Relay 统计源

| 变量 | 默认值 | 作用 |
|---|---|---|
| `MOQCAST_RELAY_STATS_URL`（Signaling 容器） | `http://127.0.0.1:4444/stats` | 启用管理后台时由后台任务轮询并缓存 |
| `MOQCAST_RELAY_PRESSURE_URL`（Signaling 容器） | 未设置 | 启用 Relay 压力自适应，并覆盖共享统计源 URL；管理页与压力控制读取同一缓存 |

## 本地 Docker Compose

本地 compose 用于快速验证容器构建和进程启动。

启动：

```bash
docker compose up --build
```

访问：

```text
http://127.0.0.1:5173
```

注意：本地 compose 默认前端是 `http`，`getUserMedia` 在 `127.0.0.1` 属于浏览器允许的安全上下文，可以采集摄像头和麦克风。

### 本地 WebTransport 证书

Relay 首次启动时会在 `dev-certs/` 生成自签证书，并在日志里打印 SHA-256：

```text
MoqCast relay certificate SHA-256 bytes: [...]
```

本地 compose 会直接读取 `dev-certs/moqcast-relay.cert.pem`，并由 Signaling 自动计算 `media_certificate_hash`，Web Demo 会用 `serverCertificateHashes` 校验证书。

如果你替换了 Relay 证书文件，直接重启本地 compose 即可，无需再手动维护指纹。

## 公网 Docker Compose

公网 compose 必须设置 `MOQCAST_MEDIA_TOKEN_SECRET`；该值会同时注入 Signaling 与 Relay，二者不一致会使所有媒体连接被 Relay 拒绝。

生产环境建议额外设置 `MOQCAST_SESSION_CREATION_SECRET`，由 API gateway 代替浏览器调用 `/v1/session`，并注入已认证的 tenant/room/user headers。

公网部署建议使用一台 VPS 或云主机，因为 Relay 需要公网 UDP。确认安全组/防火墙放行：

| 端口 | 协议 | 用途 |
|---|---|---|
| `80` | TCP | 可选，用于证书签发或跳转 |
| `443` | TCP | Web 前端、信令 REST、WebSocket |
| `443` | UDP | WebTransport / HTTP3 / QUIC 媒体 |

信令服务提供 `GET /healthz`（进程存活）、`GET /readyz`（注册表完成恢复且控制面锁可用）和 Prometheus 文本格式的 `GET /metrics`（session、room、track 与 QoE 聚合窗口 gauge）。公网应仅通过受控的反向代理或内网暴露 metrics。

设置 `MOQCAST_RELAY_PRESSURE_URL` 后，Signaling 会每 2s 从 Relay stats 读取 per-track / per-subscriber 队列压力，并把压力聚合成 `publisher.adaptation.request` 发给目标发布端。这个开关独立于 `MOQCAST_ADMIN_SECRET`，不需要启用管理后台。管理后台同时启用时不会重复请求 Relay，而是读取同一份缓存和差值窗口；连续 6s 没有成功快照后，管理 API 会把 Relay 标记为不可用。

### 公网日志回收

服务端容器会保留 stdout/stderr，因此 Docker 里仍可直接用：

```bash
docker compose -f deploy/docker-compose.public.yml logs -f signaling relay
```

同时，`signaling` 和 `relay` 设置了 `MOQCAST_LOG_DIR=/var/log/moqcast`，并把容器目录映射到宿主机 `./logs`。Rust 服务会按 UTC 日期把 `tracing` 日志按天轮转写入：

```text
logs/signaling.log.YYYY-MM-DD
logs/relay.log.YYYY-MM-DD
```

公网压测后可以直接分析对应日期的文件：

```bash
mkdir -p logs
python3 scripts/analyze_cc_logs.py logs/signaling.log.$(date -u +%F)
```

脚本会从结构化日志里汇总：

- 最新 telemetry
- adaptation 次数和 source
- keyframe request 次数
- 最近几条 cc summary

管理后台同样会展示每个流的传输态分布，以及每流的 datagram 上行、datagram 下发、datagram 失败和 stream 下发计数，首页还能直接看正常 / guarded / congested / severe 的流数量，方便对照控制面判断。

## 管理后台

管理后台独立于 Web Demo，避免观众/发布者页面携带管理权限。Docker 本地模式访问 `http://127.0.0.1:5174`；公网模式访问 `https://<domain>/admin/`。

设置 `MOQCAST_ADMIN_SECRET` 后，管理员在页面中输入该值，后台会以 Bearer token 调用 Signaling 的只读 `/v1/admin/overview`。Signaling 后台任务在容器网络内每 2 秒查询并缓存 Relay stats；管理请求只读取缓存并输出 room、流、观看人数、队列和慢观看者汇总，不会同步等待 Relay。缓存超过 6 秒未更新时响应中的 `relay_available` 为 `false`；Relay `4444` 不需要对公网暴露。

编辑 [docker-compose.public.yml](../../deploy/docker-compose.public.yml)，把 `moq.example.com`、`ghcr.io/your-org`、`latest` 和 `change-me-media-token-secret` 改成实际公网域名、镜像仓库、镜像 tag 和共享媒体密钥。

准备证书：

```text
deploy/certs/fullchain.pem
deploy/certs/privkey.pem
```

在仓库根目录启动：

```bash
docker compose -f deploy/docker-compose.public.yml up -d
```

访问：

```text
https://moq.example.com
```

公网模式不建议继续用 localhost 自签证书。WebTransport 在浏览器里对证书校验非常敏感，公网测试优先使用真实域名证书。

## 镜像托管推荐

### 推荐 1：GHCR

GitHub Container Registry 适合这个项目的默认托管方案：

- 代码在 GitHub 时，GitHub Actions 构建和推送最自然。
- 可以使用 `ghcr.io/<owner>/moqcast-web`、`ghcr.io/<owner>/moqcast-admin`、`ghcr.io/<owner>/moqcast-signaling`、`ghcr.io/<owner>/moqcast-relay`。
- 支持 public/private package，适合 demo 和后续私有测试。

公网 compose 默认也按 GHCR 写：

```env
MOQCAST_IMAGE_REGISTRY=ghcr.io/your-org
```

官方文档：<https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry>

### 推荐 2：Docker Hub

Docker Hub 适合手动操作和最通用的 Docker 环境：

- 拉取体验最普遍。
- 对第三方机器或客户环境更熟悉。
- 免费额度和匿名拉取限制需要留意。

示例：

```env
MOQCAST_IMAGE_REGISTRY=docker.io/your-name
```

官方文档：<https://docs.docker.com/docker-hub/repos/>

### 推荐 3：阿里云 ACR

如果公网测试服务器主要在中国大陆，阿里云 ACR 更稳：

- 国内拉取速度通常更好。
- 适合后续部署到阿里云 ECS、ACK。
- 镜像命名会带地域 registry 地址。

示例：

```env
MOQCAST_IMAGE_REGISTRY=registry.cn-hangzhou.aliyuncs.com/your-namespace
```

官方文档：<https://www.alibabacloud.com/help/en/acr/>

## 构建和推送镜像

本地手动构建示例：

```bash
export MOQCAST_IMAGE_REGISTRY=ghcr.io/your-org
export MOQCAST_IMAGE_TAG=latest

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

## Docker 平台选择

可以托管前端和信令的平台很多，但 Relay 需要公网 UDP，这会筛掉不少平台。

| 平台 | 前端 | 信令 | Relay WebTransport | 结论 |
|---|---|---|---|---|
| VPS / 云主机 + Docker Compose | 可以 | 可以 | 可以 | MVP 公网测试首选 |
| Fly.io | 可以 | 可以 | 可评估 | 支持 UDP，但部署模型需要单独适配 |
| Railway | 可以 | 可以 | 不推荐 | 公网 UDP 能力不适合作为默认方案 |
| Render | 可以 | 可以 | 不推荐 | 更适合 HTTP 服务，不适合当前 Relay |

当前建议先用 VPS / 云主机 + Docker Compose。等链路稳定后，再评估 Fly.io 或 Kubernetes。

## 当前限制

- 公网 compose 假设 `443/tcp` 和 `443/udp` 可以同时绑定在同一台机器上。
- Nginx 当前使用已有证书文件，没有自动申请证书。
- Relay stats 保持内网；管理后台通过受 `MOQCAST_ADMIN_SECRET` 保护的 Signaling 聚合接口读取。生产环境仍建议再以 SSO、VPN 或反向代理 ACL 保护 `/admin/`。
- 当前媒体采用 stream/datagram 混合传输：音频优先 datagram，视频关键帧走可靠
  stream，视频 delta 默认 stream-first，并可切换 datagram-first 做弱网对照。可靠
  stream 路径仍可能受队头阻塞影响。
