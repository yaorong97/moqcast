# Docker 部署方案

最后更新：2026-10-01。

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

Docker 部署时最常调整的连接配置如下。Signaling/Relay 的环境变量及默认值以
[Signaling 配置](../../crates/moqcast-signaling/src/server/config.rs)和
[Relay 配置](../../crates/moqcast-relay/src/node/config.rs)为准；本地与公网示例分别见
[根目录 Compose](../../docker-compose.yml)和
[公网 Compose](../../deploy/docker-compose.public.yml)。测试参数见
[延迟自动化](../testing/latency-automation.md)。

### 前端

前端镜像启动时会生成 `/env.js`，因此同一个镜像可以用于本地和公网，不需要为了换域名重新构建。

可配置环境变量：

| 变量 | 本地示例 | 公网示例 |
|---|---|---|
| `MOQCAST_SIGNALING_BASE_URL` | `http://127.0.0.1:8080` | `https://moq.example.com` |
| `MOQCAST_SIGNALING_WS_URL` | `ws://127.0.0.1:8080/v1/ws` | `wss://moq.example.com/v1/ws` |
| `MOQCAST_RELAY_STATS_URL`（Web 容器） | 默认留空，使用 Admin Console | 通常留空，公网使用 Admin Console 观测 |

### Signaling 的 Relay 统计源

| 变量 | 默认值 | 作用 |
|---|---|---|
| `MOQCAST_RELAY_STATS_URL`（Signaling 容器） | `http://127.0.0.1:4444/stats` | 启用管理后台时由后台任务轮询并缓存 |
| `MOQCAST_RELAY_STATS_TOKEN` | 未设置 | Relay stats 监听非 loopback 地址时必填，Signaling 与 Relay 必须相同 |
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

本地 Compose 为容器间 Relay stats 配置了仅供开发使用的 token，并开启 Admin API；在管理后台输入 `local-dev-admin-secret` 可查看聚合统计。Web Demo 默认不再从浏览器直连 `/stats`，因为该接口要求 `x-moqcast-stats-token` 请求头。宿主机排查时可用 `curl -H 'x-moqcast-stats-token: local-dev-stats-token' http://127.0.0.1:4444/stats`。

### 本地 WebTransport 证书

Relay 首次启动时会在 `dev-certs/` 生成自签证书，并在日志里打印 SHA-256：

```text
MoqCast relay certificate SHA-256 bytes: [...]
```

本地 compose 会直接读取 `dev-certs/moqcast-relay.cert.pem`，并由 Signaling 自动计算 `media_certificate_hash`，Web Demo 会用 `serverCertificateHashes` 校验证书。

如果你替换了 Relay 证书文件，直接重启本地 compose 即可，无需再手动维护指纹。
Relay 只在证书或私钥缺失时生成新 identity；已有证书过期不会自动续期。重建本地证书后应同时重启 Relay 与 Signaling，让服务和返回的证书指纹保持一致。

## 公网 Docker Compose

公网 compose 必须设置 `MOQCAST_MEDIA_TOKEN_SECRET`；该值会同时注入 Signaling 与 Relay，二者不一致会使所有媒体连接被 Relay 拒绝。Relay stats 监听容器网络地址时还必须提供 `MOQCAST_RELAY_STATS_TOKEN`，公网 Compose 要求启动前在 shell 中设置该环境变量，并将其注入 Signaling 与 Relay。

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

编辑 [docker-compose.public.yml](../../deploy/docker-compose.public.yml)，把当前的 `www.moqcast.tech`、`ghcr.io/yaorong97`、`latest` 和 `change-me-media-token-secret` 改成实际公网域名、镜像仓库、镜像 tag 和共享媒体密钥。另需设置独立的 `MOQCAST_RELAY_STATS_TOKEN` 环境变量；不要与媒体 token secret 共用。

准备证书：

```text
deploy/certs/fullchain.pem
deploy/certs/privkey.pem
```

在仓库根目录设置 `MOQCAST_RELAY_STATS_TOKEN` 后启动。后续 Compose 运维命令也需要该变量；可在当前 shell 导出，或写入仓库根目录被 Git 忽略的 `.env` 文件：

```bash
docker compose -f deploy/docker-compose.public.yml up -d
```

访问：

```text
https://<your-domain>
```

公网模式不建议继续用 localhost 自签证书。WebTransport 在浏览器里对证书校验非常敏感，公网测试优先使用真实域名证书。

## 镜像与发布

公网 Compose 当前使用 GHCR 镜像。构建、推送、release tag 和 GitHub Actions 流程见
[发布与制品](release.md#镜像构建和发布)。当前工作流只发布制品，不自动部署；服务器需预装
Docker Engine 和 Compose plugin，准备证书与运行时密钥后手动执行 `pull` / `up`。
私有 GHCR package 还需要服务器使用具备 `read:packages` 权限的 token 登录。

Relay 需要可从公网访问的 UDP 端口；选择其他托管平台前先验证其 UDP 入站能力。

## 当前限制

- 公网 compose 假设 `443/tcp` 和 `443/udp` 可以同时绑定在同一台机器上。
- Nginx 当前使用已有证书文件，没有自动申请证书。
- Relay stats 保持内网；管理后台通过受 `MOQCAST_ADMIN_SECRET` 保护的 Signaling 聚合接口读取。生产环境仍建议再以 SSO、VPN 或反向代理 ACL 保护 `/admin/`。
- 当前媒体采用 stream/datagram 混合传输：音频优先 datagram，视频关键帧走可靠
  stream，视频 delta 默认 stream-first，并可切换 datagram-first 做弱网对照。可靠
  stream 路径仍可能受队头阻塞影响。
