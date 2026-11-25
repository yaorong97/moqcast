# 服务端部署

最后更新：2026-10-01。

本文按本地部署测试和公网部署组织服务端的 Docker Compose、镜像发布、运维与观测说明。
命令均在仓库根目录执行。

阅读入口：[本地部署测试](#本地部署测试) · [公网部署](#公网部署)。

## 本地部署测试

### 本地 Docker Compose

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

### WebTransport 证书

Relay 首次启动时会在 `.local/certs/` 生成自签证书，并在日志里打印 SHA-256：

```text
MoqCast relay certificate SHA-256 bytes: [...]
```

Signaling 启动时会读取宿主机 `.local/certs/moqcast-relay.cert.pem`（容器内为 `/certs/moqcast-relay.cert.pem`）并计算 `media_certificate_hash`。Web Demo 会用 `serverCertificateHashes` 校验证书。

如果你替换了 Relay 证书文件，直接重启本地 compose 即可，无需再手动维护指纹。
Relay 只在证书或私钥缺失时生成新 identity；已有证书过期不会自动续期。重建本地证书后应同时重启 Relay 与 Signaling，让服务和返回的证书指纹保持一致。

## 公网部署

### 镜像与入口

公网 Compose 使用 4 个业务镜像：

| 镜像 | Dockerfile | 运行内容 | 暴露端口 |
|---|---|---|---|
| `moqcast-web` | [apps/web-demo/Dockerfile](../../apps/web-demo/Dockerfile) | Nginx 托管 Web Demo 静态文件 | `80/tcp` |
| `moqcast-admin` | [apps/admin-console/Dockerfile](../../apps/admin-console/Dockerfile) | 只读服务端流量管理后台 | `80/tcp` |
| `moqcast-signaling` | [services/signaling/Dockerfile](../../services/signaling/Dockerfile) | Axum 信令 REST + WebSocket | `8080/tcp` |
| `moqcast-relay` | [services/relay/Dockerfile](../../services/relay/Dockerfile) | WebTransport / HTTP3 / QUIC Relay + stats | `4443/udp`、`4444/tcp` |

公网部署使用 [docker-compose.public.yml](../../deploy/docker-compose.public.yml)，并额外使用 [nginx.public.conf](../../deploy/nginx.public.conf) 做 HTTPS 入口。项目名固定为 `moqcast`，证书放在 `deploy/certs/`，日志写入仓库根目录的 `.local/logs/`。

- `443/tcp`：前端页面、管理后台、信令 REST、WebSocket。
- `443/udp`：Relay WebTransport / QUIC 媒体入口。

### 运行时配置

下表对照本地默认值与公网配置。Signaling/Relay 的环境变量及默认值以
[Signaling 配置](../../services/signaling/src/runtime/config.rs)和
[Relay 配置](../../services/relay/src/config.rs)为准；本地与公网示例分别见
[根目录 Compose](../../docker-compose.yml)和
[公网 Compose](../../deploy/docker-compose.public.yml)。测试参数见
[延迟自动化](../testing/latency-automation.md)。

Relay 使用专用线程接收 UDP 包并按 QUIC 连接分发，连接处理和媒体转发由业务线程池执行。

#### 资源准入与限流

连接配额在接受连接、创建处理任务之前执行，HTTP 配额也覆盖升级后的 WebSocket。

| 环境变量 | 默认值 | 作用 |
|---|---|---|
| `MOQCAST_RELAY_MAX_CONNECTIONS` | 8192 | Relay 媒体连接总数，包含握手中和未订阅连接 |
| `MOQCAST_RELAY_MAX_HANDSHAKES` | 128 | Relay 并发 WebTransport 握手数 |
| `MOQCAST_RELAY_HANDSHAKE_TIMEOUT_SECONDS` | 15 | QUIC/WebTransport 建立的总期限；随后 MOQT SETUP 另有 15 秒总期限 |
| `MOQCAST_SIGNALING_MAX_CONNECTIONS` | 8192 | Signaling HTTP/WebSocket 连接总数 |

Relay 转发规则通过 `PUT/GET/DELETE /v1/forwarding/{rule_id}` 动态管理，接口当前不做鉴权；每条规则只指定一个 track。

其余边界由服务端固定执行：

- Signaling 和 Relay stats HTTP 请求头读取期限为 10 秒；连接连续 30 秒没有读写时关闭并释放连接名额（包括 keep-alive 空闲、等待 body 或响应的阶段）；stats 最多 128 个连接。
  WebSocket 升级后不受 HTTP 空闲超时影响，由信令心跳检测失活连接。
  Signaling 请求处理（含 body 读取）限时 15 秒，JSON body 最大 64 KiB。
- 会话创建每进程每秒补充 100 个名额，允许瞬时 200 次；会话总数最多 16384，
  每租户 4096、每房间 1024、每租户内用户 16。速率或租户/房间/用户配额超限返回
  HTTP 429，进程总量耗尽返回 HTTP 503；删除或过期回收后可重新使用数量配额。
- catalog 每批最多 32 条、每发布者 32 条、每房间 256 条、全进程 8192 条 track；
  每房间估算内存预算 256 KiB、全进程 8 MiB。track 名最长 256 字节、kind 32 字节、
  codec 128 字节。批量更新超限时整批拒绝，不产生部分更新或广播。
- 房间 revision 历史最多保留 8192 个房间；达到上限后拒绝新房间的 catalog 发布，
  已有房间仍可更新。保留已有 revision，避免客户端同步游标倒退。
- WebSocket 单帧和单消息最大 64 KiB；每连接每秒补充 32 条消息/128 KiB，允许瞬时
  64 条/256 KiB。无效 JSON、二进制和控制消息也计入；超速以 1008 policy close 关闭，
  并清理会话及其发布的 track。单次发送最多等待 5 秒。
- 关键帧请求按租户、房间、发布者和 track 合并：首次立即转发，1 秒内重复请求不再转发。
  Linux 发布端另有 1 秒编码器请求冷却。

#### 前端

前端镜像启动时会生成 `/env.js`，因此同一个镜像可以用于本地和公网，不需要为了换域名重新构建。

可配置环境变量：

| 变量 | 本地示例 | 公网示例 |
|---|---|---|
| `MOQCAST_SIGNALING_BASE_URL` | `http://127.0.0.1:8080` | `https://moq.example.com` |
| `MOQCAST_SIGNALING_WS_URL` | `ws://127.0.0.1:8080/v1/ws` | `wss://moq.example.com/v1/ws` |
| `MOQCAST_RELAY_STATS_URL`（Web 容器） | 默认留空，使用 Admin Console | 通常留空，公网使用 Admin Console 观测 |

#### Signaling 的 Relay 统计源

| 变量 | 默认值 | 作用 |
|---|---|---|
| `MOQCAST_RELAY_STATS_URL`（Signaling 容器） | `http://127.0.0.1:4444/stats` | 启用管理后台时由后台任务轮询并缓存 |
| `MOQCAST_RELAY_STATS_TOKEN` | 未设置 | Relay stats 监听非 loopback 地址时必填，Signaling 与 Relay 必须相同 |
| `MOQCAST_RELAY_PRESSURE_URL`（Signaling 容器） | 未设置 | 启用 Relay 压力自适应，并覆盖共享统计源 URL；管理页与压力控制读取同一缓存 |

### 公网 Docker Compose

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

#### 公网日志回收

服务端容器会保留 stdout/stderr，因此 Docker 里仍可直接用：

```bash
docker compose -f deploy/docker-compose.public.yml logs -f signaling relay
```

同时，`signaling` 和 `relay` 设置了 `MOQCAST_LOG_DIR=/var/log/moqcast`，并把容器目录映射到仓库根目录的 `.local/logs/`。Rust 服务会按 UTC 日期把 `tracing` 日志按天轮转写入：

```text
.local/logs/signaling.log.YYYY-MM-DD
.local/logs/relay.log.YYYY-MM-DD
```

公网压测后可以直接分析对应日期的文件：

```bash
python3 scripts/analyze_cc_logs.py ".local/logs/signaling.log.$(date -u +%F)"
```

脚本会从结构化日志里汇总：

- 最新 telemetry
- adaptation 次数和 source
- keyframe request 次数
- 最近几条 cc summary

管理后台同样会展示每个流的传输态分布，以及每流的 datagram 上行、datagram 下发、datagram 失败和 stream 下发计数，首页还能直接看正常 / guarded / congested / severe 的流数量，方便对照控制面判断。

#### 管理后台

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

#### 当前限制

- 公网 compose 假设 `443/tcp` 和 `443/udp` 可以同时绑定在同一台机器上。
- Nginx 当前使用已有证书文件，没有自动申请证书。
- Relay stats 保持内网；管理后台通过受 `MOQCAST_ADMIN_SECRET` 保护的 Signaling 聚合接口读取。生产环境仍建议再以 SSO、VPN 或反向代理 ACL 保护 `/admin/`。
- 当前媒体采用 stream/datagram 混合传输：音频优先 datagram，视频关键帧走可靠
  stream，视频 delta 默认 stream-first，并可切换 datagram-first 做弱网对照。可靠
  stream 路径仍可能受队头阻塞影响。

### 统一版本和发布标签

根目录 [Cargo.toml](../../Cargo.toml) 的 `workspace.package.version` 是所有制品的版本来源。
匹配的 `v<version>` tag 会触发服务端镜像与 Ubuntu 客户端 `.deb` 发布；发布前先让 CI 通过。

推荐从 [Create release tag](../../.github/workflows/create-release-tag.yml) 手动选择
patch/minor/major。本地也可在干净且与 `origin/main` 一致的工作区运行：

```bash
sh scripts/release/create-release-tag.sh patch
```

脚本更新 `Cargo.toml`/`Cargo.lock`，创建 release commit 和 annotated tag，默认不 push；
确认后可显式使用 `--push`。

### 镜像发布

#### 服务端镜像

`v*` tag 会并行构建 `web`、`admin`、`signaling` 和 `relay` 四个 linux/amd64
GHCR 镜像，写入版本号与 commit SHA tag；稳定版本另外更新 `latest`。服务端部署、
环境变量、TLS 和服务器侧准备见[公网部署](#公网部署)。

#### 镜像构建和发布

在仓库根目录手动构建的示例。将 registry 地址改为有推送权限的仓库：

```bash
export MOQCAST_IMAGE_REGISTRY=ghcr.io/yaorong97
export MOQCAST_IMAGE_TAG="$(sh -c '. scripts/release/version.sh; workspace_version "$PWD"')"

docker build -f apps/web-demo/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-web:$MOQCAST_IMAGE_TAG .
docker build -f apps/admin-console/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-admin:$MOQCAST_IMAGE_TAG .
docker build -f services/signaling/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-signaling:$MOQCAST_IMAGE_TAG .
docker build -f services/relay/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-relay:$MOQCAST_IMAGE_TAG .

docker push $MOQCAST_IMAGE_REGISTRY/moqcast-web:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-admin:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-signaling:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-relay:$MOQCAST_IMAGE_TAG
```

仓库已提供 GitHub Actions 工作流：

- [CI](../../.github/workflows/ci.yml)：Pull Request 和常用分支执行 Rust 检查与测试、Python 测试工具回归、Web SDK 类型检查、两个前端构建及 SDK/Demo 测试，并构建 Relay 和 Signaling 镜像验证 Dockerfile，不推送镜像。
- [Create release tag](../../.github/workflows/create-release-tag.yml)：手动触发后按 `patch`、`minor` 或 `major` 递增 `workspace.package.version`，由 Cargo 自动同步所有 workspace 成员的锁文件条目，校验锁文件后提交版本变更并推送 `v<version>` tag。
- [Publish server images](../../.github/workflows/publish-images.yml)：推送与根 `Cargo.toml` 版本匹配的 `v*` tag 时，构建并推送 `web`、`admin`、`signaling`、`relay` 四个镜像到 GHCR；镜像会带版本号和提交 SHA 标签，正式版 tag 还会更新 `latest`。
- 普通 `main` push 只做 CI 校验，不发布镜像、不生成 `.deb` 包，也不自动部署。

服务端镜像、Linux 客户端及 `.deb` 发布构建均使用 `cargo build --locked`；
`Cargo.lock` 与 manifest 不一致时立即失败，不在构建时自动修正锁文件。

手动发版 workflow 需要仓库 Secrets 中配置 `RELEASE_TAG_TOKEN`，使用具备 `contents:write` 权限的 fine-grained PAT。只使用默认 `GITHUB_TOKEN` 推送 tag 时，GitHub 通常不会继续触发镜像和 `.deb` 发布 workflow。

当前 workflow 不执行 SSH 或自动部署。服务器需要预装 Docker Engine 和 Docker Compose
plugin，并由运维人员准备 Compose 文件、证书和运行时 secret 后执行 `pull` / `up`。
如果 GHCR package 是私有的，服务器还需使用具备 `read:packages` 权限的 token 执行
`docker login ghcr.io`；公开 package 不需要读取 token。

回滚步骤和协议版本注意事项见[运维手册](#回滚)。

### 运维手册

本文面向当前 Docker Compose 单节点部署。多节点故障转移尚未实现，任何 Relay 或
Signaling 重启都会中断对应实时连接，客户端需要重新创建 session。

以下 Compose 命令均在仓库根目录执行，并要求当前 shell 已设置
`MOQCAST_RELAY_STATS_TOKEN`，或在仓库根目录的 Git 忽略文件 `.env` 中提供该变量。

#### 发布前检查

1. 镜像 tag 固定为版本号或 commit SHA，不以 `latest` 作为唯一回滚依据；
2. Signaling 与 Relay 使用相同的 `MOQCAST_MEDIA_TOKEN_SECRET`；
3. `MOQCAST_SESSION_CREATION_SECRET`、`MOQCAST_ADMIN_SECRET` 和媒体 secret 相互独立；
4. Relay certificate/key 与 `MOQCAST_MEDIA_ENDPOINT` 的公网域名匹配；
5. `443/tcp`、`443/udp` 已放行，Relay stats 端口未公开；
6. registry 的 Compose 命名卷、宿主机 `.local/logs/` 和 `deploy/certs/` 已准备好；
7. health、ready 和一次真实 session 创建均通过。

服务变量、默认值和部署文件见上文[公网部署](#公网部署)。

#### 健康判断

| 检查 | 成功含义 | 不保证 |
|---|---|---|
| Signaling `/healthz` | HTTP 进程可响应 | registry、Relay 或媒体链路可用 |
| Signaling `/readyz` | 未关闭且 session/room/QoE 锁可用 | Relay stats 新鲜或公网 UDP 可达 |
| Relay `/healthz` | stats HTTP 进程可响应 | WebTransport UDP 从公网可达 |
| Relay `/stats` | stats 可序列化 | 当前一定有 Publisher/Subscriber |
| Admin `relay_available` | Signaling 最近 6 秒收到成功快照 | 浏览器端媒体一定正常 |

公网 smoke test 还应创建 session、建立 WebSocket，并至少完成一次 publish/subscribe。
只检查 HTTP 200 不能证明 UDP/QUIC 路径可用。

#### 常用诊断

```bash
docker compose -f deploy/docker-compose.public.yml ps
docker compose -f deploy/docker-compose.public.yml logs --since 15m signaling relay
curl -fsS https://moq.example.com/healthz
```

Relay stats 只在受信任的容器网络检查。下列命令要求当前 shell 已导出
`MOQCAST_RELAY_STATS_TOKEN`；Compose 自动读取 `.env` 不会把变量导出到 shell：

```bash
docker network ls
docker run --rm --network moqcast_default \
  curlimages/curl:8.12.1 -fsS \
  -H "x-moqcast-stats-token: ${MOQCAST_RELAY_STATS_TOKEN:?export token first}" \
  http://relay:4444/stats
```

把 `moqcast_default` 替换为 `docker network ls` 显示的实际 Compose network。当前服务
镜像不安装 `curl`，因此应从同一 network 的临时诊断容器发起请求，不要把
`4444/tcp` 暴露到公网。

日志启用 `MOQCAST_LOG_DIR` 后按 UTC 日期写入，但服务本身不删除旧文件。宿主机必须
配置 logrotate、journald 限额或定期归档，并监控磁盘空间。

#### Relay 不可用

当 Admin 显示 `relay_available=false`：

1. 检查 Relay 容器是否运行以及 `/healthz`；
2. 从 Signaling 所在网络访问配置的 `/stats` URL；
3. 核对 `MOQCAST_RELAY_PRESSURE_URL` 是否覆盖了 `MOQCAST_RELAY_STATS_URL`；
4. 检查 Signaling 日志中的请求、JSON/schema 或超时错误；
5. Relay 恢复后等待下一次 2 秒轮询，成功快照会自动恢复可用状态。

管理 API 和 pressure controller 共用缓存，不应通过增加第二个轮询器规避问题。

#### Registry 备份与恢复

`MOQCAST_REGISTRY_PATH` 只保存 room revision 游标，不保存活跃 track 或 session。公网
Compose 将 `/var/lib/moqcast` 放在 `moqcast_signaling-data` 命名卷中，不对应宿主机的
`/opt/moqcast/data`。先优雅停止 Signaling，确保最后一次 snapshot 已刷新，再从已停止的
容器复制文件：

```bash
mkdir -p artifacts/backups
docker compose -f deploy/docker-compose.public.yml stop signaling
registry_container="$(docker compose -f deploy/docker-compose.public.yml ps -a -q signaling)"
registry_backup="artifacts/backups/registry-$(date -u +%Y%m%dT%H%M%SZ).json"
docker cp "$registry_container:/var/lib/moqcast/registry.json" "$registry_backup"
docker compose -f deploy/docker-compose.public.yml start signaling
```

恢复前保留当前文件的副本并验证备份 JSON；然后停止 Signaling，将备份复制回容器内
同一个卷路径，再启动服务。[`docker cp`](https://docs.docker.com/reference/cli/docker/container/cp/) 支持已停止的容器，容器重建后命名卷仍保留。
文件缺失、损坏或版本不支持时，Signaling 会记录
告警并以空 catalog 启动；客户端仍需重新创建 session 和重新发布 track。

#### Secret 轮换

媒体 secret 同时参与签发和验证，不能只更新一个服务：

1. 选择维护窗口；
2. 同时更新 Signaling 和 Relay 的 `MOQCAST_MEDIA_TOKEN_SECRET`；
3. 重建两个容器；
4. 重新创建所有 session；
5. 验证旧 token 被拒绝、新 token 可连接。

当前没有双 secret 过渡期，轮换会中断活跃媒体连接。Admin secret 和 session creation
secret 可独立轮换，但使用旧值的管理页面或 gateway 请求会立即失败。

#### TLS 证书轮换

1. 原子替换宿主机 `fullchain.pem` 和 `privkey.pem`；
2. 重启 Nginx 和 Relay；
3. 确认 Signaling 返回的媒体 endpoint 和 certificate hash 与新证书一致；
4. 用真实浏览器重新建立 WebTransport，而不是只用 TCP TLS 检查。

公网 Compose 中 Signaling 不挂载 Relay 证书，因此通常不返回开发用
`serverCertificateHashes`；浏览器依赖公信 CA。使用显式
`MOQCAST_MEDIA_CERTIFICATE_HASH` 的环境必须同步更新 hash。

#### 优雅停止与重启

Signaling 收到 SIGTERM 后停止接收新请求、通知后台任务、等待退出并刷新 catalog。
优先使用 Compose stop/up，不要直接终止进程。Relay 当前没有跨进程连接恢复；重启后
Publisher 和 Subscriber 都必须重连。

推荐重启后验证顺序：Relay health -> Signaling ready -> session 创建 -> publish ->
subscribe -> Admin/metrics。

#### 回滚

把四个业务镜像都切回同一已验证版本或同一 release tag，再执行：

```bash
docker compose -f deploy/docker-compose.public.yml pull
docker compose -f deploy/docker-compose.public.yml up -d
```

协议或 payload version 发生变化时，不支持只回滚某一个服务。版本边界见
[MOQT profile 与媒体对象格式](../protocol/moqt-profile.md#版本演进与兼容边界)。回滚后检查 registry schema、session 创建和真实媒体
互通，不要只看容器状态。

### 观测接口

本文说明当前单节点服务的 health、metrics、Relay stats 和 Admin overview。Relay stats
的机器契约由 `schemas/protocol/v1/relay-stats-response.schema.json` 定义。

#### 端点

| 服务 | 端点 | 鉴权 | 用途 |
|---|---|---|---|
| Signaling | `GET /healthz` | 无 | 进程存活 |
| Signaling | `GET /readyz` | 无 | shutdown 与核心 registry lock 检查 |
| Signaling | `GET /metrics` | 无 | Prometheus 文本指标 |
| Signaling | `GET /v1/admin/overview` | Admin Bearer token | room/stream/Relay 聚合视图 |
| Relay stats server | `GET /healthz` | 无 | stats HTTP 进程存活 |
| Relay stats server | `GET /stats` | 配置 token 时要求 `x-moqcast-stats-token`；非 loopback 监听必须配置 token | 版本化 Relay JSON stats |

这些端点的“无鉴权”不表示应公开到互联网。生产环境只应公开必要的 Signaling API，
`/metrics`、Relay stats 和 readiness 应通过内网、反向代理 ACL、VPN 或监控网络访问。

#### Signaling health 与 readiness

`/healthz` 返回文本 `ok`，只证明事件循环仍能处理 HTTP。

`/readyz` 在以下条件全部满足时返回 `200 ok`：

- 服务尚未进入 shutdown；
- session registry lock 可用；
- room registry lock 可用；
- QoE controller lock 可用。

它不检查 Relay、公网 UDP、证书、数据库或浏览器媒体链路。失败时返回 503。

#### Signaling metrics

`/metrics` 当前暴露四个 gauge：

| 指标 | 含义 |
|---|---|
| `moqcast_signaling_active_sessions` | 内存中的活跃 signaling session 数 |
| `moqcast_signaling_rooms` | room catalog 数 |
| `moqcast_signaling_tracks` | track catalog entry 数 |
| `moqcast_signaling_qoe_track_windows` | 活跃 QoE 聚合窗口数 |

当前没有请求时延、错误率或 Relay 网络指标。采集端不得把缺失指标解释为零错误。

#### Relay stats

`/stats` 返回 `RelayStatsResponse`，必须先校验 `schema_version`。Web SDK 提供
`validateRelayStatsResponse()`。

##### 累计计数

下列字段从 Relay 进程启动起累计，重启后归零：

- `publisher_connections`、`subscriber_connections`、`dropped_subscribers`；
- `ingested_objects/bytes`、`fanout_objects/bytes`、`replay_objects/bytes`；
- `queued_fanout_objects`、`subscriber_queue_dropped_*`、`slow_subscribers`、
  `slow_subscriber_disconnects`；
- `ingested_datagram_*`、`fanout_datagram_objects`、
  `fanout_datagram_send_failures`、`fanout_stream_objects`；
- `track_stats` 中对应的 ingest/fanout/queue/drop/slow/transport 字段。

累计值不能直接作为当前压力。Signaling 会计算相邻成功快照的差值；首个快照只建立
基线，计数器变小则视为 Relay 重启或重置并重新建立窗口。

##### 当前状态

- `active_publishers`、`active_subscribers` 是当前活跃数量；
- `replay_groups` 是当前缓存 group 列表及对象/字节数；
- `subscriber_stats` 是当前 subscriber 列表；其中 `queued_objects`、`queued_bytes`、
  `slow_strikes` 和 `closed` 是当前状态，其余为该 subscriber 生命周期累计值。

`namespace` 使用 `tenant/{tenant}/room/{room}/publisher/{publisher}`，`track` 是应用
track 名。Track Alias 是 session-local wire 值，不出现在该接口中。

#### Admin overview

只有设置 `MOQCAST_ADMIN_SECRET` 才启用 `/v1/admin/overview`：

- 未启用时返回 404；
- Bearer token 缺失或不匹配时返回 401；
- room registry 不可用时返回 503；
- 成功时返回当前 catalog 与最近 Relay cache 的投影。

顶层包含 Relay 可用状态、活跃 publisher/subscriber、ingest/fanout、慢观看者、四种
transport state 计数和 `rooms`。每个 stream 包含 publisher、track、codec、观看人数、
当前队列、累计传输计数及 `normal|guarded|congested|severe`。

Admin 请求不访问 Relay。Signaling 每 2 秒轮询一次共享 stats 来源；连续 6 秒没有
成功快照时 `relay_available=false`，Relay 派生字段回退为零，但 room/track catalog
仍可返回。下次成功轮询会自动恢复。

#### 采集和告警建议

- 分别告警 Signaling readiness、Relay health 和 Admin `relay_available`；
- 对累计计数先做 rate/delta，再设置 drop、slow 或 datagram failure 告警；
- 监控 active publisher/subscriber 与 catalog stream 是否长期不一致；
- 把镜像 tag、commit 和 Relay 启动时间作为外部标签，避免跨重启错误拼接 counter；
- 媒体质量结论应结合客户端 QoE，不能只依赖服务端 stats。
