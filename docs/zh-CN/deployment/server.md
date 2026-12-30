# 服务端部署

[English](../../deployment/server.md) · **简体中文** · [文档导航](../README.md)

本文按本地部署测试和公网部署组织服务端的 Docker Compose、镜像发布、运维与观测说明。
本地测试与发布脚本在仓库根目录执行。公网 Compose 命令在部署副本的根目录执行。

[本地部署测试](#本地部署测试) · [使用 Cargo 运行](#使用-cargo-运行) · [公网部署](#公网部署) · [运维手册](#运维手册) · [观测接口](#观测接口)

## 本地部署测试

### 本地 Docker Compose

在仓库根目录执行。[本地 Compose](../../../docker-compose.yml) 会把端口发布到宿主机网络接口，且使用公开的开发密钥。请限制外部访问，仅在可信开发环境中使用。

```sh
docker compose up --build
```

在另一个终端等待 Signaling 返回 `ok`。首次获取 Relay 证书指纹前，检查可能返回 503。

```sh
curl -fsS --retry 10 --retry-delay 1 --retry-connrefused http://127.0.0.1:8080/readyz
```

| 地址 | 用途 |
| --- | --- |
| [Web Demo](http://127.0.0.1:5173) | 按[快速开始](../../../README.zh-CN.md#快速开始)在两个窗口中发布和观看。浏览器允许在本机回环地址采集音视频。 |
| [管理后台](http://127.0.0.1:5174) | 输入 `local-dev-admin-secret` 查看房间和流。 |
| `127.0.0.1:8080/tcp` | Signaling REST 和 WebSocket |
| `127.0.0.1:4443/udp` | Relay WebTransport 媒体入口 |
| `127.0.0.1:4444/tcp` | Relay 健康检查、统计和管理接口 |

在宿主机使用开发令牌查看 Relay 统计。

```sh
curl -fsS -H 'x-moqcast-stats-token: local-dev-stats-token' http://127.0.0.1:4444/stats
```

在仓库根目录执行 `docker compose down` 停止服务。重建容器后，宿主机的 `.local/certs/`、`.local/logs/` 和 `.local/data/` 仍会保留。

### WebTransport 证书

Relay 在证书或私钥缺失时生成自签证书。设置 `relay.certificate_hash_enabled: true` 且未显式指定指纹时，Signaling 每 2 秒携带统计令牌，从 Relay 管理地址请求 `/v1/media/certificate-hash`。Web Demo 使用会话返回的 `media_certificate_hash` 设置 WebTransport 的 `serverCertificateHashes`。[原生 CLI](../../../apps/cli/README.zh-CN.md#准备本地配置) 需要单独配置证书信任。

首次获取成功前或连续 6 秒未刷新时，`/readyz` 和创建会话均返回 503。检查 Relay 日志、统计地址和令牌。已有证书过期时需要自行更换，替换证书和私钥后重启 Relay，再次等待服务就绪。

## 使用 Cargo 运行

在仓库根目录复制配置，保留 Compose 模板中的容器路径不变。所有文件内的相对路径均以 YAML 所在目录为基准，命令行传入的配置路径以启动目录为基准。

```sh
mkdir -p .local/config .local/certs .local/data .local/logs
cp -n deploy/config/*.local.yaml .local/config/
```

只修改 `.local/config/` 下的副本，现有副本不会被覆盖。

- Relay 的 `tls.cert_pem` 和 `tls.key_pem` 分别改为 `../certs/moqcast-relay.cert.pem` 和 `../certs/moqcast-relay.key.pem`。
- Signaling 的 `registry_path` 改为 `../data/registry.json`，`relay.stats_url` 改为 `http://127.0.0.1:4444/stats`。
- 两个服务的 `logging.directory` 均改为 `../logs`。设为 `null` 时只输出到控制台。

先停止占用相同端口的容器，再分别在两个终端启动 Relay 和 Signaling。

```sh
cargo run --locked -p moqcast-relay -- -c .local/config/moqcast-relay.local.yaml
```

```sh
cargo run --locked -p moqcast-signaling -- -c .local/config/moqcast-signaling.local.yaml
```

检查 `http://127.0.0.1:8080/readyz`。证书发现过程见[本地部署](#webtransport-证书)。如果客户端已信任证书且证书与媒体地址匹配，将 `relay.certificate_hash_enabled` 设为 `false`。YAML 不展开环境变量，修改后重启服务。

## 公网部署

### 镜像与入口

公网 Compose 使用 4 个业务镜像：

| 镜像 | Dockerfile | 运行内容 | 暴露端口 |
|---|---|---|---|
| `moqcast-web` | [apps/web-demo/Dockerfile](../../../apps/web-demo/Dockerfile) | Nginx 托管 Web Demo 静态文件 | `80/tcp` |
| `moqcast-admin` | [apps/admin-console/Dockerfile](../../../apps/admin-console/Dockerfile) | 只读服务端流量管理后台 | `80/tcp` |
| `moqcast-signaling` | [services/Dockerfile](../../../services/Dockerfile)（`signaling`） | Axum 信令 REST + WebSocket | `8080/tcp` |
| `moqcast-relay` | [services/Dockerfile](../../../services/Dockerfile)（`relay`） | WebTransport / HTTP3 / QUIC Relay + stats | `4443/udp`、`4444/tcp` |

公网部署使用 [docker-compose.public.yml](../../../deploy/docker-compose.public.yml)，并额外使用 [nginx.public.conf](../../../deploy/nginx.public.conf) 做 HTTPS 入口。项目名固定为 `moqcast`，证书放在 `deploy/certs/`，日志写入部署副本根目录的 `.local/logs/`。

- `443/tcp`：前端页面、管理后台、信令 REST、WebSocket。
- `443/udp`：Relay WebTransport / QUIC 媒体入口。

### 运行时配置

Signaling 与 Relay 只支持 YAML 文件配置，启动时必须传入 `-c / --config`。原业务命令行参数、`MOQCAST_*` 环境变量及 `RUST_LOG` 不再参与服务端配置。配置示例见 [deploy/config](../../../deploy/config)，字段及默认值以
[Signaling 配置](../../../services/signaling/src/config.rs)和
[Relay 配置](../../../services/relay/src/config.rs)为准；本地与公网示例分别见
[根目录 Compose](../../../docker-compose.yml)和
[公网 Compose](../../../deploy/docker-compose.public.yml)。测试参数见
[延迟自动化](../testing/latency-automation.md)。

监听配置只填写端口（1–65535），服务固定绑定所有 IPv4 网卡 `0.0.0.0`：Relay 使用 `listen.media_port: 4443`（QUIC/UDP）和 `listen.stats_port: 4444`（HTTP 统计及转发管理），Signaling 使用 `listen.port: 8080`（HTTP/WebSocket）。Relay 的 `auth.stats_token` 必填，旧字段 `addr`、`stats_addr` 不再接受。对外映射端口仍由 Compose 的 `ports` 控制。

YAML 按用途分组；下文的点号表示分组下的字段，例如 `relay.stats_url` 对应 `relay:` 下的 `stats_url:`。Relay 使用 `listen / tls / auth / limits / logging`，Signaling 使用 `listen / relay / auth / video / logging`，`registry_path` 保留在顶层。只接受分组后的字段；省略分组或组内部分字段时采用原有默认值，未知字段和重复键在每一层都会被拒绝。

Relay 使用专用线程接收 UDP 包并按 QUIC 连接分发，连接处理和媒体转发由业务线程池执行。

宿主机直接运行时，按[使用 Cargo 运行](#使用-cargo-运行)准备独立的配置副本。已编译的二进制或 systemd 服务也可传入绝对路径。

```sh
./target/debug/moqcast-relay-node -c /absolute/path/moqcast-relay.local.yaml
./target/debug/moqcast-signaling-server -c /absolute/path/moqcast-signaling.local.yaml
```

文件内所有相对路径（包括证书、私钥、registry 和日志目录）均相对于 YAML 所在目录；命令行 `-c` 的相对路径仍相对于启动目录。未知字段、重复键、类型错误、非法配额和不存在的配置文件会使启动失败。省略字段采用内置默认值，`null` 用于关闭可选项。配置不支持环境变量替换；修改后重启服务。

每个服务只维护 local/public 两份 YAML，均直接纳入 Git 管理。本地 Compose 使用 `moqcast-relay.local.yaml` 和 `moqcast-signaling.local.yaml`，容器路径与 YAML 中的绝对路径对应。宿主机直接运行前按上文调整路径和统计地址。使用受系统信任的本地证书时，在同一个 Signaling local 文件中将 `relay.certificate_hash_enabled` 设为 `false`。前端容器的环境变量机制保持原样。

#### 资源准入与限流

连接配额在接受连接、创建处理任务之前执行，HTTP 配额也覆盖升级后的 WebSocket。

| YAML 字段 | 默认值 | 作用 |
|---|---|---|
| `limits.max_connections` | 8192 | Relay 媒体连接总数，包含握手中和未订阅连接 |
| `limits.max_handshakes` | 128 | Relay 并发 WebTransport 握手数 |
| `limits.handshake_timeout_seconds` | 15 | QUIC/WebTransport 建立的总期限；随后 MOQT SETUP 另有 15 秒总期限 |
| `listen.max_connections` | 8192 | Signaling HTTP/WebSocket 连接总数 |

Relay 转发规则通过 `PUT/GET/DELETE /v1/forwarding/{rule_id}` 动态管理，每条规则只指定一个 track。所有转发管理请求都必须携带与 Relay 的 `auth.stats_token` 匹配的 `x-moqcast-stats-token` 请求头。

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
- 活跃房间与空房间的 revision 记录合计最多 8192 条。满额时，新房间通过发布校验后
  回收最早清空的房间记录。全部房间都活跃时，仍会拒绝新房间发布。已回收的房间
  重新发布时从已回收记录的最高 revision 继续递增。
- WebSocket 单帧和单消息最大 64 KiB；每连接每秒补充 32 条消息/128 KiB，允许瞬时
  64 条/256 KiB。无效 JSON、二进制和控制消息也计入；超速以 1008 policy close 关闭，
  并清理会话及其发布的 track。单次发送最多等待 5 秒。
- 关键帧请求按租户、房间、发布者和 track 合并：首次立即转发，1 秒内重复请求不再转发。
  Linux 发布端另有 1 秒编码器请求冷却。

#### 前端

Web Demo 和 Admin Console 默认使用当前页面的 origin 作为信令地址，通过 `/v1/` 访问 HTTP API，WebSocket 使用同一入口的 `/v1/ws`。前端不需要配置 Signaling 的公网域名或 8080 端口；Signaling YAML 中没有前端地址或 CORS 配置。

- 公网：入口 Nginx 将 `/v1/` 转发到 `signaling:8080`，保留 WebSocket 升级头。
- 本地 Compose：Web 和 Admin 容器的 Nginx 将 `/v1/` 转发到 `signaling:8080`。
- 本地开发：5173、5174 端口的 Vite 将 `/v1` 转发到 `127.0.0.1:8080`，支持 WebSocket。

前端 `/env.js` 默认不指定信令地址，同一个镜像可直接用于本地和公网。原生 CLI 仍可直接访问 Signaling 的监听地址。前端如显式覆盖信令 URL，需要指向具有 `/v1/` 代理的同源入口；直接跨域访问 Signaling 不受支持。

Web Demo 默认不从浏览器直连 Relay stats；管理后台通过同源 `/v1/admin/overview` 获取聚合统计。

#### Signaling 的 Relay 统计源

| YAML 字段 | 默认值 | 作用 |
|---|---|---|
| `relay.stats_url`（Signaling YAML） | `http://127.0.0.1:4444/stats` | 后台任务持续轮询并缓存，管理后台与压力感知共用 |
| `relay.stats_token` | 未设置 | Signaling 发给 Relay 的密钥；与 Relay YAML 中的 `auth.stats_token` 相同，必填 |

### 公网 Docker Compose

在仓库根目录执行以下命令，只把 [Compose 文件](../../../deploy/docker-compose.public.yml)、Nginx 配置和[公网模板](../../../deploy/config)复制到 Git 工作区以外的部署目录。命令会保留已有副本。

```sh
umask 077
dest="$HOME/moqcast-deploy"
mkdir -p "$dest/deploy/config" "$dest/deploy/certs"
cp -n deploy/docker-compose.public.yml deploy/nginx.public.conf "$dest/deploy/"
cp -n deploy/config/*.public.yaml "$dest/deploy/config/"
cd "$dest"
```

在部署副本的 `deploy/config/moqcast-relay.public.yaml` 和 `deploy/config/moqcast-signaling.public.yaml` 中设置相同的 `auth.media_token_secret`，并将 Relay 的 `auth.stats_token` 与 Signaling 的 `relay.stats_token` 设置为相同的独立密钥。替换文件中的占位密钥和域名，再启动 Compose。密钥全部从配置文件读取，不读取环境变量或 `.env`。

开放服务前请限制访问者范围，或设置独立的会话创建密钥并配置[认证网关](#会话创建)。

公网部署建议使用一台 VPS 或云主机，因为 Relay 需要公网 UDP。确认安全组/防火墙放行：

| 端口 | 协议 | 用途 |
|---|---|---|
| `80` | TCP | 可选，用于证书签发或跳转 |
| `443` | TCP | Web 前端、信令 REST、WebSocket |
| `443` | UDP | WebTransport / HTTP3 / QUIC 媒体 |

信令服务提供 `GET /healthz`（进程存活）、`GET /readyz`（注册表完成恢复且控制面锁可用）和 Prometheus 文本格式的 `GET /metrics`（session、room、track 与 QoE 聚合窗口 gauge）。公网应仅通过受控的反向代理或内网暴露 metrics。

Signaling 默认持续每 2s 从 `relay.stats_url` 读取 per-track / per-subscriber 队列压力，并把压力聚合成 `publisher.adaptation.request` 发给目标发布端，不依赖 `auth.admin_secret`，不需要启用管理后台。是否执行码率、帧率和分辨率调整由推流客户端决定：CLI 的 `rate_control.mode`、Web 的 `rateControlMode` 设为 `enforced` 才执行自动调整；`shadow` 只观测，`off` 关闭速率估算，二者都继续接收压力信号。管理后台同时启用时不会重复请求 Relay，而是读取同一份缓存和差值窗口；连续 6s 没有成功快照后，管理 API 会把 Relay 标记为不可用。

#### 会话创建

`auth.session_creation_secret: null` 时，Signaling 接受请求中指定的身份。需要鉴权时，应设置独立密钥，将 `POST /v1/session` 交给可信网关，并阻止客户端绕过网关。网关先验证用户身份、房间和角色权限，再覆盖客户端提供的身份头并写入以下请求头。

```http
Authorization: Bearer <session_creation_secret>
x-moqcast-tenant-id: demo
x-moqcast-room-id: live_123
x-moqcast-user-id: web_viewer
x-moqcast-publisher-id: web_publisher
```

[身份处理逻辑](../../../services/signaling/src/session/auth.rs)要求两种角色都提供四个身份字段，并以请求头覆盖正文。订阅端使用最后一个字段选择目标发布者。发布端以认证用户作为发布者，目标字段会被清空。随附的 Nginx 配置不会注入这些请求头，单独开启密钥会导致普通客户端请求返回 401。

两端的 `auth.media_token_secret` 应一致。媒体令牌有效期由 Signaling 的 `auth.media_token_ttl_seconds` 指定，模板为 3600 秒。`auth.admin_secret: null` 会关闭管理 API。`video` 下的 `max_width`、`max_height`、`max_fps` 和 `max_bitrate_bps` 可限制发布参数，`null` 表示不额外限制对应字段。

#### 启动与验证

在部署副本的 [docker-compose.public.yml](../../../deploy/docker-compose.public.yml) 中确认镜像仓库和版本。在 Signaling 的 `relay.media_endpoint` 中填写实际公网媒体地址。不要与媒体 token secret 共用 stats token。Compose 通过只读挂载配置文件及 `command: ["-c", "/etc/moqcast/<service>.yaml"]` 启动服务。

准备证书：

```text
deploy/certs/fullchain.pem
deploy/certs/privkey.pem
```

准备好配置文件及证书后，在部署副本的根目录（包含 `deploy/` 的目录）启动服务。

```bash
docker compose -f deploy/docker-compose.public.yml config -q
docker compose -f deploy/docker-compose.public.yml pull
docker compose -f deploy/docker-compose.public.yml up -d
docker compose -f deploy/docker-compose.public.yml ps
```

通过 HTTPS 打开站点，按[快速开始](../../../README.zh-CN.md#快速开始)在两个窗口中发布和观看。确认观看端能收到音视频，以验证 UDP 媒体链路。

公网模式不建议继续用 localhost 自签证书。WebTransport 在浏览器里对证书校验非常敏感，公网测试优先使用真实域名证书。

#### 公网日志回收

服务端容器会保留 stdout/stderr，因此 Docker 里仍可直接用：

```bash
docker compose -f deploy/docker-compose.public.yml logs -f signaling relay
```

同时，`signaling` 和 `relay` 在 YAML 中设置了 `logging.directory: /var/log/moqcast`，并把容器目录映射到部署副本根目录的 `.local/logs/`。Rust 服务会按 UTC 日期把 `tracing` 日志按天轮转写入：

```text
.local/logs/signaling.log.YYYY-MM-DD
.local/logs/relay.log.YYYY-MM-DD
```

公网压测后，将日志复制到开发机，在源码仓库根目录分析对应日期的文件。

```bash
python3 scripts/analyze_cc_logs.py /path/to/signaling.log.YYYY-MM-DD
```

脚本会从结构化日志里汇总：

- 最新 telemetry
- adaptation 次数和 source
- keyframe request 次数
- 最近几条 cc summary

管理后台同样会展示每个流的传输态分布，以及每流的 datagram 上行、datagram 下发、datagram 失败和 stream 下发计数，首页还能直接看正常 / guarded / congested / severe 的流数量，方便对照控制面判断。

#### 管理后台

管理后台独立于 Web Demo，避免观众/发布者页面携带管理权限。Docker 本地模式访问 `http://127.0.0.1:5174`；公网模式访问 `https://<domain>/admin/`。

设置 `auth.admin_secret` 后，管理员在页面中输入该值，后台会以 Bearer token 调用 Signaling 的只读 `/v1/admin/overview`。Signaling 后台任务在容器网络内每 2 秒查询并缓存 Relay stats；管理请求只读取缓存并输出 room、流、观看人数、队列和慢观看者汇总，不会同步等待 Relay。缓存超过 6 秒未更新时响应中的 `relay_available` 为 `false`；Relay `4444` 不需要对公网暴露。

#### 当前限制

- 公网 compose 假设 `443/tcp` 和 `443/udp` 可以同时绑定在同一台机器上。
- Nginx 当前使用已有证书文件，没有自动申请证书。
- Relay stats 保持内网；管理后台通过受 `auth.admin_secret` 保护的 Signaling 聚合接口读取。生产环境仍建议再以 SSO、VPN 或反向代理 ACL 保护 `/admin/`。
- 当前媒体采用 stream/datagram 混合传输：音频优先 datagram，视频关键帧走可靠
  stream，视频 delta 默认 stream-first，并可切换 datagram-first 做弱网对照。可靠
  stream 路径仍可能受队头阻塞影响。

### 统一版本和发布标签

根目录 [Cargo.toml](../../../Cargo.toml) 的 `workspace.package.version` 是所有制品的版本来源。
匹配的 `v<version>` tag 会触发服务端镜像与 Ubuntu 客户端 `.deb` 发布；发布前先让 CI 通过。

推荐从 [Create release tag](../../../.github/workflows/create-release-tag.yml) 手动选择
patch/minor/major。本地也可在干净且与 `origin/main` 一致的工作区运行：

```bash
sh scripts/release/create-release-tag.sh patch
```

脚本更新 `Cargo.toml`/`Cargo.lock`，创建 release commit 和 annotated tag，默认不 push；
确认后可显式使用 `--push`。

### 镜像发布

#### 服务端镜像

`v*` tag 会构建 `web`、`admin`、`signaling` 和 `relay` 四个 linux/amd64
GHCR 镜像，写入版本号与 commit SHA tag；稳定版本另外更新 `latest`。服务端部署、
YAML 配置、TLS 和服务器侧准备见[公网部署](#公网部署)。

#### 镜像构建和发布

在仓库根目录手动构建的示例。将 registry 地址改为有推送权限的仓库：

```bash
export MOQCAST_IMAGE_REGISTRY=ghcr.io/yaorong97
export MOQCAST_IMAGE_TAG="$(sh -c '. scripts/release/version.sh; workspace_version "$PWD"')"

docker build -f apps/web-demo/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-web:$MOQCAST_IMAGE_TAG .
docker build -f apps/admin-console/Dockerfile -t $MOQCAST_IMAGE_REGISTRY/moqcast-admin:$MOQCAST_IMAGE_TAG .
docker build -f services/Dockerfile --target signaling -t $MOQCAST_IMAGE_REGISTRY/moqcast-signaling:$MOQCAST_IMAGE_TAG .
docker build -f services/Dockerfile --target relay -t $MOQCAST_IMAGE_REGISTRY/moqcast-relay:$MOQCAST_IMAGE_TAG .

docker push $MOQCAST_IMAGE_REGISTRY/moqcast-web:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-admin:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-signaling:$MOQCAST_IMAGE_TAG
docker push $MOQCAST_IMAGE_REGISTRY/moqcast-relay:$MOQCAST_IMAGE_TAG
```

仓库已提供 GitHub Actions 工作流：

- [CI](../../../.github/workflows/ci.yml)：Pull Request 和常用分支执行 Rust 检查与测试、Python 测试工具回归、Web SDK 类型检查、SDK/Demo 测试。并行构建并启动 Relay、Signaling、Web Demo 和 Admin Console 四个镜像，验证健康、就绪、前端页面及 API 代理，不推送镜像。
- [Create release tag](../../../.github/workflows/create-release-tag.yml)：手动触发后按 `patch`、`minor` 或 `major` 递增 `workspace.package.version`，由 Cargo 自动同步所有 workspace 成员的锁文件条目，校验锁文件后提交版本变更并推送 `v<version>` tag。
- [Publish server images](../../../.github/workflows/publish-images.yml)：推送与根 `Cargo.toml` 版本匹配的 `v*` tag 时，构建并推送 `web`、`admin`、`signaling`、`relay` 四个镜像到 GHCR；镜像会带版本号和提交 SHA 标签，正式版 tag 还会更新 `latest`。
- 普通 `main` push 只做 CI 校验，不发布镜像、不生成 `.deb` 包，也不自动部署。

服务端镜像、Linux 客户端及 `.deb` 发布构建均使用 `cargo build --locked`；
`Cargo.lock` 与 manifest 不一致时立即失败，不在构建时自动修正锁文件。

网页发版时选择 `main` 分支。工作流使用内置的 `GITHUB_TOKEN` 推送提交和 tag，
随后在同一个 tag 上并行触发 CI、镜像发布和 Ubuntu CLI 发布，无需配置个人令牌。
如触发步骤失败，选择 **Re-run failed jobs** 仅重试失败的任务，避免再次递增版本。
如果下游工作流执行失败，在对应工作流中重试。

当前 workflow 不执行 SSH 或自动部署。服务器需要预装 Docker Engine 和 Docker Compose
plugin，并由运维人员准备 Compose 文件、证书和运行时 secret 后执行 `pull` / `up`。
如果 GHCR package 是私有的，服务器还需使用具备 `read:packages` 权限的 token 执行
`docker login ghcr.io`；公开 package 不需要读取 token。

回滚步骤和协议版本注意事项见[运维手册](#回滚)。

### 运维手册

本文面向当前 Docker Compose 单节点部署。多节点故障转移尚未实现，任何 Relay 或
Signaling 重启都会中断对应实时连接，客户端需要重新创建 session。

以下 Compose 命令均在部署副本的根目录执行，要求已准备好 `deploy/config/moqcast-relay.public.yaml` 和 `deploy/config/moqcast-signaling.public.yaml`。服务端不再依赖 shell 环境变量。

#### 发布前检查

1. 镜像 tag 固定为版本号或 commit SHA，不以 `latest` 作为唯一回滚依据；
2. Signaling 与 Relay 使用相同的 `auth.media_token_secret`；
3. `auth.session_creation_secret`、`auth.admin_secret` 和媒体 secret 相互独立；
4. Relay certificate/key 与 `relay.media_endpoint` 的公网域名匹配；
5. `443/tcp`、`443/udp` 已放行，Relay stats 端口未公开；
6. registry 的 Compose 命名卷、宿主机 `.local/logs/` 和 `deploy/certs/` 已准备好；
7. health、ready 和一次真实 session 创建均通过。

配置字段、默认值和部署文件见上文[公网部署](#公网部署)。

#### 健康判断

| 检查 | 成功含义 | 不保证 |
|---|---|---|
| Signaling `/healthz` | HTTP 进程可响应 | registry、Relay 或媒体链路可用 |
| Signaling `/readyz` | 未关闭、核心状态可用，自动发现模式下已有新鲜指纹 | Relay stats 新鲜或公网 UDP 可达 |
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

Relay stats 只在受信任的容器网络检查。把请求头中的 `<stats_token>` 替换为 Relay YAML 中配置的密钥：

```bash
docker network ls
docker run --rm --network moqcast_default \
  curlimages/curl:8.12.1 -fsS \
  -H "x-moqcast-stats-token: <stats_token>" \
  http://relay:4444/stats
```

把 `moqcast_default` 替换为 `docker network ls` 显示的实际 Compose network。当前服务
镜像不安装 `curl`，因此应从同一 network 的临时诊断容器发起请求，不要把
`4444/tcp` 暴露到公网。

YAML 配置 `logging.directory` 后按 UTC 日期写入，但服务本身不删除旧文件。宿主机必须
配置 logrotate、journald 限额或定期归档，并监控磁盘空间。

#### Relay 不可用

当 Admin 显示 `relay_available=false`：

1. 检查 Relay 容器是否运行以及 `/healthz`；
2. 从 Signaling 所在网络访问配置的 `/stats` URL；
3. 核对 `relay.stats_url` 和 `relay.stats_token` 是否与 Relay 配置一致；
4. 检查 Signaling 日志中的请求、JSON/schema 或超时错误；
5. Relay 恢复后等待下一次 2 秒轮询，成功快照会自动恢复可用状态。

管理 API 和 pressure controller 共用缓存，不应通过增加第二个轮询器规避问题。

#### Registry 备份与恢复

`registry_path` 只保存 room revision 游标，不保存活跃 track 或 session。公网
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
2. 同时更新 Signaling 和 Relay 的 `auth.media_token_secret`；
3. 重启两个服务以重新加载配置文件；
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
`serverCertificateHashes`；浏览器依赖公信 CA。显式配置 `relay.certificate_hash` 的部署必须同步更新 hash。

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
[MOQT profile 与媒体对象格式](../protocol/moqt-profile.md#版本与消息)。回滚后检查 registry schema、session 创建和真实媒体
互通，不要只看容器状态。

### 观测接口

本文说明当前单节点服务的 health、metrics、Relay stats 和 Admin overview。Relay stats
的机器契约由 `schemas/protocol/v1/relay-stats-response.schema.json` 定义。

#### 端点

| 服务 | 端点 | 鉴权 | 用途 |
|---|---|---|---|
| Signaling | `GET /healthz` | 无 | 进程存活 |
| Signaling | `GET /readyz` | 无 | 检查关闭状态、核心 registry 与自动获取的证书指纹 |
| Signaling | `GET /metrics` | 无 | Prometheus 文本指标 |
| Signaling | `GET /v1/admin/overview` | Admin Bearer token | room/stream/Relay 聚合视图 |
| Relay stats server | `GET /healthz` | 无 | stats HTTP 进程存活 |
| Relay stats server | `GET /stats` | 必须携带配置的 `x-moqcast-stats-token` | 版本化 Relay JSON stats |
| Relay stats server | `GET /v1/media/certificate-hash` | 必须携带配置的 `x-moqcast-stats-token` | 当前 WebTransport 叶证书的 SHA-256 指纹 |

这些端点的“无鉴权”不表示应公开到互联网。生产环境只应公开必要的 Signaling API，
`/metrics`、Relay stats 和 readiness 应通过内网、反向代理 ACL、VPN 或监控网络访问。

#### Signaling health 与 readiness

`/healthz` 返回文本 `ok`，只证明事件循环仍能处理 HTTP。

`/readyz` 在以下条件全部满足时返回 `200 ok`：

- 服务尚未进入 shutdown；
- session registry lock 可用；
- room registry lock 可用；
- QoE controller lock 可用；
- 自动发现模式下，最近成功获取的证书指纹还在有效期内。

失败时返回 `503`。指纹就绪只反映管理接口的数据新鲜度，媒体连通性仍需用浏览器验证。

#### Signaling metrics

`/metrics` 暴露以下指标。

| 指标 | 含义 |
|---|---|
| `moqcast_signaling_active_sessions` | 内存中的活跃 signaling session 数 |
| `moqcast_signaling_rooms` | 至少有一条已发布 track 的房间数 |
| `moqcast_signaling_room_history` | 仍保留 revision 的空房间数 |
| `moqcast_signaling_room_capacity` | 活跃房间与空房间记录的总容量 |
| `moqcast_signaling_room_history_evictions_total` | 本进程启动以来累计回收的空房间记录数 |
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
- `total_enqueued_fanout_objects`、`subscriber_queue_dropped_*`、`slow_subscribers`、
  `slow_subscriber_disconnects`；
- `ingested_datagram_*`、`fanout_datagram_objects`、
  `fanout_datagram_send_failures`、`fanout_stream_objects`；
- `track_stats` 中对应的 ingest/fanout/queue/drop/slow/transport 字段。

累计值不能直接作为当前压力。Signaling 会计算相邻成功快照的差值；首个快照只建立
基线，计数器变小则视为 Relay 重启或重置并重新建立窗口。

##### 当前状态

- `active_publishers`、`active_subscribers` 是当前活跃数量；
- `replay_groups` 是当前缓存 group 列表及对象/字节数；
- `subscriber_stats` 中的 `slow_strikes` 表示快照时的队列压力。待发送对象达到 16 个或
  payload 达到 256 KiB 时为 1，达到 48 个或 768 KiB 时为 8，低于两项预警阈值时归零。
  该值随队列变化，与采样次数无关。`slow_subscribers` 和 `slow_subscriber_disconnects`
  仍累计记录发送失败后移除的订阅，队列积压本身不会增加断开次数。

`namespace` 使用 `tenant/{tenant}/room/{room}/publisher/{publisher}`，`track` 是应用
track 名。Track Alias 是 session-local wire 值，不出现在该接口中。

#### Admin overview

只有设置 `auth.admin_secret` 才启用 `/v1/admin/overview`：

- 未启用时返回 404；
- Bearer token 缺失或不匹配时返回 401；
- room registry 不可用时返回 503；
- 成功时返回当前 catalog 与最近 Relay cache 的投影。

顶层包含 Relay 可用状态、活跃 publisher/subscriber、ingest/fanout、四种 transport state
计数和 `rooms`。每个 stream 包含 publisher、track、codec、观看人数、当前队列、累计传输
计数及 `normal|guarded|congested|severe`。顶层和每个 stream 的 `slow_viewers` 统计当前
队列拥塞或严重拥塞的活跃订阅数，按订阅计数。同一通配订阅在顶层只计一次。

Admin 请求不访问 Relay。Signaling 每 2 秒轮询一次共享 stats 来源；连续 6 秒没有
成功快照时 `relay_available=false`，Relay 派生字段回退为零，但 room/track catalog
仍可返回。下次成功轮询会自动恢复。

#### 采集和告警建议

- 分别告警 Signaling readiness、Relay health 和 Admin `relay_available`；
- 对累计计数先做 rate/delta，再设置 drop、slow 或 datagram failure 告警；
- 监控 active publisher/subscriber 与 catalog stream 是否长期不一致；
- 把镜像 tag、commit 和 Relay 启动时间作为外部标签，避免跨重启错误拼接 counter；
- 媒体质量结论应结合客户端 QoE，不能只依赖服务端 stats。
