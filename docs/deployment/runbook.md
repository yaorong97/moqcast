# 单节点运维手册

最后更新：2026-09-29。

本文面向当前 Docker Compose 单节点部署。多节点故障转移尚未实现，任何 Relay 或
Signaling 重启都会中断对应实时连接，客户端需要重新创建 session。

以下 Compose 命令均在仓库根目录执行，并要求当前 shell 已设置
`MOQCAST_RELAY_STATS_TOKEN`，或在仓库根目录的 Git 忽略文件 `.env` 中提供该变量。

## 发布前检查

1. 镜像 tag 固定为版本号或 commit SHA，不以 `latest` 作为唯一回滚依据；
2. Signaling 与 Relay 使用相同的 `MOQCAST_MEDIA_TOKEN_SECRET`；
3. `MOQCAST_SESSION_CREATION_SECRET`、`MOQCAST_ADMIN_SECRET` 和媒体 secret 相互独立；
4. Relay certificate/key 与 `MOQCAST_MEDIA_ENDPOINT` 的公网域名匹配；
5. `443/tcp`、`443/udp` 已放行，Relay stats 端口未公开；
6. registry 的 Compose 命名卷、宿主机 `logs/` 和 `deploy/certs/` 已准备好；
7. health、ready 和一次真实 session 创建均通过。

服务变量及默认值见 [Docker 部署](docker.md#运行时配置)，部署文件见
[Docker 部署](docker.md)。

## 健康判断

| 检查 | 成功含义 | 不保证 |
|---|---|---|
| Signaling `/healthz` | HTTP 进程可响应 | registry、Relay 或媒体链路可用 |
| Signaling `/readyz` | 未关闭且 session/room/QoE 锁可用 | Relay stats 新鲜或公网 UDP 可达 |
| Relay `/healthz` | stats HTTP 进程可响应 | WebTransport UDP 从公网可达 |
| Relay `/stats` | stats 可序列化 | 当前一定有 Publisher/Subscriber |
| Admin `relay_available` | Signaling 最近 6 秒收到成功快照 | 浏览器端媒体一定正常 |

公网 smoke test 还应创建 session、建立 WebSocket，并至少完成一次 publish/subscribe。
只检查 HTTP 200 不能证明 UDP/QUIC 路径可用。

## 常用诊断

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

## Relay 不可用

当 Admin 显示 `relay_available=false`：

1. 检查 Relay 容器是否运行以及 `/healthz`；
2. 从 Signaling 所在网络访问配置的 `/stats` URL；
3. 核对 `MOQCAST_RELAY_PRESSURE_URL` 是否覆盖了 `MOQCAST_RELAY_STATS_URL`；
4. 检查 Signaling 日志中的请求、JSON/schema 或超时错误；
5. Relay 恢复后等待下一次 2 秒轮询，成功快照会自动恢复可用状态。

管理 API 和 pressure controller 共用缓存，不应通过增加第二个轮询器规避问题。

## Registry 备份与恢复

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

## Secret 轮换

媒体 secret 同时参与签发和验证，不能只更新一个服务：

1. 选择维护窗口；
2. 同时更新 Signaling 和 Relay 的 `MOQCAST_MEDIA_TOKEN_SECRET`；
3. 重建两个容器；
4. 重新创建所有 session；
5. 验证旧 token 被拒绝、新 token 可连接。

当前没有双 secret 过渡期，轮换会中断活跃媒体连接。Admin secret 和 session creation
secret 可独立轮换，但使用旧值的管理页面或 gateway 请求会立即失败。

## TLS 证书轮换

1. 原子替换宿主机 `fullchain.pem` 和 `privkey.pem`；
2. 重启 Nginx 和 Relay；
3. 确认 Signaling 返回的媒体 endpoint 和 certificate hash 与新证书一致；
4. 用真实浏览器重新建立 WebTransport，而不是只用 TCP TLS 检查。

公网 Compose 中 Signaling 不挂载 Relay 证书，因此通常不返回开发用
`serverCertificateHashes`；浏览器依赖公信 CA。使用显式
`MOQCAST_MEDIA_CERTIFICATE_HASH` 的环境必须同步更新 hash。

## 优雅停止与重启

Signaling 收到 SIGTERM 后停止接收新请求、通知后台任务、等待退出并刷新 catalog。
优先使用 Compose stop/up，不要直接终止进程。Relay 当前没有跨进程连接恢复；重启后
Publisher 和 Subscriber 都必须重连。

推荐重启后验证顺序：Relay health -> Signaling ready -> session 创建 -> publish ->
subscribe -> Admin/metrics。

## 回滚

把四个业务镜像都切回同一已验证版本或同一 release tag，再执行：

```bash
docker compose -f deploy/docker-compose.public.yml pull
docker compose -f deploy/docker-compose.public.yml up -d
```

协议或 payload version 发生变化时，不支持只回滚某一个服务。版本边界见
[MOQT profile 与媒体对象格式](../protocol/moqt-profile.md#版本演进与兼容边界)。回滚后检查 registry schema、session 创建和真实媒体
互通，不要只看容器状态。
