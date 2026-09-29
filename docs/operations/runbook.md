# 单节点运维手册

最后更新：2026-09-18。

本文面向当前 Docker Compose 单节点部署。多节点故障转移尚未实现，任何 Relay 或
Signaling 重启都会中断对应实时连接，客户端需要重新创建 session。

以下 Compose 命令均在仓库根目录执行。

## 发布前检查

1. 镜像 tag 固定为版本号或 commit SHA，不以 `latest` 作为唯一回滚依据；
2. Signaling 与 Relay 使用相同的 `MOQCAST_MEDIA_TOKEN_SECRET`；
3. `MOQCAST_SESSION_CREATION_SECRET`、`MOQCAST_ADMIN_SECRET` 和媒体 secret 相互独立；
4. Relay certificate/key 与 `MOQCAST_MEDIA_ENDPOINT` 的公网域名匹配；
5. `443/tcp`、`443/udp` 已放行，Relay stats 端口未公开；
6. registry、日志和证书目录已挂载到宿主机；
7. health、ready 和一次真实 session 创建均通过。

完整变量见 [配置参考](../configuration.md)，部署文件见
[Docker 部署](../deployment/docker.md)。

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

Relay stats 只在宿主机或容器网络检查：

```bash
docker network ls
docker run --rm --network moqcast_default \
  curlimages/curl:8.12.1 -fsS http://relay:4444/stats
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

`MOQCAST_REGISTRY_PATH` 只保存 room revision 游标，不保存活跃 track 或 session。备份前可以
优雅停止 Signaling，确保最后一次 snapshot 已刷新：

```bash
docker compose -f deploy/docker-compose.public.yml stop signaling
cp /opt/moqcast/data/registry.json /opt/moqcast/backups/registry.json
docker compose -f deploy/docker-compose.public.yml start signaling
```

路径应替换为实际宿主机挂载位置。恢复时先停止 Signaling，保留损坏文件副本，再用
已验证 JSON 覆盖 snapshot 并启动。文件缺失、损坏或版本不支持时，Signaling 会记录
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

协议或 payload version 发生变化时，不支持只回滚某一个服务。兼容要求见
[兼容性](../compatibility.md)。回滚后检查 registry schema、session 创建和真实媒体
互通，不要只看容器状态。
