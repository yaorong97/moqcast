# 配置参考

最后更新：2026-09-26。

本页记录进程和测试工具读取的环境变量。Docker 示例值见
[Docker 部署](deployment/docker.md)；Linux 客户端使用 TOML，而不是本页的服务端变量。

## Signaling

| 变量 | 默认值 | 作用 | 敏感 |
|---|---|---|---|
| `MOQCAST_SIGNALING_ADDR` | `127.0.0.1:8080` | HTTP/WebSocket 监听地址 | 否 |
| `MOQCAST_MEDIA_ENDPOINT` | `https://127.0.0.1:4443/moq` | 返回给客户端的 Relay URL | 否 |
| `MOQCAST_MEDIA_CERTIFICATE_HASH` | 未设置 | 显式 SHA-256 证书 hash，32 个十进制字节或 64 位 hex | 否 |
| `MOQCAST_MEDIA_CERT_PEM` | `dev-certs/moqcast-relay.cert.pem` | 未显式配置 hash 时用于计算证书 hash | 否 |
| `MOQCAST_MEDIA_TOKEN_SECRET` | 未设置 | 签发 `mct1` 媒体 token，必须与 Relay 一致 | 是 |
| `MOQCAST_MEDIA_TOKEN_TTL_SECONDS` | `3600` | 媒体 token 有效期 | 否 |
| `MOQCAST_SESSION_CREATION_SECRET` | 未设置 | 启用 trusted gateway session 创建 | 是 |
| `MOQCAST_ADMIN_SECRET` | 未设置 | 启用 `/v1/admin/overview` | 是 |
| `MOQCAST_RELAY_STATS_URL` | `http://127.0.0.1:4444/stats` | Admin 启用时的 Relay stats 来源 | 否 |
| `MOQCAST_RELAY_STATS_TOKEN` | 未设置 | Relay `/stats` 的访问 token；设置 Relay token 时必须相同 | 是 |
| `MOQCAST_RELAY_PRESSURE_URL` | 未设置 | 启用压力控制，并覆盖共享 stats URL | 否 |
| `MOQCAST_REGISTRY_PATH` | 未设置 | room revision 游标 JSON snapshot 路径；不保存活跃 track | 否 |
| `MOQCAST_WEB_ORIGIN` | `https://127.0.0.1:5173` | Web Demo CORS origin | 否 |
| `MOQCAST_ADMIN_ORIGIN` | `http://127.0.0.1:5174` | Admin Console CORS origin | 否 |
| `MOQCAST_MAX_VIDEO_WIDTH` | 未设置 | Publisher capability 最大宽度 | 否 |
| `MOQCAST_MAX_VIDEO_HEIGHT` | 未设置 | Publisher capability 最大高度 | 否 |
| `MOQCAST_MAX_VIDEO_FPS` | 未设置 | Publisher capability 最大 FPS | 否 |
| `MOQCAST_MAX_VIDEO_BITRATE_BPS` | 未设置 | Publisher capability最大码率 | 否 |
| `MOQCAST_LOG_DIR` | 未设置 | 启用按 UTC 日期轮转的文件日志 | 否 |
| `RUST_LOG` | 服务默认 filter | 覆盖 tracing filter | 否 |

未配置 `MOQCAST_MEDIA_TOKEN_SECRET` 时，只允许本地开发用的显式 `mcdev.*` token。
公网环境必须设置随机高熵值。`MOQCAST_SESSION_CREATION_SECRET` 和
`MOQCAST_ADMIN_SECRET` 应使用不同值，也不能与媒体 secret 共用。

## Relay

| 变量 | 默认值 | 作用 | 敏感 |
|---|---|---|---|
| `MOQCAST_RELAY_ADDR` | `127.0.0.1:4443` | WebTransport/QUIC UDP 监听地址 | 否 |
| `MOQCAST_RELAY_STATS_ADDR` | `127.0.0.1:4444` | health/stats HTTP 监听地址 | 否 |
| `MOQCAST_RELAY_CERT_PEM` | `dev-certs/moqcast-relay.cert.pem` | TLS certificate chain | 否 |
| `MOQCAST_RELAY_KEY_PEM` | `dev-certs/moqcast-relay.key.pem` | TLS private key | 是 |
| `MOQCAST_MEDIA_TOKEN_SECRET` | 未设置 | 验证 Signaling 签发的媒体 token | 是 |
| `MOQCAST_WEB_ORIGIN` | `https://127.0.0.1:5173` | Relay stats CORS origin | 否 |
| `MOQCAST_RELAY_STATS_TOKEN` | 未设置 | 配置后 `/stats` 必须携带的 `x-moqcast-stats-token`；应与 Signaling 一致 | 是 |
| `MOQCAST_RELAY_MAX_SUBSCRIBERS` | `4096` | Relay 进程允许的并发 Subscriber 总数 | 否 |
| `MOQCAST_RELAY_MAX_TRACKS_PER_NAMESPACE` | `32` | 单个 namespace 的 distinct PUBLISH track、alias 和 request ID 上限 | 否 |
| `MOQCAST_RELAY_MAX_FETCH_REQUESTS_PER_SUBSCRIBER` | `64` | 单条订阅连接允许的 distinct FETCH request ID 数 | 否 |
| `MOQCAST_LOG_DIR` | 未设置 | 启用按 UTC 日期轮转的文件日志 | 否 |
| `RUST_LOG` | 服务默认 filter | 覆盖 tracing filter | 否 |

证书或私钥文件缺失时，Relay 会为 localhost 开发环境生成自签 identity。公网不得依赖
该行为，必须挂载真实域名证书。Relay stats 端口应只暴露给受信任网络和 Signaling；若绑定
到非 loopback 地址，必须设置 `MOQCAST_RELAY_STATS_TOKEN`，并在 Signaling 设置相同值。

## Web 与 Admin 容器

容器 entrypoint 根据环境变量生成浏览器运行时 `/env.js`，因此相同镜像可以在不同
环境复用。

| 容器 | 变量 | 默认值 | 作用 |
|---|---|---|---|
| Web | `MOQCAST_SIGNALING_BASE_URL` | `http://127.0.0.1:8080` | REST base URL |
| Web | `MOQCAST_SIGNALING_WS_URL` | `ws://127.0.0.1:8080/v1/ws` | WebSocket URL |
| Web | `MOQCAST_RELAY_STATS_URL` | 空 | 浏览器直接读取 Relay stats；公网通常留空 |
| Admin | `MOQCAST_SIGNALING_BASE_URL` | `http://127.0.0.1:8080` | Admin API base URL |

Vite 本地开发还接受 `VITE_SIGNALING_BASE_URL`、`VITE_SIGNALING_WS_URL` 和
`VITE_RELAY_STATS_URL`。浏览器运行时 `/env.js` 优先于这些构建时值。

## 延迟与弱网测试

| 变量 | 默认值 | 作用 |
|---|---|---|
| `MOQCAST_WEB_URL` | `http://127.0.0.1:5173` | 被测 Web Demo |
| `MOQCAST_E2E_SIGNALING_BASE_URL` | 页面运行时配置 | 覆盖 E2E 使用的 Signaling HTTP 地址 |
| `MOQCAST_E2E_SIGNALING_WS_URL` | 页面运行时配置 | 覆盖 E2E 使用的 Signaling WebSocket 地址 |
| `MOQCAST_E2E_RELAY_STATS_URL` | 页面运行时配置 | 覆盖 E2E 使用的 Relay stats 地址；可设为空字符串关闭 |
| `MOQCAST_VIDEO_DELTA_MODE` | `stream_first` | `stream_first` 或 `datagram_first` |
| `MOQCAST_RATE_CONTROL_MODE` | `shadow` | `off`、`shadow` 或 `enforced` |
| `MOQCAST_LATENCY_OUTPUT_DIR` | `artifacts/test/latency-e2e` | 测试输出目录 |
| `MOQCAST_LATENCY_SAMPLES` | `1000` | 健康阶段有效样本数 |
| `MOQCAST_LATENCY_WARMUP_SAMPLES` | `150` | 预热样本数 |
| `MOQCAST_LATENCY_WEAK_SAMPLES` | 同健康阶段 | 弱网阶段样本数 |
| `MOQCAST_LATENCY_RECOVERY_SAMPLES` | 同健康阶段 | 恢复阶段样本数 |
| `MOQCAST_LATENCY_TIMEOUT_MS` | `180000` | 每阶段等待上限 |
| `MOQCAST_LATENCY_RECOVERY_THRESHOLD_MS` | `150` | 恢复延迟阈值 |
| `MOQCAST_LATENCY_RECOVERY_STABLE_SAMPLES` | `30` | 连续健康样本要求 |
| `MOQCAST_WEAK_APPLY_COMMAND` | 未设置 | 应用弱网的外部命令 |
| `MOQCAST_WEAK_CLEAR_COMMAND` | 未设置 | 清理弱网的外部命令 |
| `MOQCAST_E2E_ROOM_ID` | 自动生成 | 固定测试 room |
| `MOQCAST_E2E_PUBLISHER_ID` | `latency-publisher` | 固定测试 publisher |
| `MOQCAST_E2E_HEADLESS` | `1` | 设为 `0` 显示 Chromium |
| `MOQCAST_E2E_REQUIRE_AUDIO` | 未设置 | 设为 `1` 要求音频样本增长 |
| `MOQCAST_CHROMIUM_EXECUTABLE_PATH` | Playwright 默认 | 指定 Chromium binary |

Linux 隔离弱网 runner 另外读取 `MOQCAST_WEAK_DELAY_MS`、
`MOQCAST_WEAK_JITTER_MS`、`MOQCAST_WEAK_LOSS_PERCENT`、`MOQCAST_WEAK_RATE`、
`MOQCAST_WEAK_NAMESPACE`、`MOQCAST_WEAK_HOST_INTERFACE` 和
`MOQCAST_WEAK_NAMESPACE_INTERFACE`。默认值和清理语义见
[延迟自动化](testing/latency-automation.md)。

## 发布脚本

手工镜像命令使用 `MOQCAST_IMAGE_REGISTRY` 和 `MOQCAST_IMAGE_TAG`。Linux `.deb`
脚本还接受 `LINUX_TARGET`、`DEB_ARCH` 和 `ARTIFACTS_DIR`。这些变量只影响构建制品，
不进入运行时服务。
