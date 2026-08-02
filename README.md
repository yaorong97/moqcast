# MoqCast

MoqCast 是一个基于 Media over QUIC 的跨平台低延迟媒体方案，把信令和媒体传输分开：信令负责会话、鉴权、房间、权限和能力协商，媒体通过 MOQT 发布和订阅音视频对象。

## 功能

- Web 发布和观看。
- 基于 WebTransport / QUIC 的媒体传输。
- 统一信令、房间目录和权限控制。
- Relay 转发、最近关键帧缓存和 QoE 可观测性。
- 管理后台用于查看房间、流、观看人数和队列状态。

## 部署

### 本地 Docker Compose

复制环境文件后启动：

```bash
cp .env.local.example .env.local
docker compose --env-file .env.local -f docker-compose.local.yml up --build
```

访问：

```text
http://127.0.0.1:5173
```

### 公网 Docker Compose

准备 `.env.public` 和 TLS 证书后启动：

```bash
cp .env.public.example .env.public
docker compose --env-file .env.public -f docker-compose.public.yml up -d
```

公网部署与镜像发布细节见 [docs/deployment/docker.md](docs/deployment/docker.md)。

### Ubuntu 客户端

Ubuntu 原生客户端的 `.deb` 发版与安装见 [docs/deployment/host-and-deb.md](docs/deployment/host-and-deb.md)。

