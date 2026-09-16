# MoqCast

端到端逐帧延迟自动化测试见 [docs/testing/latency-automation.md](docs/testing/latency-automation.md)。

MoqCast 是一个基于 Media over QUIC 的跨平台低延迟媒体方案，把信令和媒体传输分开：信令负责会话、鉴权、房间、权限和能力协商，媒体通过 MOQT 发布和订阅音视频对象。

## 功能

- Web 发布和观看。
- 基于 WebTransport / QUIC 的媒体传输。
- 统一信令、房间目录和权限控制。
- Relay 转发、最近关键帧缓存和 QoE 可观测性。
- 管理后台用于查看房间、流、观看人数和队列状态。

## 部署

### Web 协议代码生成

Rust 是 Web 协议的唯一代码源。生成过程需要 Node.js 20 或更高版本。首次生成前执行：

```bash
npm --prefix packages/web-sdk ci
```

修改 `moqcast-core` 中的协议类型后，在仓库根目录执行：

```bash
./scripts/generate-web-protocol.sh
```

该命令先更新 `schemas/protocol/v1`，再生成 `packages/web-sdk/src/generated`。JSON Schema
作为协议制品纳入版本管理；`src/generated` 是构建产物，已被 Git 忽略，不需要提交。

### 本地 Docker Compose

启动：

```bash
docker compose up --build
```

访问：

```text
http://127.0.0.1:5173
```

### 公网 Docker Compose

确认 [docker-compose.public.yml](docker-compose.public.yml) 中的域名、镜像和密钥，并准备 TLS 证书后启动：

```bash
docker compose -f docker-compose.public.yml up -d
```

公网部署与镜像发布细节见 [docs/deployment/docker.md](docs/deployment/docker.md)。

### Ubuntu 客户端

Ubuntu 原生客户端的 `.deb` 发版与安装见 [docs/deployment/host-and-deb.md](docs/deployment/host-and-deb.md)。
