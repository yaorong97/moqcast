# MoqCast

MoqCast 是一个基于 Media over QUIC 的跨平台低延迟媒体方案，把信令和媒体传输分开：信令负责会话、鉴权、房间、权限和能力协商，媒体通过 MOQT 发布和订阅音视频对象。

## 功能

- Web 发布和观看。
- 基于 WebTransport / QUIC 的媒体传输。
- 统一信令、房间目录和权限控制。
- Relay 转发、最近关键帧缓存和 QoE 可观测性。
- 管理后台用于查看房间、流、观看人数和队列状态。

## 快速开始

```bash
docker compose up --build
```

Web Demo 默认访问 `http://127.0.0.1:5173`，Admin Console 默认访问
`http://127.0.0.1:5174`。
本地管理后台可输入开发密钥 `local-dev-admin-secret` 查看 Relay 统计。

## 文档

- [文档总入口](docs/README.md)
- [仓库结构与开发命令](docs/architecture/repository.md)
- [目标架构](docs/architecture/architecture-plan.md)
- [Signaling 架构](docs/architecture/signaling.md)
- [Relay 架构](docs/architecture/relay.md)
- [服务端部署](docs/deployment/server.md)
- [CLI 发布与观看](apps/cli/README.md)
- [Linux CLI 部署](docs/deployment/linux-cli.md)
- [Roadmap](docs/planning/roadmap.md)

## 协议代码生成

Rust 是 Web 协议的唯一代码源。本地开发建议使用与 CI 一致的 Node.js 22，最低版本见[构建与检查](docs/architecture/repository.md#构建与检查)。首次生成前执行：

```bash
npm ci
```

修改 `moqcast-core` 中的协议类型后，在仓库根目录执行：

```bash
./scripts/generate-web-protocol.sh
```

该命令先更新 `schemas/protocol/v1`，再生成 `packages/web-sdk/src/generated`。JSON Schema
作为协议制品纳入版本管理；`src/generated` 是构建产物，已被 Git 忽略，不需要提交。

## 发布

### 公网 Docker Compose

确认 [docker-compose.public.yml](deploy/docker-compose.public.yml) 中的域名和镜像，编辑 Git 管理的服务端 local/public YAML 配置、准备 TLS 证书后在仓库根目录启动：

```bash
docker compose -f deploy/docker-compose.public.yml up -d
```

公网部署细节及镜像版本流程见[服务端部署](docs/deployment/server.md)。

### Ubuntu 客户端

Ubuntu 原生客户端的 `.deb` 发版与安装见 [Linux CLI 部署](docs/deployment/linux-cli.md)。

## 许可证

[Apache License 2.0](LICENSE)
