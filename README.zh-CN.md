# MoqCast

[English](README.md) · **简体中文**

[![CI](https://github.com/yaorong97/moqcast/actions/workflows/ci.yml/badge.svg)](https://github.com/yaorong97/moqcast/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/yaorong97/moqcast)](https://github.com/yaorong97/moqcast/releases) [![License](https://img.shields.io/badge/license-Apache_2.0-blue)](LICENSE) [![MOQT](https://img.shields.io/badge/MOQT-draft--23-267774)](docs/zh-CN/protocol/moqt-profile.md)

MoqCast 是基于 Media over QUIC（MoQ）的低延迟音视频直播系统。你可以在浏览器中发布摄像头画面或共享屏幕，再用另一个浏览器窗口或原生 CLI 观看。

Rust 服务端将房间和会话管理与媒体转发分开。Web Demo、TypeScript SDK 和基于 GStreamer 的原生客户端使用相同的 MOQT draft-23 传输协议。

[快速开始](#快速开始) · [工作原理](#工作原理) · [客户端](#客户端) · [文档导航](docs/zh-CN/README.md)

## 快速开始

准备好 Docker 和 Compose，在同一台机器上使用支持 WebTransport、WebCodecs 以及 H.264 和 Opus 编解码的浏览器。本地配置使用开发凭据，并将端口映射到宿主机，请仅在可信网络中运行。

```sh
git clone https://github.com/yaorong97/moqcast.git
cd moqcast
docker compose up --build
```

分别在普通窗口和无痕窗口打开 [Web Demo](http://127.0.0.1:5173)。

1. **发布。** 在普通窗口的 **Stream settings** 中将 **Publisher ID** 设为 `web_publisher`，点击 **Save**。点击 **Publish**，允许访问摄像头和麦克风，等状态变为 `publishing`。
2. **观看。** 在无痕窗口保留默认设置，点击 **Watch**。状态变为 `subscribing` 后，确认 **Remote video** 区域出现动态画面。
3. **停止。** 在观看端点击 **Stop**，在发布端点击 **Release devices**。回到终端按 Ctrl+C 停止 Compose。

要共享屏幕，在发布前将 **Source** 切换为 **Screen share**。要查看房间、媒体流和转发队列，打开[管理后台](http://127.0.0.1:5174)，在 **Admin token** 中输入本地开发密钥 `local-dev-admin-secret`，点击 **Connect**。

## 工作原理

```mermaid
flowchart LR
    P[发布端] -->|发布| R[Relay]
    R -->|转发轨道| V[观看端]
    P <-->|HTTP / WebSocket| S[Signaling]
    S <-->|HTTP / WebSocket| V
    S -.->|读取统计| R
```

- **Signaling** 创建会话、检查权限、维护房间目录，并向发布端反馈媒体质量。
- **Relay** 通过 WebTransport 转发 MOQT 对象，无需解码媒体。中途加入的观看端可以请求近期缓存的帧，加快起播。
- **客户端** 负责采集、编码和播放。发布端可以根据观看端反馈和 Relay 队列压力调整视频质量。

## 客户端

| 客户端 | 支持平台 | 功能 |
| --- | --- | --- |
| **Web** | 支持 WebTransport 和 WebCodecs 的浏览器 | 使用 [Web Demo](apps/web-demo) 发布摄像头画面、共享屏幕或观看直播，也可以通过 [Web SDK](packages/web-sdk/README.zh-CN.md) 在自己的应用中接入发布和订阅功能。 |
| **[Native CLI](apps/cli/README.zh-CN.md)** | [Linux](docs/zh-CN/platforms/linux.md) 和 [macOS](docs/zh-CN/platforms/macos.md)（Apple Silicon） | 基于 GStreamer，使用 `moqcast-publish` 发布，使用 `moqcast-watch` 观看。 |

[CLI 发行包](https://github.com/yaorong97/moqcast/releases)面向 Ubuntu 24.04 amd64。校验和配置步骤见[安装指南](docs/zh-CN/deployment/linux-cli.md)。

## 文档

- [文档导航](docs/zh-CN/README.md)
- [部署指南](docs/zh-CN/deployment/server.md)
- [路线图](docs/zh-CN/planning/roadmap.md)

## 许可证

[Apache License 2.0](LICENSE)
