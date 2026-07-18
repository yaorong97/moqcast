# MoqCast

MoqCast 是一个 Media over QUIC 方向的跨平台低延迟媒体传输 MVP。当前版本重点验证 Web 发布、Web 观看、Rust Relay 转发，以及 WebTransport 上承载 MoqCast 媒体 object 的端到端链路。

当前实现不是完整 MOQT 协议栈。媒体面现在使用 WebTransport 单向流承载 MoqCast 私有 `MQC1` object framing，后续会在 `moqcast-transport` 边界内演进到真实 MOQT draft。

## 工程结构

```text
moqcast/
  crates/
    moqcast-core/        # session、namespace、track、capability、object header 等公共类型
    moqcast-transport/   # MoqCast object wire format 与 stream frame 编解码
    moqcast-signaling/   # HTTP + WebSocket 信令服务
    moqcast-relay/       # WebTransport Relay、对象转发、最新关键帧缓存
  apps/
    web-demo/            # Chrome-first Web 发布/观看 Demo
  docs/
    architecture/        # 架构规划
    mvp/                 # MVP 范围与清单
    protocol/            # 当前信令与媒体传输文档
```

## 环境要求

- Rust stable
- Node.js 20+
- Chrome 或 Edge 最新版
- macOS 本地开发时使用 `127.0.0.1`

WebTransport 需要安全上下文。Web Demo 使用 Vite HTTPS，Relay 使用本地自签名证书，并通过信令返回 `media_certificate_hash` 给浏览器。

## 安装前端依赖

```bash
cd apps/web-demo
npm install
```

## 编译与检查

在仓库根目录执行：

```bash
cargo check
cargo test -p moqcast-transport -p moqcast-relay
```

前端检查：

```bash
cd apps/web-demo
npm run build
```

如果只是验证 TypeScript 源码，也可以运行：

```bash
cd apps/web-demo
npx tsc --noEmit
```

## 本地运行

需要开三个终端。

1. 启动信令服务：

```bash
cargo run -p moqcast-signaling --bin moqcast-signaling-server
```

默认监听：

```text
http://127.0.0.1:8080
```

健康检查：

```bash
curl http://127.0.0.1:8080/healthz
```

2. 启动 Relay：

```bash
cargo run -p moqcast-relay --bin moqcast-relay-node
```

默认监听：

```text
https://127.0.0.1:4443/moq
```

Relay 首次启动会生成：

```text
dev-certs/moqcast-relay.cert.pem
dev-certs/moqcast-relay.key.pem
```

Relay 还会启动一个本地 JSON stats endpoint：

```text
http://127.0.0.1:4444/stats
```

3. 启动 Web Demo：

```bash
cd apps/web-demo
npm run dev
```

默认访问：

```text
https://127.0.0.1:5173
```

## Web Demo 操作流程

1. 在一个浏览器页面点击 `预览设备`，允许摄像头和麦克风权限。
2. 点击 `开始发布`，发布端会创建信令 session，建立 WebTransport，并把 VP8 encoded video chunk 打包成 MoqCast object 发送给 Relay。
3. 再打开一个页面点击 `开始观看`，观看端会创建 subscriber session，建立 WebTransport，接收 Relay 下发的 object，使用 WebCodecs 解码并绘制到 canvas。
4. 页面指标面板可以查看首帧、估算延迟、发送/接收码率、编码/解码/绘制 FPS、解码错误等信息。
5. 需要清理状态时点击 `停止媒体` 或 `释放设备`。

## 当前 MVP 能力

- HTTP JSON 信令：`POST /v1/session`
- WebSocket dev 信令：`GET /v1/ws`
- WebTransport 发布和观看连接
- WebCodecs VP8 视频编码和解码
- MoqCast `MQC1` object wire format
- WebTransport 单向流 `u32 object_len + object` framing
- Relay 内存转发
- Relay 按 track 订阅过滤
- Relay latest group 缓存和新观看者 group 重放
- Relay JSON stats endpoint：`GET /stats`
- Web Demo 基础 QoE 指标
- Web Demo Relay stats 面板

## 当前限制

- 当前 token 是 dev token，Relay 只做最小前缀校验，尚未做签名、过期和权限校验。
- Track Catalog 是信令服务内存态，服务重启后会清空。
- Relay 当前按连接 URL 中的 `role=subscriber` 判断角色，并通过 `track` query 参数做订阅过滤。
- Relay MVP 当前只允许一个活跃发布者。
- 音频链路尚未实现。
- 当前媒体 framing 是 MoqCast 私有 MVP 格式，不是真实 MOQT 控制帧。

## 文档

- [架构规划](docs/architecture/architecture-plan.md)
- [Web MVP 清单](docs/mvp/web-mvp.md)
- [当前信令协议](docs/protocol/signaling.md)
- [当前媒体传输与数据包格式](docs/protocol/object-wire-format.md)
