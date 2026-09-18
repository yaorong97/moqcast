# MoqCast 目标架构

最后更新：2026-09-18。

本文只描述长期架构方向和边界，不记录任务完成状态。当前实现分别见
[后端架构](../backend-architecture.md)、[Web 架构](../web-architecture.md)和各平台文档；
交付顺序与未完成事项统一记录在 [Roadmap](../roadmap.md)。

## 架构原则

- 信令控制面和媒体传输面分离。
- Rust 是协议 DTO、MOQT 子集和原生客户端公共能力的主要实现语言。
- Web、Android、Linux 等平台外壳只负责平台采集、编解码、渲染和生命周期适配。
- wire contract 先版本化，再生成客户端类型和 validator。
- 单节点行为稳定、可观测并经过互操作验证后，再引入多节点拓扑。
- 不自研 QUIC、TLS、编解码器或媒体容器。

## 当前与目标边界

| 能力 | 当前单节点实现 | 目标架构 |
|---|---|---|
| 控制面 | 单个 Signaling 服务维护 session、room 和 track catalog | 可拆分鉴权、目录、策略和边缘调度服务 |
| 媒体面 | 单个 Relay 完成 ingest、fanout 和 latest-group replay | Edge、Origin 和跨 Relay 转发 |
| 状态 | 内存 session，room/track catalog 可选 JSON 快照 | 持久目录、节点心跳和 namespace 归属 |
| 客户端 | Web、Linux、Android 首版 | 稳定 Web/Android/iOS/Desktop SDK |
| 观测 | 日志、Relay stats、Signaling metrics 和 QoE 上报 | 集中指标、日志、追踪和告警 |
| 媒体产物 | 实时 encoded frame object | 可选录制、CMAF/MP4 与 HLS/DASH 旁路 |

当前单节点限制是明确的产品边界，不应在 API 或文档中伪装成多节点能力。

## 逻辑拓扑

```mermaid
flowchart LR
  subgraph Clients[客户端]
    Web[Web]
    Android[Android]
    IOS[iOS]
    Desktop[Linux / Desktop]
  end

  subgraph Control[控制面]
    Gateway[API Gateway / Auth]
    Signaling[Session / WebSocket]
    Catalog[Room / Track Catalog]
    Policy[Capability / QoE Policy]
    Scheduler[Edge Scheduler]
  end

  subgraph Media[媒体面]
    Edge[MoQ Edge]
    Origin[MoQ Origin]
    Mesh[Relay Mesh]
    Recorder[Recorder / Transcoder]
  end

  subgraph Operations[运维]
    Storage[Object Storage]
    Telemetry[Metrics / Logs / Traces]
  end

  Clients -->|HTTPS / WebSocket| Gateway
  Gateway --> Signaling
  Signaling --> Catalog
  Signaling --> Policy
  Signaling --> Scheduler
  Scheduler --> Edge
  Clients <-->|WebTransport / QUIC + MOQT| Edge
  Edge <--> Origin
  Edge <--> Mesh
  Mesh <--> Origin
  Origin --> Recorder
  Recorder --> Storage
  Control --> Telemetry
  Media --> Telemetry
```

当前实现把 `Gateway + Signaling + Catalog + Policy` 合并为 Signaling，把
`Edge + Origin` 合并为 Relay；`Mesh`、`Recorder` 和集中式存储尚未实现。

## 客户端边界

客户端负责：

- 设备权限、摄像头、麦克风和屏幕采集；
- 平台编解码器的创建、重配、关键帧请求和错误恢复；
- session 创建、信令事件、WebTransport/MOQT 生命周期；
- encoded frame 与 MoqCast object 的映射；
- 接收缓冲、A/V 时钟、解码和渲染；
- 本地 QoE 采样以及服务端 adaptation request 的执行。

公共 SDK 不拥有平台 UI，也不应该复制平台编解码实现。Rust 原生客户端公共层和
Web SDK 应使用相同协议测试向量，但可以保留符合各自运行时的 API 形态。

## 控制面边界

控制面负责：

- 认证调用方并绑定 tenant、room、user 和 publisher 身份；
- 创建短生命周期媒体 session 和 token；
- 协商传输、MOQT draft、object format、codec 和视频 profile；
- 维护 room/track catalog，并分发 track 与控制事件；
- 聚合 Subscriber QoE 和 Relay pressure，向 Publisher 发送保守 adaptation 建议；
- 为未来多节点部署选择 Edge，但不转发媒体 payload。

业务身份不由浏览器自证。生产部署必须在可信 gateway 中完成用户认证，再调用
Signaling 创建 session。

## 媒体面边界

媒体面负责：

- 校验媒体 token，并把连接绑定到 namespace 和 role；
- 接收 PUBLISH、处理 SUBSCRIBE/FETCH 并 fanout object；
- 为每个 Subscriber 提供独立有界队列；
- 缓存最近可解码 group，降低加入首帧时间；
- 暴露累计、per-track 和 per-subscriber stats；
- 在多节点阶段承担 namespace 归属和 Relay 间转发。

Relay 不解析业务信令，不修改 codec payload，也不决定平台编码器配置。

## 协议边界

```text
业务身份与会话       HTTPS + JSON
房间和控制事件       WebSocket + versioned envelope
媒体请求与分发       WebTransport / QUIC + MOQT draft-18 profile
媒体应用数据         encoded-frame-v3 opaque payload
服务端观测           Relay stats + Signaling admin/metrics
```

协议来源：

- Rust wire DTO：`moqcast-core::protocol`；
- JSON Schema：`schemas/protocol/v1`；
- Web 类型与 validator：由 Schema 生成；
- MOQT 子集：[MOQT profile](../protocol/moqt-profile.md)；
- 媒体 payload：[媒体对象格式](../protocol/object-wire-format.md)；
- 信令：[信令协议](../protocol/signaling.md)。

## 仓库边界

```text
crates/
  moqcast-core/       shared domain and wire DTO
  moqcast-transport/  WebTransport/QUIC and MOQT profile
  moqcast-client/     native client lifecycle and send policy
  moqcast-signaling/  current control plane
  moqcast-relay/      current media plane
packages/
  web-sdk/            browser SDK
apps/
  web-demo/           Web platform shell and diagnostics
  admin-console/      read-only operations UI
  android/            Android app, SDK and Rust FFI
  linux/              Linux publisher and subscriber
schemas/
  protocol/v1/        generated, versioned JSON contracts
```

未来 recorder、observability collector 或多节点 scheduler 应新增独立组件，不继续
扩大 Signaling 或 Relay 入口文件。

## 技术与依赖策略

| 领域 | 选择 | 边界 |
|---|---|---|
| QUIC/WebTransport | `wtransport`/Quinn 或兼容实现 | 不自研拥塞控制和 TLS |
| HTTP/WebSocket | Axum/Tokio/Tower | 业务 handler 保持模块化 |
| Web 媒体 | WebCodecs/WebAudio/MediaDevices | 由 Web Demo 或上层应用管理 |
| Android 媒体 | CameraX/MediaCodec/AudioTrack | Kotlin 管理平台生命周期 |
| Linux 媒体 | GStreamer | 配置 source、codec 和 sink |
| 持久状态 | 未来 PostgreSQL/Redis | 当前 JSON snapshot 不是分布式状态层 |
| 录制转码 | FFmpeg/GStreamer/GPAC 等 | 不自行实现 codec 或 container |
| 可观测性 | tracing/Prometheus/OpenTelemetry | 指标语义由 MoqCast 统一定义 |

## 演进约束

- MOQT draft 或 payload version 升级必须有兼容矩阵和跨版本测试。
- 多节点实现前先定义 namespace ownership、故障转移和 replay cache 一致性。
- 新传输恢复机制必须由公网样本证明收益，不能与 QUIC 恢复重复竞争。
- 新平台优先复用 `moqcast-client` 或 Web SDK 的协议层，不复制 wire parser。
- 架构目标变化在本文记录；实施状态只更新 Roadmap，避免两处维护进度。
