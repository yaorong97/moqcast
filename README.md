# MoqCast：Media over QUIC 跨平台媒体方案规划

项目名建议：**MoqCast**

推荐工作区目录：

```text
/Users/yaorong/workspace/moqcast
```

MoqCast 是一个基于 Media over QUIC 的跨平台低延迟媒体传输方案。整体设计把**信令**和**媒体传输**拆开：信令层负责会话、鉴权、房间、权限、能力协商和端点发现；媒体层专注于通过 MOQT 发布和订阅音视频对象。

## 当前工程状态

当前已推进到 Web MVP 的可联通阶段，已经具备：

- `crates/moqcast-core`：session、namespace、track、capability、object header 等公共类型。
- `crates/moqcast-transport`：WebTransport/QUIC/MOQT 适配边界。
- `crates/moqcast-signaling`：MVP 信令 session service 原型。
- `crates/moqcast-relay`：MVP 单节点 Relay 的最近关键帧缓存原型。
- `apps/web-demo`：Chrome-first Web MVP Demo，包含设备预览、发布/观看入口和 QoE 面板占位。
- `docs/mvp/web-mvp.md`：Web MVP 执行清单。
- `docs/protocol/signaling.md`：JSON 信令协议草案。
- `docs/congestion-control.md`：公网低延迟拥塞控制方案、已完成项和未完成项。
- `docs/deployment/docker.md`：Docker 本地测试、公网部署和镜像托管方案。
- `docs/platforms/linux.md`：Linux 原生客户端公共层与观看端说明，当前 Ubuntu 发布目标为 amd64。
- `scripts/release/linux-target.sh`：Linux 目标架构映射；当前客户端发布流程默认使用 amd64。
- `.github/workflows/`：GitHub Actions 校验、GHCR 镜像发布、Docker Compose 部署与 Ubuntu 客户端 `.deb` 发版。

当前已经接入的关键闭环：

- Web 发布 / 观看。
- WebTransport 可靠 stream + 视频 delta datagram 的 partial reliability 路径。
- Signaling session 鉴权 token 签发与校验，支持 dev token 和签名 token。
- 可选的持久 room registry JSON 快照（仅 room/track catalog，不恢复连接态 session）。
- Relay 直接向控制面上报 adaptation signal。
- QoE 上报、关键帧请求、Relay stats 和 Web 端面板。
- 独立管理后台：按 room / publisher / track 查看实时流、观看人数、队列与慢观看者。

现在的状态可以概括为：Web MVP 主链路已经跑通，拥塞保护、控制面和部分 partial reliability 已经接上，接下来主要是公网验证和协议收尾，不是从零搭主干了。

本阶段主链路只考虑 WebTransport + WebCodecs + MOQT，不考虑降级到 WebRTC。

## 总体架构

```mermaid
flowchart LR
  subgraph Clients["跨平台客户端"]
    Web["Web 客户端<br/>采集: getUserMedia / 屏幕采集<br/>编解码: WebCodecs<br/>传输: WebTransport"]
    IOS["iOS 客户端<br/>采集: AVFoundation<br/>编解码: VideoToolbox / AudioToolbox<br/>传输: Native QUIC 或 WebTransport"]
    Android["Android 客户端<br/>采集: CameraX / MediaProjection<br/>编解码: MediaCodec<br/>传输: Native QUIC 或 WebTransport"]
    Desktop["桌面客户端<br/>采集: 系统 API / FFmpeg / GStreamer<br/>编解码: 平台编解码器 / libav<br/>传输: Native QUIC"]
  end

  subgraph ControlPlane["控制面"]
    API["信令 API<br/>HTTPS REST"]
    WS["实时信令<br/>WebSocket"]
    Auth["鉴权 / Token 服务<br/>JWT / session token"]
    Directory["房间 / Track 目录<br/>发布者、订阅者、track 元数据"]
  end

  subgraph MediaPlane["媒体面"]
    Edge["MoQ 边缘 Relay<br/>客户端最近接入点"]
    Origin["MoQ Origin<br/>上行接入、namespace 归属、录制入口"]
    Relay["MoQ Relay Mesh<br/>分发、缓存最近 group、优先级转发"]
    Recorder["录制 / 转码<br/>CMAF、MP4、HLS/DASH 输出"]
  end

  subgraph StorageAnalytics["存储与运维"]
    ObjectStore["对象存储<br/>录制文件、缩略图、分片"]
    Metrics["指标 / 日志 / QoE<br/>延迟、丢包、码率、首帧时间"]
  end

  Web <-->|"HTTPS: 创建会话、鉴权、能力协商"| API
  IOS <-->|"HTTPS: 创建会话、鉴权、能力协商"| API
  Android <-->|"HTTPS: 创建会话、鉴权、能力协商"| API
  Desktop <-->|"HTTPS: 创建会话、鉴权、能力协商"| API

  Web <-->|"WebSocket: 房间事件、track 列表、权限变化"| WS
  IOS <-->|"WebSocket: 房间事件、track 列表、权限变化"| WS
  Android <-->|"WebSocket: 房间事件、track 列表、权限变化"| WS
  Desktop <-->|"WebSocket: 房间事件、track 列表、权限变化"| WS

  API --> Auth
  API --> Directory
  WS --> Directory

  Web <-->|"WebTransport 上承载 MOQT<br/>编码后的音频、视频、数据对象"| Edge
  IOS <-->|"QUIC/WebTransport 上承载 MOQT<br/>编码后的音频、视频、数据对象"| Edge
  Android <-->|"QUIC/WebTransport 上承载 MOQT<br/>编码后的音频、视频、数据对象"| Edge
  Desktop <-->|"QUIC 上承载 MOQT<br/>编码后的音频、视频、数据对象"| Edge

  Edge <-->|"MOQT 订阅 / 发布"| Origin
  Edge <-->|"MOQT Relay 转发"| Relay
  Relay <-->|"MOQT Relay 转发"| Origin
  Origin --> Recorder
  Recorder --> ObjectStore
  Edge --> Metrics
  Origin --> Metrics
  Relay --> Metrics
```

## 客户端职责

```mermaid
flowchart TB
  subgraph Client["客户端运行时"]
    UI["应用 UI<br/>房间、设备、发布/订阅控制"]
    Device["媒体采集<br/>摄像头、麦克风、屏幕"]
    Codec["编码 / 解码<br/>H.264/AV1/VP9、Opus/AAC"]
    Packetizer["MoQ Object 打包器<br/>帧或 CMAF chunk 到 object 的映射"]
    MoQ["MoQ Session<br/>announce、publish、subscribe、priority"]
    Signal["信令客户端<br/>REST + WebSocket"]
    Playback["播放管线<br/>jitter buffer、音视频同步、渲染"]
    Fallback["后续兼容适配<br/>HLS/DASH、WebRTC 桥接、诊断通道"]
  end

  UI --> Signal
  UI --> Device
  Signal --> MoQ
  Device --> Codec
  Codec --> Packetizer
  Packetizer --> MoQ
  MoQ --> Playback
  Playback --> UI
  Signal --> Fallback
```

客户端需要负责：

- 枚举和管理设备，采集摄像头、麦克风、屏幕或应用音频。
- 使用平台原生能力进行音视频编码和解码。
- 把编码后的帧或 CMAF chunk 转换成 MoQ object。
- 通过信令完成鉴权、入房、端点发现、权限同步和能力协商。
- 只把 MOQT 用于媒体发布和订阅，不把业务信令塞进媒体通道。
- 维护本地 jitter buffer、解码队列、音视频同步、渲染调度和自适应清晰度选择。
- MVP 阶段不做降级；后续版本再评估 HLS/DASH、WebRTC 桥接或诊断通道。

## 服务端职责

```mermaid
flowchart TB
  subgraph Server["服务端平台"]
    Gateway["API Gateway<br/>TLS、鉴权中间件、限流"]
    Signaling["信令服务<br/>会话生命周期、房间事件"]
    Capability["能力协商<br/>传输、编解码、object 格式"]
    Routing["边缘调度<br/>地域、延迟、负载、token 绑定"]
    Authz["授权策略<br/>发布 / 订阅权限"]
    Catalog["Track Catalog<br/>namespace、track、layer、元数据"]
    MoQEdge["MoQ Edge Relay<br/>客户端连接终止"]
    MoQOrigin["MoQ Origin<br/>namespace 的源站和事实来源"]
    Fanout["Relay Fanout<br/>多地域分发"]
    Recording["录制 / 转码<br/>CMAF、MP4、HLS/DASH"]
    Observability["可观测性<br/>QoE 指标、链路追踪、告警"]
  end

  Gateway --> Signaling
  Signaling --> Capability
  Signaling --> Routing
  Signaling --> Authz
  Signaling --> Catalog
  Routing --> MoQEdge
  Authz --> MoQEdge
  Catalog --> MoQOrigin
  MoQEdge --> MoQOrigin
  MoQEdge --> Fanout
  Fanout --> MoQOrigin
  MoQOrigin --> Recording
  MoQEdge --> Observability
  MoQOrigin --> Observability
  Fanout --> Observability
```

服务端需要负责：

- 鉴权用户并签发短有效期的媒体 token。
- 协商传输方式、编解码器、码率档位、object 格式和降级选项。
- 根据地域、负载、延迟为客户端分配合适的 MoQ Edge。
- 维护房间状态和 track 目录。
- 执行发布和订阅权限控制。
- 在边缘节点终止客户端 MoQ session，并通过 Origin/Relay 拓扑转发媒体。
- 缓存最近的 group 或关键帧，降低新观众加入时的首帧时间。
- 按需录制、转码，并在后续版本桥接到 HLS/DASH 或 WebRTC。
- 观测端到端 QoE：入房耗时、端到端延迟、丢包、码率、卡顿、解码失败等。

## 信令与媒体传输

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant S as 信令服务
  participant A as 鉴权/策略服务
  participant E as MoQ Edge
  participant O as MoQ Origin/Relay
  participant V as 其他观众

  C->>S: HTTPS POST /session<br/>role、roomId、capabilities
  S->>A: 校验用户、房间策略、允许发布/订阅的 track
  A-->>S: 返回策略结果和短有效期媒体 token
  S-->>C: endpoint、namespace、token、选定的传输和编解码

  C->>S: WebSocket 连接<br/>sessionId
  S-->>C: 房间快照<br/>可用 track、当前发布者

  C->>E: 建立 WebTransport 或 QUIC 连接<br/>token 绑定的 TLS session
  E->>S: 可选 token introspection
  E-->>C: MoQ session accepted

  alt 发布者
    C->>E: MOQT ANNOUNCE namespace
    C->>E: MOQT PUBLISH objects<br/>video/audio/data tracks
    E->>O: 转发发布流
    S-->>V: WebSocket track.published
  else 订阅者
    C->>E: MOQT SUBSCRIBE track/layer
    E->>O: 解析 namespace 并获取最新 group
    O-->>E: Media objects
    E-->>C: 按优先级下发 Media objects
  end

  C->>S: WebSocket 控制事件<br/>静音、清晰度请求、离房
  S-->>C: WebSocket 策略或 catalog 更新
```

推荐传输拆分：

- 信令：HTTPS + WebSocket。
- 浏览器媒体：WebTransport 上承载 MOQT。
- 原生端媒体：优先 raw QUIC 上承载 MOQT；需要兼容时也可使用 WebTransport。
- MVP 不做降级链路；后续通用播放可评估 HLS/DASH，实时兼容可评估 WebRTC WHIP/WHEP，WebSocket 只作为开发或诊断通道。

## Track 与 Object 模型

```mermaid
flowchart LR
  Room["Room<br/>tenant/live_123"] --> Publisher["Publisher<br/>user_456"]
  Publisher --> Camera["Track: camera/main/video"]
  Publisher --> Mic["Track: microphone/main/audio"]
  Publisher --> Screen["Track: screen/main/video"]
  Publisher --> Data["Track: data/metadata"]

  Camera --> VHigh["Layer: 1080p"]
  Camera --> VMid["Layer: 720p"]
  Camera --> VLow["Layer: 360p"]

  VHigh --> Group1["Group: 关键帧间隔"]
  Group1 --> Obj1["Object: 编码帧或帧分片"]
  Group1 --> Obj2["Object: 编码帧或帧分片"]

  Mic --> AGroup["Audio Group"]
  AGroup --> AObj["Object: Opus/AAC packet batch"]
```

建议 namespace：

```text
tenant/{tenantId}/room/{roomId}/publisher/{userId}
```

建议 tracks：

```text
camera/main/video
camera/main/audio
screen/main/video
data/caption
data/metadata
```

首版建议：

- 视频：优先 H.264 baseline/main，保证跨平台兼容；后续再补 AV1/VP9。
- 音频：低延迟链路优先 Opus；如需 Apple/HLS 兼容，准备 AAC 桥接。
- Object 格式：实时 MVP 用“编码帧 per object”；录制/CDN 桥接用“CMAF chunk per object”。
- Group 规则：关键帧开启新 group，后续 delta frame 跟随同一个 group。

## 技术路线选择

### 总体原则

MoqCast 的技术路线建议采用“媒体核心收敛、平台外壳分层”的方式：

- 媒体面和协议核心使用 Rust，保证性能、内存安全、跨平台复用和服务端/客户端核心逻辑一致。
- Web 客户端使用 TypeScript，直接对接浏览器的 WebTransport、WebCodecs、Web Audio、Canvas/WebGPU。
- iOS 使用 Swift 作为应用和 SDK 外壳，底层复用 Rust core，通过 FFI 接入。
- Android 使用 Kotlin 作为应用和 SDK 外壳，底层复用 Rust core，通过 JNI/UniFFI 接入。
- 桌面端优先 Rust core，可按产品形态选择 Tauri、Electron 或原生 UI。
- MVP 阶段信令服务也使用 Rust，减少语言数量；业务规模扩大后，控制面可拆成 Go/Java/Kotlin 服务。

### 推荐语言矩阵

| 模块 | MVP 推荐语言 | 后续可选 | 选择原因 |
| --- | --- | --- | --- |
| MoQ Edge / Origin / Relay | Rust | Rust | QUIC/MOQ 生态更贴近，性能和安全性好，适合长连接与高并发 |
| MoQ 协议适配层 | Rust | Rust | 需要跟随 IETF draft 变化，适合做成明确版本边界的 crate |
| 信令 API / WebSocket | Rust | Go / Java / Kotlin | MVP 减少技术栈；后续可按团队基础设施迁移 |
| Track Catalog / 房间状态 | Rust | Go / Java / Kotlin | MVP 与信令合并；后续可独立成控制面服务 |
| Web SDK / Demo | TypeScript | TypeScript | 浏览器 API 原生语言，适合 WebTransport/WebCodecs |
| iOS SDK | Swift + Rust FFI | Swift | Swift 负责系统 API 和应用集成，Rust 负责 MoQ core |
| Android SDK | Kotlin + Rust FFI | Kotlin | Kotlin 负责系统 API 和应用集成，Rust 负责 MoQ core |
| 桌面 SDK | Rust | Tauri / Electron / C++ | 桌面端可最大化复用 Rust core |
| 录制 / 转码 | Rust + FFmpeg/GStreamer | C++/Go worker | 媒体处理依赖成熟工具链，不建议从零实现 |
| 运维观测 | Rust + OpenTelemetry | Prometheus/Grafana/Loki/Tempo | 采用标准可观测体系，降低生产化成本 |

### 推荐仓库结构

```text
moqcast/
  crates/
    moqcast-core/          # MoQ object 模型、track、namespace、错误码、公共类型
    moqcast-transport/     # QUIC/WebTransport/MOQT 适配层
    moqcast-relay/         # Edge/Origin/Relay 服务
    moqcast-signaling/     # HTTPS + WebSocket 信令服务
    moqcast-recorder/      # 录制、CMAF/MP4/HLS 桥接
    moqcast-observability/ # 指标、日志、QoE 事件
  sdks/
    web/                   # TypeScript Web SDK
    ios/                   # Swift SDK 外壳
    android/               # Kotlin SDK 外壳
    desktop/               # 桌面 SDK 或示例
  apps/
    web-demo/              # Web 发布/观看 Demo
    relay-node/            # 可部署的 Relay 节点入口
    signaling-server/      # 信令服务入口
  docs/
    protocol/              # 信令协议、object 格式、namespace 规范
    architecture/          # 架构图和部署拓扑
```

## 三方库与自研边界

### 建议使用三方库的模块

| 模块 | 建议方案 | 说明 |
| --- | --- | --- |
| QUIC 传输 | `quinn` / `quiche` / 平台 QUIC 实现 | 不自研 QUIC。优先选 Rust 生态成熟库，并封装适配层 |
| WebTransport 服务端 | `wtransport` 或 moq-rs 中的 WebTransport 能力 | Web 侧必须支持 WebTransport；MVP 可先验证互通能力 |
| MOQT 参考实现 | `moq-rs` / moq.dev 生态 | 可参考或 fork，但要锁定 draft 版本，避免被上游草案变化打断 |
| HTTP / WebSocket | `axum`、`tokio`、`tower`、`tokio-tungstenite` | 信令服务采用成熟异步 Web 栈 |
| 鉴权 | JWT/JWKS/OAuth2 相关库 | 自研业务权限，不自研密码学和 token 基础设施 |
| 数据库访问 | PostgreSQL + `sqlx` | 存储用户、房间、track catalog、审计记录 |
| 临时状态 | Redis | 存储房间在线状态、短期 session、边缘节点心跳 |
| 可观测性 | `tracing`、OpenTelemetry、Prometheus | 标准指标、日志、链路追踪体系 |
| Web 编解码 | WebCodecs | 浏览器侧优先使用硬件能力 |
| iOS 编解码 | VideoToolbox、AudioToolbox、AVFoundation | 使用系统硬件编解码与采集能力 |
| Android 编解码 | MediaCodec、CameraX、MediaProjection | 使用系统硬件编解码与采集能力 |
| 转码录制 | FFmpeg / GStreamer / GPAC / Bento4 | 媒体容器、转码、HLS/DASH 产物不从零写 |
| WebRTC 降级 | WHIP/WHEP 服务或成熟 SFU/网关 | 降级通道可接入现有 WebRTC 基础设施 |

### 建议自研的模块

| 模块 | 自研原因 |
| --- | --- |
| 信令协议 | MoQ 标准不负责业务信令，需要自定义 session、room、permission、endpoint discovery |
| 能力协商 | 需要结合平台、编解码、网络、权限、业务策略进行选择 |
| Namespace / Track Catalog | 直接决定订阅模型、权限模型、录制、回放和多租户隔离 |
| MoQ Object 映射 | 决定帧、分片、CMAF chunk、group、subgroup、priority 的组织方式 |
| Relay 转发策略 | 决定首帧时间、低延迟、缓存、丢帧、优先级和多地域调度效果 |
| 自适应策略 | 需要根据 QoE、带宽、解码压力、端能力选择 layer 和 bitrate |
| SDK 对外 API | 这是产品能力边界，不能直接暴露底层 MoQ 复杂度 |
| QoE 指标语义 | 需要统一 Web/iOS/Android/服务端对延迟、卡顿、首帧、丢帧的定义 |
| E2EE 与密钥协商 | 如需要端到端加密，应按业务安全模型单独设计，不混进基础传输层 |

### 关键取舍

- 不自研 QUIC、TLS、编解码器、容器格式、HLS/DASH 打包器。
- 自研业务信令、媒体对象模型、Relay 策略、SDK API 和 QoE 体系。
- MOQT 实现可先基于三方库或 fork，但必须通过 `moqcast-transport` 做隔离，避免业务代码直接依赖某个 draft 的细节。
- Web MVP 先做 WebTransport + WebCodecs，不考虑降级到 WebRTC；WebRTC 只作为 Beta 之后的兼容桥接选项重新评估。
- 原生端优先复用 Rust core，不为 iOS/Android 分别实现一套 MoQ 协议栈。

## 版本迭代规划

### MVP 版本

目标：证明端到端链路可行，完成 Web 发布、Web 观看、Rust Relay 转发，能观测基础延迟和首帧时间。

MVP 范围：

- 单节点内每 namespace 单发布者、多订阅者；多个 tenant / room / publisher namespace 可并发。
- Web 发布端：摄像头 + 麦克风采集。
- Web 观看端：订阅音视频并播放。
- 信令服务：创建 session、入房、鉴权 token、track published/unpublished 事件。
- 媒体链路：WebTransport 上承载 MOQT。
- 编解码：视频 H.264 或 VP8/VP9 选择一个先跑通；音频优先 Opus。
- Object 模型：编码帧 per object，关键帧开启新 group。
- Relay：单节点 Edge/Origin 合一，支持 publish/subscribe 和最近关键帧缓存。
- 观测：连接数、发布码率、订阅码率、首帧时间、端到端估算延迟、断连次数。
- Demo UI：发布、观看、静音、切换摄像头、基础日志面板。

MVP 不做：

- 多地域 Relay mesh。
- 复杂自适应码率。
- 录制转码。
- iOS/Android SDK。
- E2EE。
- WebRTC/HLS 降级。
- 多发布者混流或会议能力。

### Alpha 版本

目标：从“能跑通”进入“能被内部试用”，补齐稳定性、协议抽象和基础 SDK。

Alpha 范围：

- 抽象 `moqcast-core` 和 `moqcast-transport`，锁定 MOQT draft 版本。
- 支持多 track：camera video、microphone audio、screen video、metadata。
- 支持 track catalog 和订阅权限。
- 支持发布端重连、订阅端重连、session resume 的基础能力。
- 增加简单 layer 选择：360p/720p/1080p 手动或半自动切换。
- 增加服务端最近 group/keyframe 缓存策略。
- 增加录制入口，先落 fMP4/CMAF 文件。
- Web SDK 初版：隐藏底层 WebTransport/MOQT 细节。
- 建立协议兼容测试和端到端自动化测试。

### Beta 版本

目标：进入真实业务试点，补齐原生端、降级链路和生产观测。

Beta 范围：

- iOS SDK 原型：采集、编码、发布、订阅播放。
- Android SDK 原型：采集、编码、发布、订阅播放。
- Relay Edge 和 Origin 拆分部署。
- Redis/PostgreSQL 接入，支持多房间、多租户基础模型。
- 边缘调度：按地域、负载、延迟选择 Edge。
- HLS/DASH 旁路输出，支持非实时观看。
- WebRTC WHIP/WHEP 桥接调研，用于后续浏览器/网络兼容评估，不进入 MVP 主线。
- QoE dashboard：首帧、卡顿、延迟、丢帧、码率、解码失败、重连。
- 灰度发布和版本兼容策略。

### Production 版本

目标：形成可商业化部署的低延迟媒体分发系统。

Production 范围：

- 多地域 Relay mesh，支持大规模一对多分发。
- 自适应订阅策略：根据带宽、延迟、丢包、解码压力自动切换 layer。
- 完整录制、回放、转码和对象存储生命周期。
- 权限模型完善：租户、房间、发布者、订阅者、track 粒度授权。
- 端到端加密方案设计和实现。
- SDK 稳定 API：Web/iOS/Android/Desktop。
- 故障恢复：跨 Edge 迁移、Origin failover、Relay 熔断和限流。
- 生产压测：连接数、房间数、单房间 fanout、跨地域延迟。
- 安全审计：token 生命周期、重放防护、限流、防盗链、日志脱敏。

### 迭代路线图

```mermaid
gantt
  title MoqCast 版本迭代路线
  dateFormat  YYYY-MM-DD
  axisFormat  %m/%d

  section MVP
  信令 schema 与鉴权                 :a1, 2026-07-17, 7d
  Rust 单节点 Relay                  :a2, after a1, 14d
  Web 发布端和观看端                  :a3, after a1, 14d
  端到端观测与 Demo                   :a4, after a2, 7d

  section Alpha
  core/transport crate 抽象           :b1, after a4, 10d
  多 track 与 catalog                 :b2, after b1, 10d
  重连与最近关键帧缓存                 :b3, after b2, 10d
  Web SDK 初版                       :b4, after b2, 10d

  section Beta
  iOS SDK 原型                       :c1, after b4, 21d
  Android SDK 原型                   :c2, after b4, 21d
  Edge/Origin 拆分与边缘调度           :c3, after b3, 21d
  HLS/DASH 与 WebRTC 降级原型          :c4, after c3, 21d

  section Production
  多地域 Relay mesh                  :d1, after c3, 28d
  自适应订阅与 QoE dashboard          :d2, after c4, 21d
  录制回放与对象存储生命周期            :d3, after c4, 21d
  E2EE、安全审计、生产压测              :d4, after d1, 28d
```
