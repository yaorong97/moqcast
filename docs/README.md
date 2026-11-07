# MoqCast 文档

最后更新：2026-10-18。

本文是仓库文档入口。代码和生成 Schema 是可执行事实来源；文档用于解释边界、用法
和验证状态。发现冲突时，先核对代码与 Schema，再修正文档。

## 新成员阅读顺序

1. [项目 README](../README.md)：功能、最短启动路径和发布入口；
2. [目标架构](architecture/architecture-plan.md)：长期组件边界；
3. [Signaling 架构](architecture/signaling.md)、[Relay 架构](architecture/relay.md)或
   [Web 架构](architecture/web-demo.md)：当前代码职责；
4. [信令协议](protocol/signaling.md)和 [MOQT draft-18 协议](protocol/moqt-profile.md)：wire contract；
5. [服务端部署](deployment/server.md)和 [Linux CLI 部署](deployment/linux-cli.md)：运行与发布方式；
6. [Roadmap](planning/roadmap.md)：当前状态和下一步。

## 文档地图

| 类别 | 文档 | 维护内容 |
|---|---|---|
| 架构 | [仓库结构与开发命令](architecture/repository.md) | 目录职责、依赖方向、构建和测试入口 |
| 架构 | [目标架构](architecture/architecture-plan.md) | 长期方向，不记录完成状态 |
| 架构 | [Signaling 架构](architecture/signaling.md) | 控制面模块、目录事务与状态所有权 |
| 架构 | [Relay 架构](architecture/relay.md) | 媒体面模块、订阅队列与对象缓存 |
| 架构 | [Web 架构](architecture/web-demo.md) | 当前 web-sdk/Web Demo 边界 |
| 架构 | [客户端架构与跨端验收](architecture/client.md) | 跨端分层和最低验收矩阵 |
| 架构 | [拥塞控制](architecture/congestion-control.md) | 发送、队列保护与自适应机制 |
| 协议 | [信令协议](protocol/signaling.md) | REST/WebSocket contract 与鉴权边界 |
| 协议 | [MOQT draft-18 协议](protocol/moqt-profile.md) | 标准 control、object、namespace 和 `opaque` payload 约定 |
| 协议 | [MOQT 生态评估与标准化路线](protocol/moqt-ecosystem-assessment.md) | Cloudflare `moq-rs` 对照、互操作差距和标准化分阶段路线 |
| 应用 | [MoqCast CLI](../apps/cli/README.md) | 发布、观看、配置、日志与 Web 互操作 |
| 平台 | [Linux](platforms/linux.md) | Linux 依赖、构建、采集设备与嵌入式适配 |
| 平台 | [macOS ARM64](platforms/macos.md) | Apple Silicon CLI 依赖、构建、权限和实机验收 |
| 平台 | [Android](platforms/android.md) | Android 构建和设备验收边界 |
| 部署 | [服务端部署](deployment/server.md) | Docker Compose、镜像发布、运维和观测 |
| 部署 | [Linux CLI 部署](deployment/linux-cli.md) | Ubuntu `.deb` 构建、发布和安装 |
| 测试 | [测试分层与运行入口](../scripts/test/README.md) | 单元、集成、E2E、弱网、压测及 CI 边界 |
| 测试 | [MOQT 标准互操作验证](testing/moqt-interoperability.md) | 本地闭环、opaque 探针和独立实现验收边界 |
| 测试 | [Relay 队列压测](testing/relay-queue-bench.md) | 当前 registry、缓存与订阅事件队列的进程内压测 |
| 测试 | [Relay QUIC 压测](testing/relay-e2e-bench.md) | 当前 Relay 的真实 WebTransport/MOQT 负载与资源观测 |
| 测试 | [延迟自动化](testing/latency-automation.md) | 自动采样与弱网测试方法 |
| 测试 | [公网压测模板](testing/public-test-record.md) | 人工测试记录格式 |
| 测试 | [历史公网样本](testing/results/2026-08-16-public.md) | 留存证据，不作为当前性能基线 |
| 计划 | [Roadmap](planning/roadmap.md) | 唯一项目级进度和优先级来源 |

## 来源规则

- 协议字段以 `moqcast-core::protocol` 和 `schemas/protocol/v1` 为准；
- 默认拥塞策略以 `schemas/protocol/v1/congestion-policy.default.json` 为准；
- 服务配置以 Signaling/Relay 的 Clap `Args` 和 Compose 文件为准；测试参数以测试脚本为准；
- 项目状态只在 `docs/planning/roadmap.md` 更新；
- 测试方法放在 `docs/testing/`，具体结果放在 `docs/testing/results/`；
- 历史验收记录可以保留，但不得写成当前能力声明。

修改协议、配置、端点或平台支持范围时，应在同一提交中更新对应文档和测试。
