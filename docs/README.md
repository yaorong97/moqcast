# MoqCast 文档

最后更新：2026-09-18。

本文是仓库文档入口。代码和生成 Schema 是可执行事实来源；文档用于解释边界、用法
和验证状态。发现冲突时，先核对代码与 Schema，再修正文档。

## 新成员阅读顺序

1. [项目 README](../README.md)：功能、最短启动路径和发布入口；
2. [目标架构](architecture/architecture-plan.md)：长期组件边界；
3. [后端架构](backend-architecture.md)或 [Web 架构](web-architecture.md)：当前代码职责；
4. [信令协议](protocol/signaling.md)、[MOQT profile](protocol/moqt-profile.md)和
   [媒体对象格式](protocol/object-wire-format.md)：wire contract；
5. [开发指南](development.md)和 [配置参考](configuration.md)：本地工作方式；
6. [Roadmap](roadmap.md)：当前状态和下一步。

## 文档地图

| 类别 | 文档 | 维护内容 |
|---|---|---|
| 架构 | [目标架构](architecture/architecture-plan.md) | 长期方向，不记录完成状态 |
| 架构 | [后端架构](backend-architecture.md) | 当前 Signaling/Relay 模块与数据流 |
| 架构 | [Web 架构](web-architecture.md) | 当前 web-sdk/Web Demo 边界 |
| SDK | [Web SDK](web-sdk.md) | 浏览器 SDK 使用方式和公开 API |
| 协议 | [信令协议](protocol/signaling.md) | REST/WebSocket contract 与鉴权边界 |
| 协议 | [MOQT profile](protocol/moqt-profile.md) | 支持的 draft-18 子集 |
| 协议 | [媒体对象格式](protocol/object-wire-format.md) | `encoded-frame-v3` 布局和 codec payload |
| 平台 | [Linux](platforms/linux.md) | Linux 构建、配置和互操作 |
| 平台 | [Android](platforms/android.md) | Android 构建和设备验收边界 |
| 运行 | [配置参考](configuration.md) | 环境变量、默认值和敏感性 |
| 运行 | [Docker 部署](deployment/docker.md) | Compose、公网入口和镜像 |
| 发布 | [发布与制品](deployment/release.md) | release version、镜像与 Ubuntu `.deb` |
| 运行 | [运维手册](operations/runbook.md) | 健康检查、恢复、轮换和排障 |
| 观测 | [观测接口](protocol/observability.md) | health、metrics、Relay stats 和 admin API |
| 测试 | [延迟自动化](testing/latency-automation.md) | 自动采样与弱网测试方法 |
| 测试 | [公网压测模板](public-test-record.md) | 人工测试记录格式 |
| 测试 | [历史公网样本](testing/results/2026-08-16-public.md) | 留存证据，不作为当前性能基线 |
| 计划 | [客户端架构与验收计划](client-development-plan.md) | 跨端分层和最低验收矩阵 |
| 验收 | [Web MVP 验收记录](mvp/web-mvp.md) | MVP 范围和待验收项 |
| 兼容 | [兼容性](compatibility.md) | schema、MOQT、payload 和平台矩阵 |
| 计划 | [Roadmap](roadmap.md) | 唯一项目级进度和优先级来源 |

## 来源规则

- 协议字段以 `moqcast-core::protocol` 和 `schemas/protocol/v1` 为准；
- 默认拥塞策略以 `schemas/protocol/v1/congestion-policy.default.json` 为准；
- 服务配置以 Signaling/Relay 的 Clap `Args` 和 Compose 文件为准；
- 项目状态只在 `roadmap.md` 更新；
- 测试方法放在 `docs/testing/`，具体结果放在 `docs/testing/results/`；
- 历史验收记录可以保留，但不得写成当前能力声明。

修改协议、配置、端点或平台支持范围时，应在同一提交中更新对应文档和测试。
