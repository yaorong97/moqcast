# MoqCast 文档

最后更新：2026-10-01。

本文是仓库文档入口。代码和生成 Schema 是可执行事实来源；文档用于解释边界、用法
和验证状态。发现冲突时，先核对代码与 Schema，再修正文档。

## 新成员阅读顺序

1. [项目 README](../README.md)：功能、最短启动路径和发布入口；
2. [目标架构](architecture/architecture-plan.md)：长期组件边界；
3. [Signaling 架构](architecture/signaling.md)、[Relay 架构](architecture/relay.md)或
   [Web 架构](architecture/web-demo.md)：当前代码职责；
4. [信令协议](protocol/signaling.md)和 [MOQT profile 与媒体对象格式](protocol/moqt-profile.md)：wire contract；
5. [开发指南](development.md)和 [Docker 部署](deployment/docker.md)：本地工作与部署配置；
6. [Roadmap](roadmap.md)：当前状态和下一步。

## 文档地图

| 类别 | 文档 | 维护内容 |
|---|---|---|
| 架构 | [目标架构](architecture/architecture-plan.md) | 长期方向，不记录完成状态 |
| 架构 | [Signaling 架构](architecture/signaling.md) | 控制面模块、目录事务与状态所有权 |
| 架构 | [Relay 架构](architecture/relay.md) | 媒体面模块、共享队列与回放缓存 |
| 架构 | [Web 架构](architecture/web-demo.md) | 当前 web-sdk/Web Demo 边界 |
| 架构 | [客户端架构与验收计划](architecture/clients.md) | 跨端分层和最低验收矩阵 |
| 架构 | [拥塞控制](architecture/congestion-control.md) | 发送、队列保护与自适应机制 |
| SDK | [Web SDK](web-sdk.md) | 浏览器 SDK 使用方式和公开 API |
| 协议 | [信令协议](protocol/signaling.md) | REST/WebSocket contract 与鉴权边界 |
| 协议 | [MOQT profile 与媒体对象格式](protocol/moqt-profile.md) | draft-18 子集、track 映射和 `encoded-frame-v3` 布局 |
| 平台 | [Linux](platforms/linux.md) | Linux 构建、配置和互操作 |
| 平台 | [Android](platforms/android.md) | Android 构建和设备验收边界 |
| 开发 | [开发指南](development.md) | 本地启动、构建与检查 |
| 部署 | [Docker 部署](deployment/docker.md) | Compose、公网入口和镜像 |
| 部署 | [发布与制品](deployment/release.md) | release version、镜像与 Ubuntu `.deb` |
| 部署 | [运维手册](deployment/runbook.md) | 健康检查、恢复、轮换和排障 |
| 部署 | [观测接口](deployment/observability.md) | health、metrics、Relay stats 和 admin API |
| 测试 | [延迟自动化](testing/latency-automation.md) | 自动采样与弱网测试方法 |
| 测试 | [公网压测模板](testing/public-test-record.md) | 人工测试记录格式 |
| 测试 | [历史公网样本](testing/results/2026-08-16-public.md) | 留存证据，不作为当前性能基线 |
| 计划 | [Roadmap](roadmap.md) | 唯一项目级进度和优先级来源 |

## 来源规则

- 协议字段以 `moqcast-core::protocol` 和 `schemas/protocol/v1` 为准；
- 默认拥塞策略以 `schemas/protocol/v1/congestion-policy.default.json` 为准；
- 服务配置以 Signaling/Relay 的 Clap `Args` 和 Compose 文件为准；测试参数以测试脚本为准；
- 项目状态只在 `roadmap.md` 更新；
- 测试方法放在 `docs/testing/`，具体结果放在 `docs/testing/results/`；
- 历史验收记录可以保留，但不得写成当前能力声明。

修改协议、配置、端点或平台支持范围时，应在同一提交中更新对应文档和测试。
