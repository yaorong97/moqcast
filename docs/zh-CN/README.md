# MoqCast 文档

[English](../README.md) · **简体中文** · [项目首页](../../README.zh-CN.md)

第一次使用，建议先按[本地快速开始](../../README.zh-CN.md#快速开始)完成一次发布和观看，再根据需要查阅下列指南。

## 使用与部署

| 目标 | 阅读入口 |
| --- | --- |
| 在网页中接入音视频 | [Web SDK](../../packages/web-sdk/README.zh-CN.md) 介绍浏览器会话、发布、订阅和对象收发。[Web Demo](architecture/web-demo.md) 介绍采集、编解码和播放。 |
| 从终端发布或观看 | [CLI 使用指南](../../apps/cli/README.zh-CN.md) 介绍两个命令、TOML 配置和与浏览器的双向互测。 |
| 安装或构建原生客户端 | [Ubuntu 安装包](deployment/linux-cli.md) · [Linux 依赖与设备适配](platforms/linux.md) · [Apple Silicon 构建与权限](platforms/macos.md) |
| 运行服务端 | [本地部署与证书](deployment/server.md#本地部署测试) · [使用 Cargo 运行](deployment/server.md#使用-cargo-运行) · [公网部署](deployment/server.md#公网部署) · [运维手册](deployment/server.md#运维手册) · [观测接口](deployment/server.md#观测接口) |

## 理解音视频传输流程

[架构概览（英文）](../architecture/overview.md)介绍当前单节点部署中的组件关系和音视频传输流程。

1. 从[信令连接与交互时序](protocol/signaling-interactions.md)了解创建会话到传输媒体的过程。REST 端点、WebSocket 事件和凭据见[信令协议](protocol/signaling.md)。
2. 阅读 [Signaling 架构](architecture/signaling.md)了解房间和轨道管理，再看 [Relay 架构](architecture/relay.md)中的对象缓存与订阅转发。
3. 结合[客户端分层与跨端验收](architecture/client.md)和[拥塞控制](architecture/congestion-control.md)，了解发布端如何根据反馈调整视频质量。

线协议和媒体载荷约定见 [MOQT 协议范围](protocol/moqt-profile.md)与[媒体载荷和实现边界](protocol/moqt-ecosystem-assessment.md)。仓库收录了 [MOQT draft-23](../protocol/spec/moqt-draft-23/draft-ietf-moq-transport-23.txt) 和 [LOC draft-05](../protocol/spec/moqt-draft-23/draft-ietf-moq-loc-05.txt) 英文原文。

[目标架构](architecture/architecture-plan.md)描述长期设计，项目进度和优先级统一记录在[路线图](planning/roadmap.md)。

## 开发与测试

| 目标 | 阅读入口 |
| --- | --- |
| 构建和检查代码 | [仓库结构与开发命令](architecture/repository.md) · [测试分层与运行条件](../../tests/README.zh-CN.md) |
| 修改协议类型 | [协议制品与生成流程](../../schemas/README.zh-CN.md)说明如何生成代码以及哪些产物需要提交。 |
| 验证 MOQT 行为 | [互操作验证](testing/moqt-interoperability.md)说明本地探针的覆盖范围和独立实现的验收条件。 |
| 测量延迟和弱网恢复 | [浏览器与原生客户端延迟自动化](testing/latency-automation.md) |
| 测量 Relay 负载 | [进程内队列压测](testing/relay-queue-bench.md) · [WebTransport 端到端压测](testing/relay-e2e-bench.md) |
| 记录公网测试 | [测试报告模板](testing/public-test-record.md) · [2026 年 8 月历史样本](testing/results/2026-08-16-public.md) |

## 文档维护

- 英文指南放在 `docs/` 下，中文指南放在 `docs/zh-CN/` 下，两种语言使用相同的相对路径。英文索引只收录英文指南，英文页面通过页首的语言切换入口链接到中文文档。
- 协议字段以 [Rust 类型](../../crates/moqcast-core/src/protocol)和[生成的 Schema](../../schemas/protocol/v1) 为准。拥塞控制阈值见[默认策略](../../schemas/protocol/v1/congestion-policy.default.json)。
- 服务配置以 [Signaling 配置](../../services/signaling/src/config.rs)、[Relay 配置](../../services/relay/src/config.rs)和 [YAML 示例](../../deploy/config)为准。端口映射和挂载路径见[本地 Compose](../../docker-compose.yml)与[公网 Compose](../../deploy/docker-compose.public.yml)。
- 测试参数以[运行脚本](../../tests/runners)为准。测试方法放在 `docs/zh-CN/testing/`，按日期归档的结果放在 `docs/zh-CN/testing/results/`。历史结果仅适用于当时的测试条件。
- 修改协议、配置、端点或平台支持范围时，在同一提交中更新对应文档和测试。
