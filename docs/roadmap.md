# MoqCast Roadmap

最后更新：2026-08-09。

## 当前进度

- Web MVP 主链路已跑通：信令、Relay、WebTransport + MOQT、QoE 面板和关键帧请求已接上。
- 已完成 Web MVP 第一阶段的 1-16 项任务。
- 已完成 Relay 压力进入控制面的第一版闭环：Signaling 可轮询 Relay stats，把队列压力聚合成标准化 adaptation request。
- 已补齐 Relay / Web Demo 的 datagram 与 reliable stream 传输统计。
- 已把 Relay datagram 失败率和 stream 回退比纳入控制面自适应判断。
- 管理后台已经能看到每个流的传输态分布和 datagram / stream 传输压力，首页也能看状态分布。
- 视频 delta 的 WebTransport datagram / partial reliability 已接入，正在继续做公网弱网验证和阈值校准。
- 当前仍是单节点 Relay、单活跃发布者 namespace 模型，尚未进入多节点 mesh。

## 近期目标

1. 把 Web MVP 在公网弱网下跑稳。
2. 收敛拥塞控制和自适应反馈链路。
3. 把控制面、媒体面和运维面拆得更清楚。

## 后续怎么做

### 第一阶段：Web MVP 稳定化

- 继续用公网样本调优 Relay pressure -> adaptation request 的阈值、节流和失败路径。
- 继续用公网样本校准视频 delta datagram 的收益、回退和失败路径。
- 统一关键帧请求、QoE 上报和发布端降级逻辑。
- 继续补齐可观测性，确保弱网问题能定位到 room、publisher 和 track。

### 第二阶段：控制面和部署收口

- 把鉴权、房间目录、token、registry persistence 和管理后台进一步收紧。
- 完善 Docker、GitHub Actions 和公网部署流程。
- 明确健康检查、就绪检查、回滚和镜像版本策略。

### 第三阶段：多节点媒体拓扑

- 引入多节点 Relay mesh 和 edge 选择。
- 完成 namespace 归属、跨节点转发和 replay cache 策略。
- 让发布者和观看者能在不同边缘节点间平滑切换。

### 第四阶段：原生客户端

- 先做 Linux 原生客户端，再扩到 Android 和 iOS。
- 复用 core、transport 和 signaling 协议。
- 统一采集、编码、播放和 QoE 上报。

### 第五阶段：录制与回放

- 增加录制入口和对象存储落盘。
- 接入 CMAF、MP4、HLS 和 DASH 输出。
- 为后续分发和回看预留标准化对象模型。

## 里程碑建议

- M1：公网 Web MVP 稳定。
- M2：单 region 多节点 Relay 可用。
- M3：Linux 原生客户端可发布可观看。
- M4：录制、回放和运维闭环完成。

## 参考文档

- [架构规划](architecture/architecture-plan.md)
- [Web MVP 执行清单](mvp/web-mvp.md)
- [公网拥塞控制方案](congestion-control.md)
- [公网压测记录模板](public-test-record.md)
- [Docker 部署方案](deployment/docker.md)
