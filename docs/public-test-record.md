# 公网压测记录模板

用于单节点 Relay 公网 Web MVP 稳定性验证。每次测试复制本模板，保留原始时间和截图，方便对比 datagram、Relay 队列和 QoE 控制面的变化。

## 基本信息

| 项 | 值 |
|---|---|
| 日期时间 |  |
| 测试人 |  |
| 发布端位置 / 网络 |  |
| 观看端位置 / 网络 |  |
| 服务器区域 |  |
| 浏览器 / 版本 |  |
| 镜像 tag / commit |  |
| 房间 / 发布者 |  |

## 配置

| 项 | 值 |
|---|---|
| 视频 profile |  |
| 分辨率 / FPS / 码率 |  |
| 音频 | Opus 48kHz |
| Relay stats 来源 | Web Demo / Admin Console / Signaling admin overview |
| Web Demo Relay stats 配置 | 已配置 / 未配置 |
| `MOQCAST_RELAY_STATS_URL` | URL / 未配置 |
| `MOQCAST_RELAY_PRESSURE_URL` | 已配置 / 未配置 |
| `MOQCAST_MEDIA_TOKEN_SECRET` | 已配置 / 未配置 |
| `MOQCAST_REGISTRY_PATH` | 已配置 / 未配置 |

## 观看端高级选项快照

| 指标 | 开始 | 1 min | 5 min | 异常时 |
|---|---:|---:|---:|---:|
| 信令 RTT |  |  |  |  |
| 浏览器 RTT / 下行 |  |  |  |  |
| WT RTT / 平滑 RTT |  |  |  |  |
| WT Datagram |  |  |  |  |
| Datagram 回退 |  |  |  |  |
| 首帧 |  |  |  |  |
| 接收延迟 |  |  |  |  |
| 解码延迟 |  |  |  |  |
| 绘制延迟 |  |  |  |  |
| 接收码率 |  |  |  |  |
| 解码 FPS / 绘制 FPS |  |  |  |  |
| 解码错误 |  |  |  |  |
| 接收缓冲 |  |  |  |  |
| Jitter 队列 / 欠载 / 丢帧 |  |  |  |  |
| 拥塞状态 / 远端压力 |  |  |  |  |
| 恢复评分 / profile 窗口 drop-gap-adaptation |  |  |  |  |
| QoE 上报 / 建议 |  |  |  |  |

## Relay / 管理后台快照

| 指标 | 开始 | 1 min | 5 min | 异常时 |
|---|---:|---:|---:|---:|
| 活跃发布者 / 观看者 |  |  |  |  |
| `relay_available` / 快照恢复 |  |  |  |  |
| Ingest 对象 / 字节 |  |  |  |  |
| Fanout 对象 / 字节 |  |  |  |  |
| Datagram 上行 |  |  |  |  |
| Datagram 下发 |  |  |  |  |
| Datagram 失败 |  |  |  |  |
| Stream 下发 |  |  |  |  |
| Fanout 入队 |  |  |  |  |
| 连续播放 gap 次数 / 最大 gap |  |  |  |  |
| 队列丢 Delta / 关键 |  |  |  |  |
| 慢观看者 / 慢观看断开 |  |  |  |  |
| Subscriber queue 最大值 |  |  |  |  |
| Track 传输态 |  |  |  |  |

## 判定线

| 项 | 健康 | 关注 | 异常 |
|---|---|---|---|
| 首帧 | < 500ms | 500-1000ms | > 1000ms |
| 接收延迟 | < 300ms | 300-700ms | > 700ms |
| 绘制延迟 | < 500ms | 500-950ms | > 950ms |
| 解码 FPS / 绘制 FPS | 接近目标 FPS | < 20fps | < 12fps |
| Relay subscriber queue | 0 或低个位数 | >= 16 objects 或 >= 256KB | >= 48 objects 或 >= 768KB |
| Datagram 失败率 | < 10% | >= 10% | >= 25% |
| Stream 回退比 | 稳定低位 | >= 50% | 持续 >= 50% 且延迟上升 |

## 结论

- 是否出现卡顿 / 黑屏 / 重连：
- 是否触发关键帧请求：
- 是否触发 `publisher.adaptation.request`：
- profile 是否按服务端允许列表运行：
- datagram 是否有收益：
- 主要瓶颈判断：
- 下一次要调整的阈值或配置：

## 本次样本参考

2026-08-16 公网样本可先按下面结论填写：

- 控制面闭环已打通，`publisher.telemetry.report`、`video.keyframe.request`、`publisher.adaptation.request` 都有。
- 触发了 81 次 `publisher.adaptation.request`，主要来自 `subscriber_qoe`。
- 触发过 `waiting_for_keyframe` 和 `paint_fps_low`，说明观看端 QoE 波动仍明显。
- 发布端最终仍保持 `normal` + `p720_low`，但历史上出现过 `max_write_ms=553.5`、`max_pending_objects=48`、`dropped_video_delta_objects=70`。
- Relay 侧压力基本没有成为主因。
- 当前更像是 publisher 写入/排队压力 + 观看端 QoE 波动问题，而不是 Relay fanout 问题。
- 后续对照样本建议固定记录 `first_frame_ms`、连续播放 gap、`datagram_fallback_ratio`、`healthy_recovery_score` 和 profile transition count。
