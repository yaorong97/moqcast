# Relay QUIC 压测

此工具直接连接已经启动的 Relay，不依赖 Signaling、摄像头或 GStreamer。
使用合成视频对象、真实 WebTransport/MOQT 握手、长期可靠视频 stream。
复用 transport 编解码与增量解析器，独立生成固定负载，不启用客户端自适应降码率。

启动开发 Relay（另一个终端）：

```sh
cargo run --release --bin moqcast-relay-node
```

开始压测：

```sh
cargo run --release -p moqcast-relay-bench --bin relay-e2e-bench -- \
  --relay https://127.0.0.1:4443/moq --insecure \
  --duration-seconds 30 --fps 30 --payload-bytes 120000 \
  --subscribers 10 --keyframe-interval 30 --drain-seconds 3 \
  --output /tmp/relay-e2e.json
```

默认使用系统证书校验；仅本地自签测试使用 --insecure。
如果 Relay 配置了媒体 token 密钥，在测试进程设置
MOQCAST_BENCH_TOKEN_SECRET 为相同密钥。否则使用开发 token。
每次运行生成独立房间，避免与其他发布者冲突。

排空窗口结束后，工具停止接收统计，明确关闭全部订阅连接和发布连接，
并并发等待本地 endpoint 退出，最多 5 秒。此步骤不计入发布窗口的 CPU 和网络统计，
也不延长媒体接收截止时间。JSON 的 `shutdown.connections_closed` 是已发起关闭的连接数，
`shutdown.local_endpoints_idle` 表示本地 QUIC endpoint 是否在期限内完成关闭，
不代表 Relay 的注册表已完成回收。

连续压测时，先重启一次新编译的 Relay，清除旧版本残留的订阅任务，
之后复用同一个 Relay 进程跑多轮。每轮结束后检查 Relay `/stats` 的
`active_subscribers` 和 `active_publishers` 是否回到测试前的值；
独占测试服务时两者应归零。RSS 可能受分配器缓存影响，不能单凭 RSS 判断泄漏。


慢读测试增加：
```text
--slow-subscribers 2 --subscriber-delay-ms 200
```
参数表示收到每个对象后暂停读取；QUIC 自身仍可能缓冲，不能等同于链路限速。
同机测试会让 Relay 与负载发生器争用 CPU。建议逐步增加连接数，
容量测试将工具部署到另一台机器。启动阶段串行建连，不用于测建连峰值。

JSON 报告包括每个订阅者的接收量、首次收到帧的时间、延迟分位数、
重复/乱序计数、协议错误、stream 错误及 stream 数量。
发布端与接收端在同一测试进程，延迟使用该进程单调时钟，不使用 Relay 时钟。
延迟包含发布端对象构造、编码、网络、Relay 和接收解析，不包含真实视频编解码。
分位数是 1ms 桶的下界，60000ms 桶含所有更大的延迟；没有样本时为 null。

objects_sent 表示发布端 write_all 成功，不代表 Relay 已确认接收。
missing_at_deadline 包含 Relay 淘汰、网络故障和截止时仍在途的数据，
不能直接解释为 UDP 丢包率。接收速率包含 drain 窗口，不能直接除以发布时长
当作稳态出口带宽。payload 是共享的合成内容，不模拟真实关键帧大小分布。

当前只测视频可靠 stream，不覆盖音频 datagram、joining FETCH、
真实解码恢复、CPU/RSS 采样；请结合 Relay stats 与系统监控。

## 发布端与系统资源指标

新增参数：
- --relay-pid PID：仅采集本机可见的 Relay PID；远程 Relay 需在远端独立监控。
- --network-interface lo：Linux 本地回环测试；跨机时填写实际出口接口，如 eth0。

例如在原命令末尾追加：
```text
--relay-pid 12345 --network-interface lo
```

请将 12345 替换为实际 Relay 进程 PID。

报告新增：
- target_fps / target_objects / target_fps_achievement_percent：目标速率与完成比例。
- publisher_write_latency：每次 write_all 的耗时，包含背压等待及调度；
  包括失败或超时的尝试，不等于对端 ACK 或独立的 Relay 耗时。
- publisher_encode_latency：MOQT 编码耗时，不含构造原始 payload。
- publisher_schedule_lateness：相对目标发送时间的落后量，持续过载时可能累积。
- 上述分位数使用固定内存对数直方图，*_upper_us 为桶上界；
  mean_us / max_us 为实际样本值。单位均为微秒。
- resources.load_generator / relay：发布窗口 CPU 平均值、起止 RSS、
  每秒采样 RSS 峰值。CPU 100% 表示占用一个核心，多线程可超过 100%。
- resources.network：指定本地接口的收发字节增量与 Mbps，包含其他进程流量，
  不是该测试专属流量；不要相加回环接口的 RX/TX 作为单向吞吐。
- Linux /proc 不可用、未配置参数或进程已退出时，相应值为 null。
  采样峰值可能漏掉一秒内的短暂内存峰值。

测试时应分别看压测进程和 Relay 的 CPU，避免把发生器饱和当作 Relay 上限。

## 线程热点与 CPU 调用栈

Linux 默认每秒扫描本机进程线程 CPU，在 resources.load_generator_threads 和
resources.relay_threads 中输出 CPU 排名前 32 的线程（100% = 一核）。
包含 TID、线程名、CPU 平均占用；线程名相同可用 TID 区分。
短命线程可能在两次扫描之间消失，因此线程合计不保证等于进程 CPU。
没有 Relay PID 时只采集压测进程。

在原命令追加：

```text
--perf-dir /tmp/moqcast-perf
```

工具会为压测进程和指定的 Relay PID 各启动一个 perf record，
99Hz cpu-clock 事件、DWARF 调用栈。输出到独立带 UUID 的子目录，
避免覆盖旧结果。录制覆盖发布及排空窗口，启动/停止存在边界误差；
资源 CPU 平均值仍只覆盖发布窗口。采样本身会增加开销，
应与不开启 perf 的相同负载做对照。

cpu_profiles 输出录制状态、退出码、日志和目录。
需要本机已安装 perf 且有采样权限。工具不会提权或修改
perf_event_paranoid；失败不阻断压测，请检查 success 和 log。

查看记录（替换路径）：

```sh
perf report --stdio -i /tmp/moqcast-perf/relay-PID-UUID/perf.data
perf script -i /tmp/moqcast-perf/relay-PID-UUID/perf.data > /tmp/relay.perf-script
```

perf.data 是火焰图的原始采样数据，不是 SVG。
如已安装 FlameGraph 脚本，可继续转换：

```sh
stackcollapse-perf.pl /tmp/relay.perf-script > /tmp/relay.folded
flamegraph.pl /tmp/relay.folded > /tmp/relay.svg
```

需要更完整的符号时，Relay 和工具都用以下环境变量重新构建，
再启动新构建的 Relay：

```sh
CARGO_PROFILE_RELEASE_DEBUG=1 cargo build --release \
  -p moqcast-relay --bin moqcast-relay-node \
  -p moqcast-relay-bench --bin relay-e2e-bench
```
